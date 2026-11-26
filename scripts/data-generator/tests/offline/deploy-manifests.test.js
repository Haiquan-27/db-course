/**
 * @fileoverview `deploy/k8s` manifests must be unambiguous YAML.
 *
 * `kubectl apply` goes through `sigs.k8s.io/yaml`, which is *not* strict: a duplicated
 * mapping key is silently resolved last-one-wins. A manifest can therefore look
 * correct, apply without a warning, and still run with half its config missing.
 *
 * That is not hypothetical here. `dataset-parquet.yaml` and `dataset-kaggle-upload.yaml`
 * each declared `env:` twice in one container — the second block (`S3_ROOT` / `DEST`)
 * won, and the first block's S3 credentials were dropped on the floor. The symptom is
 * `AmazonS3Exception: Forbidden (403)` from a container that plainly has the keys
 * written in its manifest, which points at bucket policy and credentials rather than
 * at the file. Same failure mode as `spark-s3-conf`'s `${env.…}` placeholders.
 *
 * So this reads the raw documents and demands unique keys. Minutes of CPU, and it
 * catches the class of bug no other check in this repo can see.
 */

import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import YAML from 'yaml';

import { s3RootOf } from '../../lib/parquet.js';
import { renderKaggleMetadata } from '../../lib/kaggle.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const MANIFEST_DIR = path.resolve(__dirname, '../../../../deploy/k8s');

/**
 * Just enough manifest to render `dataset-metadata.json`. The cross-check below only reads
 * the description's file list, so the scale numbers here are placeholders — the real ones
 * come from the dataset being published.
 */
const MANIFEST = {
  days: { count: 30, start: '2026-10-26', end: '2026-11-24' },
  users: { count: 20000 },
  tables: { users: { rows: 20000 }, events: { rows: 2433000 } },
  totals: { raw_bytes: 1.19e9 },
};

/** Every `.yaml`/`.yml` under a directory, recursively, in a stable order. */
function yamlFiles(dir) {
  const out = [];
  for (const entry of fs.readdirSync(dir, { withFileTypes: true }).sort((a, b) => a.name.localeCompare(b.name))) {
    const p = path.join(dir, entry.name);
    if (entry.isDirectory()) out.push(...yamlFiles(p));
    else if (/\.ya?ml$/.test(entry.name)) out.push(p);
  }
  return out;
}

test('deploy/k8s exists and holds manifests', () => {
  assert.ok(fs.existsSync(MANIFEST_DIR), `${MANIFEST_DIR} not found — run the tests from a full checkout`);
  assert.ok(yamlFiles(MANIFEST_DIR).length > 5, 'expected more than a handful of manifests');
});

test('no manifest declares a mapping key twice', () => {
  const problems = [];
  for (const file of yamlFiles(MANIFEST_DIR)) {
    const docs = YAML.parseAllDocuments(fs.readFileSync(file, 'utf8'), { uniqueKeys: true });
    for (const doc of docs) {
      for (const err of doc.errors) {
        const line = err.linePos && err.linePos[0] ? err.linePos[0].line : '?';
        problems.push(`${path.relative(MANIFEST_DIR, file)}:${line} ${err.message.split('\n')[0]}`);
      }
    }
  }
  assert.deepEqual(
    problems,
    [],
    'duplicated YAML keys are resolved last-one-wins by kubectl, so config silently disappears:\n  ' +
      problems.join('\n  ')
  );
});

test('every container that talks to s3 gets both credential variables', () => {
  // The narrow, concrete version of the rule above — the one whose violation cost a
  // full cluster run. A container invoking `hadoop --config /tmp/s3conf fs` needs
  // S3_ACCESS_KEY *and* S3_SECRET_KEY in its own env, because that ConfigMap stores the
  // credentials as `${env.S3_ACCESS_KEY}` / `${env.S3_SECRET_KEY}` placeholders.
  const missing = [];
  for (const file of yamlFiles(MANIFEST_DIR)) {
    const docs = YAML.parseAllDocuments(fs.readFileSync(file, 'utf8'), { uniqueKeys: true });
    for (const doc of docs) {
      const spec = doc.toJS()?.spec?.template?.spec;
      if (!spec) continue;
      for (const c of [...(spec.initContainers || []), ...(spec.containers || [])]) {
        const script = [c.command, c.args].flat().filter((x) => typeof x === 'string').join('\n');
        if (!script.includes('/tmp/s3conf')) continue;
        const names = new Set((c.env || []).map((e) => e.name));
        for (const need of ['S3_ACCESS_KEY', 'S3_SECRET_KEY']) {
          if (!names.has(need)) missing.push(`${path.relative(MANIFEST_DIR, file)} container ${c.name}: ${need}`);
        }
      }
    }
  }
  assert.deepEqual(missing, [], `container reads /tmp/s3conf without ${missing.join(', ')}`);
});

// （原 `a sharded job never lets every pod upload the same key` 已删：它守的是
// `hadoop fs -put` 的 `<key>._COPYING_` 竞争 —— 8 个 pod 同时 put 同一个 key，一个 pod
// 的 rename 会删掉另一个正要 rename 的临时文件。落点换成共享 NFS 卷之后没有这个机制：
// 每个进程写自己的临时文件再 rename，rename 在 NFS 上是原子的，同名文件"最后写的赢"，
// 不会读出半截文件。同名文件（README/splits/sample）的内容由 finalize 按合并后的
// manifest 重渲一遍，见 offline-dataset-finalize.yaml。


test('every container that mounts the dataset PVC runs as the same uid', () => {
  // 落点从 S3 换成一块 **RWX 的 NFS PVC** 之后，共享写者的范围从"同一个 pod 的两个
  // 容器"扩大到"四个作业"：生成（16 个 pod）→ 收尾（merge + 重渲文档）→ parquet
  // （driver + executors）→ 上传前的 staging。它们写的是同一棵目录树，而 **uid 决定
  // 属主** —— 谁先建目录谁定 owner/mode，后写的换个 uid 就是 Permission denied。
  //
  // 这不是假想：v1 的 finalize 正是死在这（node 容器以 root 建 /work/m，hadoop sidecar
  // 的 uid 1000 往里写，`get: …_COPYING_ (Permission denied)`），当时是靠钉 uid 修的。
  // 现在跨作业共享一块卷，同一个坑只是变大了，所以这条断言按 PVC 归组、跨 manifest 查。
  //
  // 注意 Spark 的 executor 不在这个检查范围内：它们的 pod 由 Spark 按 conf 与共享模板
  // 生成，不在这批 manifest 里；而卷里那些目录是 root 建的，executor 换 uid 也写得进去。
  const CLAIM = 'offline-dataset-nfs';
  const mounters = [];
  for (const file of yamlFiles(MANIFEST_DIR)) {
    const rel = path.relative(MANIFEST_DIR, file);
    for (const doc of YAML.parseAllDocuments(fs.readFileSync(file, 'utf8'), { uniqueKeys: true })) {
      const job = doc.toJS();
      const spec = job && job.spec && job.spec.template && job.spec.template.spec;
      if (!spec) continue;
      const claimed = new Set(
        (spec.volumes || [])
          .filter((v) => v.persistentVolumeClaim && v.persistentVolumeClaim.claimName === CLAIM)
          .map((v) => v.name)
      );
      if (claimed.size === 0) continue;
      const jobUid = spec.securityContext && spec.securityContext.runAsUser;
      for (const c of [...(spec.initContainers || []), ...(spec.containers || [])]) {
        for (const m of c.volumeMounts || []) {
          if (!claimed.has(m.name) || m.readOnly) continue;
          mounters.push({
            where: `${rel} ${job.metadata.name}/${c.name}`,
            uid: (c.securityContext && c.securityContext.runAsUser) !== undefined
              ? c.securityContext.runAsUser
              : jobUid,
          });
        }
      }
    }
  }
  // 守卫不能变成摆设：落点全在这块 PVC 上，认不出挂载就说明解析坏了。
  assert.ok(mounters.length >= 5, `only ${mounters.length} containers mount ${CLAIM} — did the parsing stop working?`);
  const uids = new Set(mounters.map((m) => m.uid));
  const problems = [];
  if (uids.has(undefined)) {
    problems.push(...mounters.filter((m) => m.uid === undefined).map((m) => `${m.where}: 没钉 runAsUser`));
  } else if (uids.size > 1) {
    problems.push(`挂 ${CLAIM} 的容器 uid 不一致（必须全一样，否则属主冲突）：` +
      mounters.map((m) => `${m.where}=${m.uid}`).join(', '));
  }
  assert.deepEqual(problems, [], problems.join('\n'));
});


test('every job that touches the dataset mounts the same PVC at the same path', () => {
  // 落点从 `s3a://db-course/datasets/dining-user-behavior/v1/seed=42` 换成一块 NFS PVC
  // 之后，"路径写死在哪几处"并没有消失，只是从 4 个 S3 URI 变成 4 个挂载点：生成写
  // /data、收尾就地改 /data、parquet 读写 /data、上传前从 /data 取。漏一个就是"读空
  // 目录"或"写丢数据"，而且都要长跑之后才暴露 —— 所以静态断言两件事：
  //   (1) 指向数据集卷的挂载，claimName 与 mountPath 必须一致；
  //   (2) 没有 manifest 还指向旧的 S3 数据集前缀（迁移漏网）。
  const CLAIM = 'offline-dataset-nfs';
  const MOUNT = '/data';
  const problems = [];
  const staleS3 = [];
  let mounts = 0;
  for (const file of yamlFiles(MANIFEST_DIR)) {
    const rel = path.relative(MANIFEST_DIR, file);
    const text = fs.readFileSync(file, 'utf8');
    // 注释行先剥掉：迁移说明里会**提到**旧前缀（"2026-11-26 之前写在这里"），
    // 那是在解释历史，不是在把作业指过去。与本文件其他几处同样的处理。
    const live = text.split('\n').filter((l) => !/^\s*#/.test(l)).join('\n');
    for (const m of live.matchAll(/s3a:\/\/[^\s'"`)]*\/datasets\/dining-user-behavior/g)) staleS3.push(`${rel} ${m[0]}`);
    for (const doc of YAML.parseAllDocuments(text, { uniqueKeys: true })) {
      const job = doc.toJS();
      const spec = job && job.spec && job.spec.template && job.spec.template.spec;
      if (!spec) continue;
      const pvcs = (spec.volumes || []).filter((v) => v.persistentVolumeClaim);
      for (const c of [...(spec.initContainers || []), ...(spec.containers || [])]) {
        for (const m of c.volumeMounts || []) {
          const v = pvcs.find((x) => x.name === m.name);
          if (!v) continue;
          // 只查数据集这块卷：仓库里还有别的 PVC（assets-pvc 等），它们挂在哪、
          // 挂成什么路径不归这条规则管。
          if (v.persistentVolumeClaim.claimName !== CLAIM) continue;
          mounts++;
          if (m.mountPath !== MOUNT) {
            problems.push(`${rel} ${job.metadata.name}/${c.name}: ${CLAIM} 挂在 ${m.mountPath}，应为 ${MOUNT}`);
          }
        }
      }
    }
  }
  assert.ok(mounts >= 5, `only ${mounts} PVC mounts found — did the parsing stop working?`);
  assert.deepEqual(problems, [], problems.join('\n'));
  assert.deepEqual(staleS3, [], `数据集已不落 S3，这些地方还指着旧前缀：\n  ${staleS3.join('\n  ')}`);
});


test('the Kaggle page promises exactly the directories the upload ships', () => {
  // The upload's init container decides what readers actually get; the description in
  // `dataset-metadata.json` decides what they expect. Nothing links the two, so they drift:
  // `sample/` was advertised in the README's Files table and listed in the description while
  // the fetch step copied `parquet/` and `splits/` only — a published dataset whose own
  // documentation points at a directory that does not exist in it. (Same class as the merge
  // bug that described 7 of the dataset's 8 shards.)
  const file = path.join(MANIFEST_DIR, 'dataset-kaggle-upload.yaml');
  const job = YAML.parse(fs.readFileSync(file, 'utf8'), { uniqueKeys: true });
  const fetch = job.spec.template.spec.initContainers.find((c) => c.name === 'stage');
  const script = [fetch.command, fetch.args].flat().filter((x) => typeof x === 'string').join('\n');
  // 取数步骤现在是从数据集 PVC 拷（`cp -a "$SRC/<dir>"`），不再是
  // `hadoop -copyToLocal "$DEST/<dir>"`。
  const copied = new Set([...script.matchAll(/cp -a "\$SRC\/([a-z_]+)/g)].map((m) => m[1]));
  assert.ok(copied.size >= 2, `only found ${[...copied]} in the fetch step — did the parsing stop working?`);

  const described = new Set(
    [...renderKaggleMetadata(MANIFEST).description.matchAll(/`([a-z_]+)\//g)].map((m) => m[1])
  );
  assert.deepEqual(
    [...copied].sort(), [...described].sort(),
    `uploaded directories ${[...copied].sort()} vs advertised ${[...described].sort()}`
  );
});


test('no comment or blank line cuts a backslash-continued command in a job script', () => {
  // A command continued with trailing `\` is **one logical line** to the shell, and bash
  // only ends a comment at the end of that logical line. So a `#` line dropped into the
  // middle of a `--conf` list does not "just add a comment": it truncates the command
  // right there, and every argument after it — including the trailing `-f "$SQL"` — is
  // silently discarded. A blank line does the same thing.
  //
  // 2026-11-26: exactly this shipped. `run-sql.sh`'s `spark-sql` invocation lost its
  // `-f`, so the CLI fell back to *interactive* mode, read EOF on stdin, and exited 0.
  // The Job reported `succeeded` in 90 seconds having written no Parquet at all, and the
  // only trace was a bare `spark-sql (default)>` prompt in the log. The wrap-up chain
  // downstream trusted the exit code and called the stage done.
  //
  // Cheap to check (no YAML parsing — just line shape), and it is the only thing that can
  // see this: `kubectl apply` is happy, the shell is happy, the exit code is 0.
  const problems = [];
  for (const file of yamlFiles(MANIFEST_DIR)) {
    const rel = path.relative(MANIFEST_DIR, file);
    const lines = fs.readFileSync(file, 'utf8').split('\n');
    for (let i = 0; i < lines.length - 1; i++) {
      // 只看缩进够深的行：那是内嵌的 shell 脚本本体，YAML 头部的散文不会长这样。
      if (!/^\s{6,}\S.*\\$/.test(lines[i])) continue;
      const next = lines[i + 1];
      const t = next.trim();
      if (t.startsWith('#') || t === '') {
        problems.push(`${rel}:${i + 2}: 第 ${i + 1} 行以 \\ 续行，下一行却是${t === '' ? '空行' : '注释'} —— 命令在这里被截断`);
      }
    }
  }
  assert.deepEqual(problems, [], `续行被截断（后果是作业"成功"但什么都没做）：\n  ${problems.join('\n  ')}`);
});
