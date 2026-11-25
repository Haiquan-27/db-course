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

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const MANIFEST_DIR = path.resolve(__dirname, '../../../../deploy/k8s');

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

test('a sharded job never lets every pod upload the same key', () => {
  // `hadoop fs -put` stages to `<key>._COPYING_` and then renames. With 8 pods uploading
  // the same key at once, one pod's rename removes the file another is about to rename.
  // Measured on an 8-shard smoke run: `put: copyFile(…/splits/train.txt._COPYING_,
  // …/splits/train.txt) → 404 Not Found`, and in another pod `delete …/splits/train.txt:
  // Input/output error`. `backoffLimit: 0` turns either into a failed Job — after the
  // generation had succeeded and all nine verify checks had passed.
  //
  // So the files every shard renders *identically* must be written by exactly one shard,
  // while the per-shard files (whose names carry the shard number) must be written by
  // every shard: `finalize` merges the eight `_manifest-part-NN.json` into the published
  // `manifest.json`, so guarding those behind shard 0 silently shrinks the dataset
  // description to one eighth. Both directions are checked here, because the first
  // version of this guard got the second one wrong.
  const SHARED = [
    'splits',
    'sample',
    '_SUCCESS',
    'README.md',
    'DATA_DICTIONARY.md',
    'COLUMN_MAPPING.md',
    'parquet.sql',
    'dataset-metadata.json',
  ];
  const problems = [];
  let sharded = 0;
  for (const file of yamlFiles(MANIFEST_DIR)) {
    const rel = path.relative(MANIFEST_DIR, file);
    for (const doc of YAML.parseAllDocuments(fs.readFileSync(file, 'utf8'), { uniqueKeys: true })) {
      const job = doc.toJS();
      if (!job || job.kind !== 'Job' || !(job.spec && job.spec.completions > 1)) continue;
      sharded++;
      for (const c of (job.spec.template && job.spec.template.spec.containers) || []) {
        // Shell comments are dropped first: the explanation in these very files names the
        // paths the check is about.
        const script = [c.command, c.args]
          .flat()
          .filter((x) => typeof x === 'string')
          .join('\n')
          .split('\n')
          .filter((l) => !/^\s*#/.test(l))
          .join('\n');
        if (!script.includes('-put')) continue;
        const guard = script.indexOf('[ "$IDX" = "0" ]');
        assert.ok(guard >= 0, `${rel} container ${c.name}: writes to a shared dataset root with no shard guard`);
        for (const token of SHARED) {
          const at = script.indexOf(token);
          // No guard at all (guard === -1) is the same failure as a guard placed too late.
          if (at < 0 || at > guard) continue;
          problems.push(`${rel} container ${c.name}: '${token}' is written by every shard — concurrent -put on one key`);
        }
        // The opposite mistake: one writer for a file only that writer has.
        const parts = script.indexOf('_manifest-part-*');
        if (parts >= 0 && parts > guard) {
          problems.push(`${rel} container ${c.name}: '_manifest-part-*.json' is guarded to shard 0 — finalize would merge one eighth of the dataset`);
        }
      }
    }
  }
  assert.ok(sharded > 0, 'no sharded Job found — the standard generation job should be one');
  assert.deepEqual(problems, [], `shared keys need a single writer, per-shard keys need all of them:\n  ${problems.join('\n  ')}`);
});

test('every manifest points at the dataset root the generator writes to', () => {
  // Each job hard-codes its prefix three or four times (DEST, S3_ROOT, the source of a
  // `-copyToLocal`, the target of an `-ls`). They are compared as text here rather than
  // through the parsed objects, because the same path also appears inside shell heredocs
  // where YAML has no opinion about it. A stale seed or a renamed dataset would send the
  // Parquet job looking at an empty prefix and the Kaggle job uploading nothing — both
  // only after a long run.
  //
  // The generation jobs take the seed from `${SEED}`/`<SEED>`, so those roots are compared
  // with the seed normalised away; what must hold is that the *path* is identical
  // everywhere, and that every seed written as a literal matches the generator's default.
  const root42 = s3RootOf(42);
  const at = root42.lastIndexOf('/seed=');
  const expectedPrefix = root42.slice(0, at);
  const expectedSeed = root42.slice(at + 6);
  const byPrefix = new Map();
  const literalSeeds = new Map();
  let matches = 0;
  for (const file of yamlFiles(MANIFEST_DIR)) {
    const rel = path.relative(MANIFEST_DIR, file);
    for (const m of fs.readFileSync(file, 'utf8').matchAll(/s3a:\/\/[^\s'"`)]*?\/seed=[^\s'"`)/]+/g)) {
      matches++;
      const at = m[0].lastIndexOf('/seed=');
      const prefix = m[0].slice(0, at);
      const seed = m[0].slice(at + 6);
      if (!byPrefix.has(prefix)) byPrefix.set(prefix, new Set());
      byPrefix.get(prefix).add(rel);
      if (/^\d+$/.test(seed)) literalSeeds.set(seed, rel);
    }
  }
  // Guard against the test passing vacuously if the pattern ever stops matching.
  assert.ok(matches >= 5, `only ${matches} dataset roots found under ${MANIFEST_DIR}`);
  const wrongPrefix = [...byPrefix.keys()].filter((p) => p !== expectedPrefix)
    .map((p) => `${p} (in ${[...byPrefix.get(p)].join(', ')})`);
  assert.deepEqual(wrongPrefix, [], `manifests must use ${expectedPrefix}, not:\n  ${wrongPrefix.join('\n  ')}`);
  assert.deepEqual(
    [...literalSeeds.keys()].filter((s) => s !== expectedSeed),
    [],
    `a literal seed other than ${expectedSeed} sends a job at a prefix no generator writes`
  );
});
