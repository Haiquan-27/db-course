# CLAUDE.md — 项目约定

## 当前形态

- 分支 `native-vm-singleton`（从 `2805bd9` 切出）。**不要自行 push。**
- 单实例原生 VM 部署：3 台 Ubuntu 20.04 VM，服务直接安装，无 Docker / Compose / Helm / K8s / CI / DolphinScheduler。
- 无学生角色、无 `<id>` 隔离、无 onboarding、无存储后端切换、无性能对比/压测。
- 保留正常数据生成与批量回放；服务层仅 HBase + Neo4j + MongoDB。

## 节点与寻址

- N1 `192.168.122.31`、N2 `192.168.122.32`、N3 `192.168.122.33`（内部主机名 `n1/n2/n3`）。
- 本地 Fedora 只用 `192.168.122.*`；**不要**编辑本地 `/etc/hosts`。
- HDFS authority 固定 `hdfs://n1:9000`；外部地址用 `192.168.122.31/32/33`。
- 完整连接串见 `docs/deployment/connection-strings.md`。
- SSH：三台均 `admin1` / `admin`，sudo 密码 `admin`。

## 资源约束

- 每 VM 4 vCPU / 6144 MiB（可用 5929 MiB），**所有服务同时常驻**。
- 总内存按 6 GiB 分配；N2 余量最小，OOM 优先加 1 GiB。
- 小数据 profile（`demo`）做演示。

## 构建

- 本地无 Java/Maven；在 N1 构建：JDK 17 + Maven 编译 Spring Boot 应用，大数据组件用 JDK 8。
- `bash deploy/native/sync.sh` 同步代码，`ssh admin1@192.168.122.31 'bash ~/db-course/deploy/native/build.sh'` 构建。
- JAR 落在 `/opt/db-course/jars/`，Spark/Flink JAR 上传到 HDFS `/db-course/jars/`。

## 关键约束

- HBase 表必须是 `crowd:crowd_packet`，作业和 API 一致；不要设 `HBASE_NAMESPACE=default`。
- Spark：driver `768m`，executor `768m × 2`（N2/N3），Flink parallelism `2`。
- 作业脚本在 `scripts/jobs/`（从 DolphinScheduler `rawScript` 抽取），`scripts/run-all.sh` 串行执行。
- `docs/superpowers/**` 是历史文档，保留不改。

## 常用命令

```bash
bash deploy/native/start-all.sh
bash deploy/native/stop-all.sh
bash deploy/native/verify.sh
sshpass -p "$VM_PASSWORD" ssh "$VM_USER"@192.168.122.31 'bash ~/db-course/scripts/run-all.sh'
```
