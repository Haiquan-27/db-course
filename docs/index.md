# 文档索引

本项目为**本地 VM 原生部署的单实例**餐饮广告人群包系统（无 Docker/K8s、无学生多租户、无存储对比实验）。

## 入门

- [项目总览](../README.md)
- [原生 VM 部署手册](deployment/handbook.md)
- [连接串与地址](deployment/connection-strings.md)
- [原生部署脚本说明](../deploy/native/README.md)

## 架构

- [数据流](architecture/data-flow.md)
- [定向广告与推荐链路](architecture/targeted-ad.md)

## 教程（按数据链路顺序）

1. [系统概览](tutorial/01-overview.md)
2. [数据源与埋点](tutorial/02-data-source.md)
3. [Flink 实时 ETL](tutorial/03-flink-consumer.md)
4. [Spark ODS 层](tutorial/04-spark-ods.md)
5. [Spark DWD 层](tutorial/05-spark-dwd.md)
6. [Spark DWS 标签层](tutorial/06-spark-dws.md)
7. [Spark ADS 人群包](tutorial/07-spark-ads.md)
8. [图计算与推荐](tutorial/08-graph-rec.md)

## 历史文档

`docs/superpowers/**` 为早期设计/审计记录，仅作历史参考，当前实现以本索引和 `deploy/native/` 为准。
