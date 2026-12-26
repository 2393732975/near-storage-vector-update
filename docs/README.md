# 文档索引

从 [项目交接](../AGENTS.md) 了解项目目标、当前实验状态、源码入口和实验机操作要求。

## 当前工作

- [Ceph Vampire 四节点三副本双路径对照实验报告：NSVU vs 原生 RGW/LanceDB](reports/vampire-dual-path-nsvu-vs-rgw-lancedb-2026-12-26.md) 汇总 GIST10K/100K/1M、Text2Image10M、SIFT-1M、Deep-1M 四组同盘三副本实测结果、三张对比图、跨数据集根因分析及原始工件索引。
- [Ceph 原生 RGW/LanceDB（S3 Vectors）向量存储与更新机制深度调研报告](reports/ceph-rgw-s3vectors-lancedb-architecture-and-update-mechanism-2026-12-26.md) 基于 Ceph Vampire `22.0.0-3028-gc4a2f304` 源码剖析 S3 Vectors 软件栈、SAL 存储映射、Upsert 与后台重建锁机制，并定位五大实测瓶颈的精确源码根因。
- [现有 Ceph 原地升级与 RGW/LanceDB 部署计划](vampire-rgw-lancedb-deployment-plan.md) 记录四节点升级前整改、滚动版本路径、CLS 移植、原生向量验收和恢复步骤。
- [四数据集对象布局与两级聚合六组对照实验报告](reports/four-dataset-six-arm-evaluation-2026-12-15.md) 汇总全部 24 个合格 case 的端到端性能、因子拆解、METIS 与二级聚合交互机制及原始工件入口。
- [GIST1M 的 METIS 对象布局与两级聚合实验报告](reports/metis-gist1m-layout-evaluation-2026-11-30.md) 保存冻结图回放、同期布局对比和全部六组在线结果。
- [二级聚合与 Deep100M 高召回五组诊断](reports/phase5a-four-dataset-formal-ab-report-2026-10-27.md#deep100m-高召回五组诊断) 保留正式 A/B 及异步派发、多查询协议、合批和等待窗口拆分。
- [四数据集高召回基线实验报告](reports/high-recall-baseline-four-dataset-report-2026-11-30.md) 汇总正式 Compute / OSD 对照的 24 个合格 case、调参过程和剩余瓶颈。
- [优化实施方案](optimization-implementation-plan.md) 记录优化动机、正式对照和后续研究安排。

## 实现与复现

- [源码阅读指南](source-reading-guide.md) 串联对象放置、基础导入、搜索、覆盖更新和索引检查。
- [Compute 与 OSD/CLS 实现对照](reports/compute-osd-baseline-architecture-2026-11-23.md) 说明两条路线的模块和验收流程。
- [HNSW 元数据与 Ceph CRUSH](reports/metadata-management-and-crush-placement-2026-11-23.md) 说明同对象正文与 OMAP、外部标签、全局元数据及实际 PG 放置。
- [实验手册](experiment-runbook.md) 提供配置、冻结图、运行与恢复入口。[实验数据索引](experiment-evidence.md) 追溯各阶段原始工件、配置与校验记录。
- [正确性基线](correctness-observability-baseline.md) 与[指标打点](stage-profiling.md) 解释结构验收和计时统计口径。

## 历史资料

[历史归档](archive/README.md) 收录阶段 0–6 的早期结果、已被完整报告替代的阶段快照、旧计划和集群故障取证。引用历史数字时以对应报告的实验参数、路径和质量口径为准。

[开题答辩 PPT](references/proposal-defense.pptx) 保留原始研究假设和实验动机。
