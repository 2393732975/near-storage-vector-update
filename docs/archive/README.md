# 历史实验与运维记录

这里保存历次实验的配置、验收、结果和失败分析，以及基线重测期间的运维记录。现行参数、基线口径和研究进度见项目交接与文档索引。[项目交接](../../AGENTS.md) · [当前文档索引](../README.md)

## 阶段 0–2 的基线与协议

- 开题答辩背景数据的初次复现。[早期 PPT 基线复现](ppt-baseline-reproduction-2026-09-18.md)
- 正式严格分路前的 Compute 与 OSD 对照。[早期 Compute 与 OSD 对照](compute-vs-osd-comparison-2026-09-22.md)
- 对象内计算与原生 RADOS 混用的阶段 1 历史记录。[阶段 1 混合路径](phase1-mixed-path-report-2026-09-25.md)
- 开题背景中 Compute 数据移动的独立复测。[Compute 背景实验](reports/compute-background-report-2026-09-23.md)
- Ceph 集群、覆盖更新与索引正确性的阶段 0 验收。[阶段 0 验收](reports/phase0-validation-report-2026-09-22.md)
- 严格区分原生 RADOS 与 OSD/CLS 路线的三轮正式对照。[阶段 1 严格 A/B](reports/phase1-strict-raw-vs-osd-report-2026-09-30.md)
- 协议、路由、指标闭合和幂等重放验证。[阶段 2 协议与路由](reports/phase2-protocol-routing-validation-2026-09-30.md)
- 四数据集 OSD-only 回归和对应的阶段 1 OSD 对照。[阶段 2 全量回归](reports/phase2-osd-full-regression-report-2026-10-10.md)

## 阶段 3、5A、6 的设计与消融

- 固定窗口和自适应窗口扩大 frontier 的可行性及回退结果。[阶段 3 Frontier](reports/phase3-frontier-feasibility-report-2026-10-10.md)
- 只读执行器、等待窗口和正式重复验证。[阶段 5A 执行器可行性](reports/phase5a-read-executor-feasibility-report-2026-10-12.md)
- 执行器线程和更新并发度的扫描。[阶段 5A 并发度消融](reports/phase5a-concurrency-ablation-report-2026-10-13.md)
- 同一冻结图与精确更新轨迹下的质量和性能门禁。[阶段 5A 固定轨迹](reports/phase5a-fixed-trace-validation-report-2026-10-15.md)
- 固定对象在途上限的 Deep100M 三轮扫描。[阶段 6 Inflight](reports/phase6-deep100m-inflight-scan-report-2026-11-12.md)
- 汇总阶段 0–2 和后续优化的历史图解。[OSD/CLS 基线与优化图解](reports/osd-cls-baseline-visual-summary-2026-11-16.md)
- 当时的实施顺序、阶段门槛和问题评估。[旧版优化实施方案](optimization-implementation-plan-2026-11-12.md) · [2026-11-12 项目问题评估](reports/project-issues-assessment-2026-11-12.md)
- [四数据集六组优化阶段快照（2026-12-10，11/24 组）](reports/four-dataset-six-arm-status-2026-12-10.md)，已被[四数据集六组对照正式报告](../reports/four-dataset-six-arm-evaluation-2026-12-15.md)替代。
- 阶段 5A 正式 A/B 与后续高召回诊断共享原报告，近期诊断仍用于解释 Deep100M 的二级聚合结果。[阶段 5A 正式 A/B 与诊断](../reports/phase5a-four-dataset-formal-ab-report-2026-10-27.md)

## 高召回基线的阶段快照

- Deep100M 两轮配对的阶段分析，含慢事务与恢复过程。[Deep100M 阶段性瓶颈](reports/high-recall-deep100m-bottleneck-analysis-2026-11-24.md)
- Deep100M、GIST1M 和 SIFT100M 的三轮配对与详细统计。[三数据集阶段性瓶颈](reports/high-recall-baseline-three-dataset-bottlenecks-2026-11-27.md)
- 四个数据集的正式口径及结果汇总。[四数据集高召回基线](../reports/high-recall-baseline-four-dataset-report-2026-11-30.md)

## 基线重测期间的集群事件

- 记录准备程序停止、慢操作、SSD 检查与备份证据。[基线准备停机诊断](reports/baseline-preparation-stop-diagnosis-2026-11-19.md)
- 记录故障盘相关数据迁移、备份校验及四 OSD 实验布局的来源。[osd.1 数据迁移与停用](reports/osd1-data-evacuation-report-2026-11-19.md)

各报告保留实验参数、表格、图表和本机运行路径。可沿这些路径复核运行原件。[版本化图表目录](../figures/)

- [高召回基线重测与结项执行记录](high-recall-baseline-execution-plan-2026-11-17.md)保留四数据集参数筛选、正式复现输入和现场恢复过程。
