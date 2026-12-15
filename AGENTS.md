# 近存储向量更新项目交接

项目为「基于近存储算子卸载的向量高效更新机制」。代码和正式报告以本仓库为准。本页的实验状态更新于 **2026-12-15 UTC**，实际运行状态须读取对应后台进程和结果目录。

## 项目目标与执行路径

项目研究当向量库持续写入、删除和覆盖时，怎样在 Ceph RADOS 上降低 HNSW 图索引的更新成本，并保持更新后的检索质量。Agent 长期记忆和云端知识库的内容修订是应用场景。当前实测对象是覆盖更新及终态检索，持续读写下的版本可见时延和查询尾延迟属于后续验证。

- 覆盖更新由一个 Coordinator 分配新内部 ID、搜索邻居、写新节点、更新反向邻接，再用外部 label 的 CAS 切换活跃版本并标记旧节点为 stale。对象操作的幂等重放、结构校验、终态召回已有验证。跨对象中断后的完整恢复协议和多 Coordinator 扩展仍在设计中。
- **Compute 基线**使用原生 librados 访问向量、邻接和元数据，计算端算距。验收要求 `storage_access_mode=raw_rados`、原生 RADOS 调用大于 0、CLS 调用为 0。
- **OSD/CLS 路线**由 Coordinator 保留全局图搜索控制，OSD 端的 CLS 读取单个对象中的向量并返回距离，也执行局部 label、邻接等操作。以 `storage_access_mode=cls` 及真实 CLS 调用验证。
- 数据对象正文存向量，OMAP 中同时存向量引用 `vec/<global_id>` 与邻接 `node/<global_id>`。label 映射按 owner 单独存放，全局对象管理内部 ID 和 HNSW 入口。应用先选 RADOS 对象，Ceph 再经 PG、CRUSH 与 OSDMap 落到物理 OSD。[两路实现](docs/reports/compute-osd-baseline-architecture-2026-11-23.md) · [元数据与放置](docs/reports/metadata-management-and-crush-placement-2026-11-23.md)

## 对照口径与实验结果

**四数据集高召回 Compute / OSD 基线已结项。** 4 个数据集各做 3 轮配对，共 24 个合格 case。同轮用相同冻结图、更新和查询输入，分别导入索引。OSD/CLS 平均更新延迟下降 22.59%–29.36%，P99 下降 23.16%–28.54%，Recall@10 配对差在 0.11 个百分点以内。Text2Image10M 正式结果采用调参后的工件。该批 OSD 使用同步单步对象内聚合、跨更新微批关闭，保留原实验口径。[高召回基线](docs/reports/high-recall-baseline-four-dataset-report-2026-11-30.md)

| 数据集 | M / efConstruction / efUpdate / efQuery | 每 case 更新 / 终态查询 |
| --- | --- | --- |
| GIST1M | 16 / 200 / 256 / 256 | 400 / 400 |
| Text2Image10M | 32 / 400 / 2,048 / 2,048 | 2,000 / 1,000 |
| SIFT100M | 16 / 200 / 256 / 256 | 2,000 / 1,000 |
| Deep100M | 16 / 200 / 256 / 256 | 2,000 / 1,000 |

高召回基线与现行六组实验均固定 `frontier_window=1`，并使用一个 Coordinator、四个更新 worker。各数据集内保持图参数和输入一致。质量检查读取固定覆盖数后的终态 Recall@10、动态真值和全量索引 checker。基线两路 Recall@10 都须达到 90%，同轮绝对差不超过 0.5 个百分点。六组优化实验单独做质量检查，并报告相对基准的召回变化。

**当前优化对照组**为 **取模、一级关、二级关**。每个数据集做 **取模 / METIS × 全关 / 仅一级 / 两级全开**，共六组。较早的高召回 Compute / OSD 24 case 与本轮优化矩阵的 24 case 分别计数。扩展 frontier、固定 per-target inflight cap 和旧低召回五 OSD 实验保留历史结果。

## 主要瓶颈与优化设计

- OSD 算子下沉后，距离访问仍占整体更新时间的 **90.22%–92.52%**，其中纯算距占距离阶段 **0.08%–0.78%**。CLS 外计时包含客户端、网络、调度和排队。Text2Image10M 平均一次更新涉及 168 个不同距离对象、约 31,574 次距离调用。基线单 Coordinator、四 worker 下全局元数据约 2.25–2.37 ms/update。分析时分开记录全部 CLS 调用、距离调用、唯一对象、每次调用候选数、更新 P99 和召回。
- **一级聚合**是同一搜索步内的对象内聚合，用 `--distance-object-batch` 开启。把发往同一物理对象的候选装进一次距离请求。
- **二级聚合**是对象间调度和并发更新间的同目标对象微批，用 `--distance-microbatch` 开启，同时启用一级。不同对象可并行，每次多查询 CLS 调用只服务一个对象。正式组合配置为最多等待 250 μs、5 个执行线程、每批最多 32 个子请求。`--distance-async-only` 用于单独诊断异步派发。
- **取模布局**用内部 ID 对 owner 数取模，再按 owner 内顺序切 chunk。**METIS 布局**在冻结基础图上按拓扑分区，每个分区对应一个有界 RADOS 对象。导入、更新、查询和 checker 共享 `--placement-layout` 并核对布局指纹。新节点在基础对象后按 owner 轮转，外部 label 分片沿用取模。布局增加同一步候选同对象的机会，一级聚合把这些机会转化为较少的 CLS 调用。
- **四数据集六组优化矩阵（24/24）已全部完成验收。** 相对同期取模、两级关基准，METIS + 两级聚合将平均更新延迟降低 **36.25%–53.53%**、P99 降低 **29.28%–44.90%**、吞吐提高 **56.95%–115.42%**、距离 CLS 调用减少 **69.05%–75.55%**，终态 Recall@10 均保持 **93.20%–97.06%**（同数据集六组内最大差 ≤ 0.16 pp），24 组 checker 均为零错误、零警告。
- **布局与二级聚合存在关键交互效应。** 在 Text2Image10M、SIFT100M 和 Deep100M 上，取模布局开启二级聚合相对仅一级使 P99 回退 **+2.74% 至 +12.40%**（与 12-07 Deep100M 五组诊断中异步排队放大的机制一致）；而在 METIS 布局下，执行器平均排队时长下降 **51.2%–67.3%**，二级聚合在全部四个数据集上进一步将平均延迟降低 **6.97%–13.76%**、P99 降低 **6.89%–18.00%**。[四数据集六组正式报告](docs/reports/four-dataset-six-arm-evaluation-2026-12-15.md) · [GIST1M 对照](docs/reports/metis-gist1m-layout-evaluation-2026-11-30.md) · [Deep100M 诊断](docs/reports/phase5a-four-dataset-formal-ab-report-2026-10-27.md#deep100m-高召回五组诊断)

## 本轮进度与接手方式

2026-12-15 UTC 记录：**24/24 组已全部结项验收**（GIST1M 6/6、Text2Image10M 6/6、SIFT100M 6/6、Deep100M 6/6），后台无运行中的实验进程，Ceph 集群已恢复 `135/135 active+clean`、`bluestore_slow_ops_warn_lifetime = 86400`，无残留 `BLUESTORE_SLOW_OP_ALERT`。

- 四个数据集的最终归集目录分别为：GIST1M（见 [GIST1M 专项报告](docs/reports/metis-gist1m-layout-evaluation-2026-11-30.md#原始工件)）、Text2Image10M（`results/text2image10m-six-arm-resume-20261210T115147Z/`）、SIFT100M（`results/sift100m-six-arm-supervised-20261212T061136648444Z/`）、Deep100M（`results/deep100m-six-arm-supervised-20261214T202936492608Z/`）。各目录均含校验通过的 `summary.json`、`manifest.json` 与 `status.json`（`state: "completed"`）。
- Text2Image10M、SIFT100M 与 Deep100M 均按重导入协议（`reimport`）执行，SIFT100M 与 Deep100M 由 `scripts/six_arm_supervisor.py` 与 `scripts/six_arm_checkpoint.py` 监督断点恢复与合规告警过期（严格遵循不屏蔽告警、`bluestore_slow_ops_warn_lifetime` 临时过期后立即恢复校验为 `86400`）。RADOS 快照已通过小规模回滚验证，保留用于后续重复实验按容量评估。
- 下一步重点：在 METIS 布局下开展代表性多轮重复与零等待异步对比（验证 250 μs 等待窗口是否可进一步压低排队）、生成四数据集 24 组发布图表并补齐端到端 Compute 对照，随后开展持续更新并发检索实验，测量新版本可见时延与查询 P99。[四数据集六组正式报告](docs/reports/four-dataset-six-arm-evaluation-2026-12-15.md) · [实施方案](docs/optimization-implementation-plan.md)

## 源码和实验材料

| 入口 | 用途 |
| --- | --- |
| `include/nsvu/protocol.hpp`、`include/nsvu/placement.hpp` | 共享协议、对象命名、内部 ID 到放置的路由 |
| `src/coordinator/update_coordinator.cc` | 图搜索、两路访问与两级聚合、覆盖更新承诺顺序和指标 |
| `src/cls/hnsw_cls.cc` | 对象内向量访问、算距、局部 OMAP 操作与幂等边界 |
| `src/importer/base_index_importer.cc`、`src/tools/index_checker.cc` | 冻结图构建/导入、结构与语义检查 |
| `scripts/`、`tests/` | 数据准备、实验执行与汇总、METIS、快照、门禁及回归测试 |
| `docs/reports/`、`docs/archive/` | 现行正式报告、按阶段查找的历史报告、已结项旧方案 |
| `results/` | 实验机的本地原始数据。用证据目录追溯清单、参数和原始指标 |

阅读入口为[文档索引](docs/README.md)、[源码指南](docs/source-reading-guide.md)、[实验手册](docs/experiment-runbook.md)、[实验数据索引](docs/experiment-evidence.md)和[历史归档](docs/archive/README.md)。测量解读见[阶段计时与数据移动](docs/stage-profiling.md)。

## 实验机操作与仓库协作

- 实验机仓库路径为 `/home/hhf/study/near-storage-vector-update`，数据集位于 `/home/hhf/datasets`。需要管理员权限时用 `sudo -n`。权限不足时保留原权限配置。密码、token 和 keyring 内容不得进入文档、日志输出或 Git。
- 近期正式环境为 Ceph Quincy 17.2.8，四个 owner 分别落在 `osd.0/2/3/4`，退役盘对应 `osd.1` 为 down/out，实验池为单 PG、单副本。启动或恢复前核对现场 Ceph 版本、集群健康、PG、物理映射、剩余空间和 runner 锁。保持健康告警可见。
- 池初始化、清理和 CLS 部署会修改运行中的 Ceph，须有用户授权，并按实验手册验证目标。每轮记录 Git commit、CLS 哈希、Ceph 版本、数据集/图/布局哈希与参数、并发度、池和 PG 放置。保留原始日志、阶段指标和产物目录。
- Git 变更前执行 `git status --short --branch`，保留其他工作树修改。按逻辑块实现并验证，检查 `git diff` 和 `git diff --check`，只暂存明确路径并核对 `git diff --cached --name-status`。提交格式为 `type(scope): imperative summary`，正文记录验证范围与限制。检查提交后正常推送到目标分支。
- Git 只提交源码、文档、发布图表及配置示例。数据集、原始实验输出、凭据、机器配置和构建产物保留在仓库之外或 ignored 目录。实验历史归档保留文档、图表及原始数据索引。
