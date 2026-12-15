# 实验数据与复核目录

Git 保存正式报告、归档报告、汇总图和可复现脚本。实验主机上的 `results/` 保存原始计时、逐操作记录、日志、冻结图及导入和恢复工件。下列工件路径均相对于仓库根目录。克隆仓库后，原始工件仍需从实验主机或已验证的备份取得。报告入口见[文档索引](README.md)，早期报告、设计和故障证据见[历史归档](archive/README.md)。

## 当前四数据集高召回基线

| 用途 | 实验主机工件与入口 |
| --- | --- |
| GIST1M、Deep100M、SIFT100M 正式 Compute/OSD 配对，以及 Text2Image10M 低召回旧配置 | `results/high-recall-formal-auto-resume-20261126T113624.245041Z/` 下的 `formal-summary.json`、`manifest.json`、`graphs.json` 和 `pilot/cases/` |
| Text2Image10M 正式高召回重测 | `results/text2image10m-retune-20261127T044706Z/formal-paired-run/` 下的 `retune-summary.json`、`manifest.json`、`graphs.json` 和 `pilot/cases/`。上级的 `selected-parameters.json`、`retune-notes.md` 和校准日志记录选参过程 |
| 高召回输入与构图 | `results/high-recall-preparation-20261117T162632Z/` 下的 `splits/`。SIFT100M 的输入准备在 `results/high-recall-continuation-20261118T041552Z/offline-sift/`。每个正式批次的 `graphs.json` 指向实际采用的冻结图和校验值 |
| 初期导入、首对架构观测与中断恢复 | `results/high-recall-formal-20261122T135707Z/` 和 `results/high-recall-formal-auto-resume-20261124T024847.436675Z/` 保留阶段性结果。首轮 Deep100M 对照可查前者的 `pilot/cases/deep100m/rep-1/{compute,osd}/` |

正式论文口径取前一批的三个高召回数据集和 Text2Image10M 重测，每个数据集各三对。每个 case 用 `case.json` 核对冻结图、参数与运行设置，`update.json` 查均值、P99、吞吐和调用计数，`updates.jsonl` 查逐次更新，`import.json` 查恢复后的初始态，`final-score.json` 和 `checker.json` 分别查终态召回与索引验收。通过 `queries.jsonl`、`active.gt.ibin` 与评分中记录的哈希复核查询和真值。版本与归因范围见[四数据集基线报告](reports/high-recall-baseline-four-dataset-report-2026-11-30.md)。

## 聚合消融、METIS 和六组对照

| 用途 | 实验主机工件与入口 |
| --- | --- |
| Deep100M 高召回二级聚合诊断 | `results/deep100m-aggregation-20261207T055223Z-ARrd1bfb/` 的 `manifest.json`、`summary.json`、`summary.md` 和 `cases/rep-1/`。五组为 `sync_l1`、`async_l1`、`multi_single`、`multi_zero`、`multi_250` |
| GIST1M METIS 同图回放 | `results/metis-gist1m-20261130T114602993852363Z/` 及其 `rep-2/`、`rep-3/` 里的 `edges.tsv`、`frozen-search.tsv`、`partition/manifest.json`、`partition/layout.tsv` 和 `evaluation.json` |
| GIST1M 六组正式对照 | 仅开一级的三轮配对在 `results/metis-gist1m-ceph-20261130T181200Z/`。两级全关的配对在 `results/metis-gist1m-ungrouped-20261202T065947Z/`。两级全开分别在 `results/metis-gist1m-two-level-20261207T131004Z-Ljh1Dq15/` 和 `results/gist1m-modulo-two-level-20261207T141848Z-oZDQSxgW/`。各根目录的 `manifest.json` 记录输入和二进制哈希，`summary.json` 汇总结果 |
| Text2Image10M、SIFT100M、Deep100M 的 METIS 映射 | `results/metis-text2image10m-20261207T140205Z-TUF2Qf68/`、`results/metis-sift100m-20261207T142038Z-DL59z4S3/` 和 `results/metis-deep100m-20261207T140544Z-wL6clZQq/`。分别读取 `partition/manifest.json` 和 `partition/layout.tsv`，100M 共用冻结图来源记录在 `results/metis-100m-edge-preparation-20261207T140306Z-RjIFYD2a/` |
| Text2Image10M、SIFT100M、Deep100M 六组最终归集 | Text2Image10M：`results/text2image10m-six-arm-resume-20261210T115147Z/`；SIFT100M：`results/sift100m-six-arm-supervised-20261212T061136648444Z/`；Deep100M：`results/deep100m-six-arm-supervised-20261214T202936492608Z/`。各目录包含最终 `summary.json`、`manifest.json`、`status.json`（`completed: 6/6`）及各 arm 工件/符号链接 |
| 六组监督恢复与告警审计 | `results/six-arm-supervised-20261211T185435Z-n978IpAG/`（SIFT100M 全程与 Deep100M 前 2 组）、`results/six-arm-supervised-20261214T035600Z-deep100m/` 与 `results/six-arm-supervised-20261214T202800Z-deep100m/`（Deep100M 断点续跑至 6/6 收官及告警合规过期审计） |
| 快照原型验证 | `results/snapshot-live-check-20261207/nsvux_snaptest_b639a496f5fa.validation.json` 记录小规模正文、OMAP 和重复恢复校验。各正式跑次的 `manifest.json` 和 `status.json` 给出实际采用的恢复方式 |

历史阶段 5A 使用旧低召回基线。Deep100M 高召回五组诊断研究执行器、跨更新合并和等待窗口，四数据集六组实验研究对象布局与两级聚合的组合。两者使用各自的同期分母。详细口径和执行版本见[四数据集六组正式报告](reports/four-dataset-six-arm-evaluation-2026-12-15.md)、[阶段 5A 与 Deep100M 诊断](reports/phase5a-four-dataset-formal-ab-report-2026-10-27.md)和 [GIST1M 布局报告](reports/metis-gist1m-layout-evaluation-2026-11-30.md)。

截至 **2026-12-14 20:43 UTC**，四数据集六组矩阵 **24/24 组已全部结项验收**（GIST1M 6/6、Text2Image10M 6/6、SIFT100M 6/6、Deep100M 6/6）。续跑目录通过符号链接引用前一批已验收配置；归档或备份时须保留 `results/text2image10m-six-arm-*`、`results/sift100m-six-arm-*`、`results/deep100m-six-arm-*` 的符号链接目标链，连同 `results/six-arm-supervised-*` 与 `results/sift100m-cleanup-resume-tools-LP8ZcIOd/`。

## 历史阶段的数据位置

| 阶段 | 实验主机工件与入口 |
| --- | --- |
| 早期原型与 PPT 复现 | `results/ppt-baseline-20260917T101500Z/`、`results/ppt-background-20260921T082253Z/` 和 `results/ppt-background-20260923T033555Z/` |
| 阶段 0 正确性门禁 | `results/phase0-validation-20260922T083635Z/` |
| 阶段 1 混合路径和严格 Compute/OSD 对照 | `results/phase1-ab-20260924T025140Z/` 和 `results/phase1-raw-vs-osd-20260928T063622Z/`。严格对照运行提交为 `b74a897` |
| 阶段 2 路由、协议和原始 OSD 性能基线 | `results/phase2-gist-smoke-20260930T081551Z/` 和 `results/phase2-osd-full-20261009T032432Z/`。正式运行提交为 `2978d78` |
| 阶段 3 frontier 扩展 | `results/stage3-adaptive-fixed-smoke-20261010T132445Z/`，正式记录运行提交为 `2f7c60f` |
| 阶段 4 跨对象恢复与元数据设计 | 设计见[历史实施方案](archive/optimization-implementation-plan-2026-11-12.md#7-阶段-4可恢复更新与可扩展元数据)。该阶段尚无正式性能批次 |
| 阶段 5A 可行性与参数消融 | `results/stage5-read-feasibility-20261012T024626Z/`、`results/stage5-read-repeat-20261012T040134Z/`、`results/stage5a-concurrency-20261013T032019Z/` 与 `results/stage5a-fixed-trace-v2-20261014T032228Z/` |
| 阶段 5A 正式四数据集旧 A/B | `results/stage5a-full-ab-20261015T080235Z/`，运行提交为 `51766ff`。24 个 `update.json`、24 个 `index-check.json`、12 个 `paired-quality/*.json`、日志、汇总与 `cache-manifest.txt` 仍在。原 12 个冻结图 cache 已按当时记录清理，可按清单和输入重建 |
| 阶段 6 固定 cap 扫描 | `results/stage6-inflight-scan-20261027T101210Z/` 的 `summary.json`、`manifest.txt`、`cache-manifest.txt`、`rep-{1,2,3}/` 和 `cache/`。运行提交为 `1e27874`，三份冻结图仍在 |
| 阶段 7 对象布局 | 见上节 GIST1M METIS 同图回放、线上六组对照和三套补测映射 |
| 故障诊断和 OSD 数据迁移 | `results/slow-stop-diagnostic-20261119T025528Z/`、`results/ssd-repair-qualification-20261119T031143Z/`、`results/osd1-evacuation-20261119T033032Z/` 及四 OSD 资格复核 `results/four-osd-qualification-20261119T035644Z/` |

复核或备份实验时，保留运行清单、输入和冻结图哈希、每个 case 的原始结果、校验文件、停止与恢复记录、依赖的符号链接目标，以及同批次汇总。阶段 5A 重建时使用原清单核对输入、构图种子和版本，重新生成的文件仍需单独校验。2026-12-10 盘点时，本机 `results/` 约为 689 GiB。仓库索引可追溯这些已有文件，独立副本的存放位置与完整性需以备份记录为准。

## 2026-12-10 本机校验副本

阶段目录和原始记录保留在 `results/`。此次整理将 5,969 份已落盘的实验指标、逐条更新与查询记录、运行清单、日志、校验结果和实验脚本等复制到
`/home/hhf/study/near-storage-experiment-evidence-20261210-Mdu340GB/`，共 753,958,041 字节。复制时逐个比对源文件和副本的 SHA-256，并通过该目录中的 `SHA256SUMS` 再次完整校验。

`source-inventory.jsonl` 记录源文件的位置、大小、时间和副本范围。仍在运行的目录、二进制数据、冻结图和超过 64 MiB 的单文件保留在源目录中。本机副本与源目录位于同一文件系统，异机备份状态待核实。
