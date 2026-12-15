# 基于近存储算子卸载的向量高效更新机制

本仓库是一个基于 Ceph RADOS 的研究原型，研究大规模向量索引在持续插入、删除和覆盖场景中的高效更新机制。核心问题是：向量、邻接表和元数据已分布在存储节点上，传统计算侧更新会反复搬运候选向量；如何将合适的算子推近数据侧，同时控制远端调用与一致性成本？

## 研究路线

项目包含两条可对照的 HNSW 更新路径：

1. **Compute-node baseline**：Coordinator 只使用原生 librados 的对象读写与 OMAP
   API 完成 label、向量、邻接、patch 和全局元数据访问，并在计算节点计算距离；
   该路径不调用任何 CLS 方法。
2. **OSD-side CLS baseline**：Coordinator 保留全局 HNSW 搜索控制；Ceph CLS 在 OSD 内执行局部向量读取、距离计算、label 查询和原子邻接 patch。

一次覆盖更新先插入新节点并修补邻接，再通过标签 CAS 切换当前版本，将旧节点标记为 stale。

四数据集高召回基线已完成 12 对、24 个合格 case。OSD/CLS 相对同期 Compute 的平均更新延迟降低 22.59%–29.36%。OSD 的距离访问仍占更新耗时的 90.22%–92.52%，主要成本为细粒度对象调用和对象内取数。单 Coordinator、四 worker 下，全局元数据约为 2.25–2.37 ms/次更新。 [四数据集高召回基线报告](docs/reports/high-recall-baseline-four-dataset-report-2026-11-30.md)

GIST1M 已完成 METIS 的离线回放、Ceph 布局对照及两级聚合组合组。组合组相对原始 OSD/CLS baseline 的平均更新延迟下降 53.53%，P99 下降 37.65%，属于同图跨批次比较。Deep100M 已完成高召回二级聚合五组诊断，异步派发出现 P99 回退，零等待合批抵消了一部分开销。[GIST1M 组合实验](docs/reports/metis-gist1m-layout-evaluation-2026-11-30.md) · [Deep100M 二级聚合诊断](docs/reports/phase5a-four-dataset-formal-ab-report-2026-10-27.md)

四数据集六组优化对照（取模 / METIS × 全关 / 仅一级 / 两级全开）已全部完成验收（**24/24 组**，零失败、全量 checker 零错误零警告）。相对同期取模且两级关闭的 OSD/CLS 基准，METIS 与两级聚合组合将四数据集的平均更新延迟降低 **36.25%–53.53%**、P99 降低 **29.28%–44.90%**、吞吐提高 **56.95%–115.42%**、距离 CLS 调用减少 **69.05%–75.55%**，终态 Recall@10 均保持在 **93.20%–97.06%**，并彻底扭转了大数据集在取模布局下开启二级聚合的 P99 回退。[四数据集六组正式报告](docs/reports/four-dataset-six-arm-evaluation-2026-12-15.md)

## 目录结构

```text
include/nsvu/       CLS 与 Coordinator 共享协议、对象命名和编码
src/cls/            OSD 内 Ceph Object Class 实现
src/coordinator/    全局 HNSW 构建与在线更新编排
src/importer/       本地构建 base HNSW 并导入 Ceph
scripts/            构建与安全门控的实验池初始化脚本
config/             不含真实路径的数据集配置示例
docs/               当前设计、实验方法、正式报告与历史材料索引
results/            本地产生的指标；默认不纳入 Git
```

## 构建

依赖与本机 Ceph 版本匹配的开发源码、`librados` 以及 `hnswlib` 头文件。显式设置路径后构建：

```bash
export CEPH_SRC=/path/to/ceph/src
export HNSWLIB_INCLUDE=/path/to/hnswlib/include
make
```

产物位于 `build/`：

- `libcls_hnsw_global.so`：部署到测试 OSD 的 CLS 模块；
- `nsvu-update-coordinator`：build/update Coordinator；
- `nsvu-base-importer`：离线 base 导入器；
- `nsvu-index-checker`：不依赖 CLS 的离线索引一致性检查器。

运行本地协议往返测试：

```bash
make check
```

## 实验与安全

数据集路径、Ceph 配置和 keyring 必须由运行者通过参数或本机环境提供，绝不可提交。`scripts/initialize-experiment-pools.sh` 会删除并重建实验池，必须显式传入 `--confirm-reset`。

实验结束后先预览、再删除本项目创建的 `nsvu_*` 池：

```bash
CEPH_USE_SUDO=true EXPECTED_CEPH_FSID="$(sudo -n ceph fsid)" scripts/cleanup-experiment-pools.sh
CEPH_USE_SUDO=true EXPECTED_CEPH_FSID="$(sudo -n ceph fsid)" scripts/cleanup-experiment-pools.sh --confirm-cleanup
```

一次性清理旧实验遗留的 `ghnsw_*` 池时，额外添加 `--include-legacy-ghnsw`。脚本只删除精确白名单中的实验池，且仅在全部 OSD 为 `up/in`、全部 PG 为 `active+clean` 时执行；清理后会再次等待并检查集群。BlueStore 空间回收是异步的，已有 slow-op 告警可能在统计窗口结束前继续显示，其他健康告警也不会被脚本静默或屏蔽。清理成功但整体健康状态仍非 `HEALTH_OK` 时，脚本返回状态码 3 并打印剩余告警。

当前配置、冻结基线工件与六组优化实验见[实验手册](docs/experiment-runbook.md#当前正式基线与下一轮实验)。

## 历史实验复现

历史 PPT 的复现脚本 `scripts/run-ppt-baselines.sh` 默认运行 `osd compute` 两条路径和全部四个数据集。
使用空格分隔的 `MODES` 与 `DATASETS` 可以只运行指定子集，例如：

```bash
# PPT 第 4–5 页：传统计算节点数据移动实验
MODES=compute DATASETS="gist1m text2image10m deep100m sift100m" \
  scripts/run-ppt-baselines.sh

# PPT 第 11–12 页：OSD/CLS baseline 瓶颈实验
MODES=osd DATASETS="gist1m text2image10m deep100m sift100m" \
  scripts/run-ppt-baselines.sh
```

运行前仍需设置 `CEPH_KEYRING` 与 `DATASET_ROOT`，并按需设置
`WINDOW_SECONDS`、`UPDATE_PARALLELISM` 和 `RUN_ROOT`。

阶段 1 的正式 compute/OSD 对照使用 `scripts/run-phase1-ab.sh --confirm-reset`。
该 runner 默认执行三次独立重复、交替模式顺序、每轮一致性检查和静态 Recall@10，
同时以原始向量验证抽样图边的语义局部性，并在结束后生成 `summary.md`；完整命令见
[实验复现手册](docs/experiment-runbook.md#6-运行阶段-1-严格-computeosd-对照)。
两个 runner 都会检查 `update.json`：compute 必须满足
`storage_access_mode=raw_rados`、`total_cls_exec_calls=0` 且原生 RADOS 调用数大于
0；OSD 模式必须实际产生 CLS 调用，否则当前轮次立即失败。

每次实验至少记录：Git commit、CLS 二进制哈希、Ceph 版本、数据集参数、并发度、pool size/PG 数量以及实际 `ceph pg map` 落点。当前 `size=1` 的池仅用于隔离研究开销，不具备生产级数据冗余。

## 文档入口

[项目交接](AGENTS.md)汇总项目目标、术语、源码和后台状态。[文档索引](docs/README.md)
提供现行报告与复现实验入口。[历史归档](docs/archive/README.md)收录较早的实验和已结项
方案。[实验数据索引](docs/experiment-evidence.md)定位各阶段的原始指标、查询结果、
运行清单和冻结图。
