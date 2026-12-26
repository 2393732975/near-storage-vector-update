# 近存储向量更新项目交接

项目为「基于近存储算子卸载的向量高效更新机制」。代码和正式报告以本仓库为准。现网交接更新于 **2026-12-26 UTC**，接手时重新读取集群、后台进程和结果目录。

## 现网状态与上线目标

部署和功能验收使用原有四台物理服务器上的同一套 cephadm 集群，FSID 为 `c83da116-1e8b-11f1-933d-cd48aa44d216`。目标是在这套集群上实测项目的 OSD/CLS 优化与 Ceph 原生 RGW/LanceDB，并让两路实验都落到同一套 SSD 和同等副本策略。

| 主机 | 管理地址 | 在役 OSD | 现场设备名 |
| --- | --- | --- | --- |
| n114 | 192.168.6.114 | `osd.2` | `/dev/sdb` |
| n115 | 192.168.6.115 | `osd.3` | `/dev/sdb` |
| n118 | 192.168.6.118 | `osd.0` | `/dev/sdc` |
| n119 | 192.168.6.119 | `osd.4` | `/dev/sdb` |

- 故障 `osd.1` 已从 cephadm、OSDMap 和 CRUSH 退役。`osd.2/3/4` 已沿用原编号重建为整盘 SSD，`osd.0` 继续在役。四 OSD 合计约 1,341 GiB。设备名用于定位，执行任何磁盘操作前复核序列号、LVM 和所属 FSID。
- **现网已完成 Vampire 滚动升级、项目双路径功能验收与原生 RGW/LanceDB 部署验收。** 4 MON、2 MGR（n115 活动、n114 备用）、4 OSD、4 crash 和 n115 上的单 zone RGW（`rgw.nsvuvector.n115.phjboo`，TLS 入口 `https://192.168.6.115:9443`）均运行 Vampire `22.0.0-3028-gc4a2f304`（派生镜像 `192.168.6.114:5443/nsvu/ceph@sha256:025d5855418b10b2acedfafdd83e807053a6fa5178003647b1559e8cf6ff6cb9`，镜像 ID `df449e17ca6d`），`min_mon_release` 为 `22 (vampire)`，`require_osd_release` 为 `vampire`。四 MON 均在 quorum，四 OSD 均 `up/in` 且通过 `ok-to-stop`，110 个池（含 6 个 RGW 池，均 `size=3/min_size=2`、`crush_rule 0`）共 327 个 PG 全部 `active+clean`，监控栈（4 `node-exporter` `1.9.1`、`prometheus`、`alertmanager`、`grafana`）全部 `running`。n114 的 MON 根文件系统约有 540 GiB 可用（30.68%），触发 `MON_DISK_LOW` 告警线，阈值沿用现网值。
- 四台宿主已远程升级到 Ubuntu 22.04.5、Linux `5.15.0-217-generic`、Python 3.10.12，Docker 为 `28.2.0-rc.1`。重启后核对了原 SSH 主机密钥、管理地址、LVM 和 Docker。n114 的 `sudo -n ceph` 使用已复验的 Jammy 17.2.9 管理客户端。四台有旧 MLNX_OFED `openibd` 模块不匹配和网络启动等待超时记录，Ceph 的以太网 TCP 通信已验收。
- 110 个池均使用 `size=3/min_size=2`（原 104 个池 + 6 个原生 RGW 池）。经授权清理了 102 个历史项目实验池中的 1,089 个对象，保留池定义。`rbd` 的 1,000 个对象清单与四个正文样本一致，离线 `rados export` 归档位于 n115 的独立系统盘，已复验 SHA-256。归档清单见 n114 的 `/home/hhf/ceph-inplace-upgrade/maintenance-20261222-nO7L5d/offhost-archive.jsonl`。
- 2026-12-23 在四节点现网用临时三副本池验收了 **Compute**。768 条向量、32 次覆盖、32 条查询，8 条覆盖验证查询全部命中新向量，Recall@10 为 100%，checker 零错误零告警。Jammy 测试构建显式使用其库目录和支持所需符号的系统 C++ 运行库，临时池已清理。物理验收原始结果见 n114 的 `/home/hhf/ceph-inplace-upgrade/physical-vector-deployment-20261224/squid-summary.json`。
- 四个在役 OSD 均已加载包含 `hnsw_global` 与内置 `lock` 的 Vampire 派生镜像，运行时生效 `osd_class_load_list`（含 `hnsw_global`）及 `osd_max_write_op_reply_len=128`。**项目 OSD/CLS 优化与原生 RGW/LanceDB 的四节点现网功能验收及六规模（GIST10K/100K/1M、Text2Image10M、SIFT-1M、Deep-1M）四组同盘三副本对照实验均已全部完成并结项**。[Vampire 双路径正式报告](docs/reports/vampire-dual-path-nsvu-vs-rgw-lancedb-2026-12-26.md)

## 现网升级交接

- 用户于 2026-12-24 明确接受符合验收要求的 Vampire 开发版，并要求部署在上述物理集群。**Squid → Umbrella 滚动升级已在原 FSID 完成并通过验收**，03:33 UTC 启动，执行证据及原数据读回见 `umbrella-final-verify.log` 和 `umbrella-verified-*.json`。固定 Umbrella 21.2.2 镜像为 `quay.io/ceph/ceph@sha256:f2b9ba5d37f385a605906d879ff33f680efcd7293f32739305e589a5a3cfdefb`。n115 直拉超时，通过 n114 传输同一镜像并以官方摘要重新验证。升级后原 `rbd` 的 1,000 个对象和四个正文样本一致，原池副本数及 autoscale 模式已复查。Cephadm 升级期自动静默的认证迁移提示已恢复。对 53 个当前对象数为零的实验 PG 执行了定向 deep-scrub，已清除 OSD 重启后重新上报的旧大 OMAP 统计，记录见 `umbrella-empty-omap-cleared.json`。
- 接手时先运行 `sudo -n ceph orch upgrade status` 和 `sudo -n ceph versions`，再读取证据目录内的版本、健康及池配置。当前操作使用原维护授权和原数据盘。
- 按 **Squid → Umbrella → Vampire 开发版** 分段推进。现网 cephadm 已明确拒绝 Squid 直接跨三代升级到 Vampire。当前已取得官方 CI 镜像 `quay.ceph.io/ceph-ci/ceph@sha256:03ee2aacdc77bd3530200b4527c79559a82d5b3948944e406fe9dd7a237f19bd`，版本为 `22.0.0-3028-gc4a2f304`，源码提交 `c4a2f3042fd4c3a01b6ca98ea1f4e36d7011af9d`。镜像包含 LanceDB 共享库，RGW 可读出 `rgw_s3vector_backend=rgw`。包身份与后端选项已核对，四节点真实 ANN 和数据恢复仍须验收。项目适配提交为 `fceec5dfe2936d6c3d909fd7365cbfb17c045c8d`（`vampire-compat` 分支），用该候选的匹配源码和运行环境构建 CLS 与客户端。
- Vampire 官方基础镜像已在四台物理机按摘要运行版本探针，Umbrella 上执行 `orch upgrade check` 已识别这份基础镜像。项目适配版编译及五项 `make check` 通过，使用目标源码、同版 debugsource 提供的生成头、按目标环境探测生成的 `acconfig.h`、Ceph 指定的 Boost 1.87 和目标镜像中的运行库。插件 SHA-256 为 `8a3951ca254f0fe1c215c0852bafb28cb33a0c78dc6229b48ba34fc8079c3f30`。派生镜像在默认类目录添加插件，并确认 `lock` 和 RGW LanceDB 仍在。下一跳须以派生镜像摘要重新走 cephadm 检查及实际功能验收。
- n114 开设仅面向本集群发布物的只读 OCI 镜像库 `192.168.6.114:5443`，使用 Distribution 3.1.5 和双向 TLS。系统级 `nsvu-image-registry.service` 已启用并以 hhf 运行，工作目录为证据目录下的 `registry/`。证书信任限定于各宿主的 `/etc/docker/certs.d/192.168.6.114:5443/`，客户端私钥分别留在各宿主。派生镜像为 `192.168.6.114:5443/nsvu/ceph@sha256:025d5855418b10b2acedfafdd83e807053a6fa5178003647b1559e8cf6ff6cb9`。cephadm 已从 Umbrella 识别这个固定摘要。升级前逐宿主核对镜像、插件哈希、内置类和 LanceDB。镜像库需要在后续守护进程重部署时可用。
- **Umbrella → Vampire 滚动升级已在原 FSID 完成并通过验收。** 03:49 UTC 启动并按要求暂停在 `1/21`（暂停快照见 `vampire-user-pause-*`）；续跑前排查并修复了因 n115 直连 `cdn01.quay.io` 重置而缺少 `quay.io/prometheus/node-exporter:v1.9.1` 镜像导致的 `node-exporter.n115` 异常（从 n114 导出同一镜像导入 n115 并 `redeploy` 恢复 `running`）。05:16 UTC 执行 `ceph orch upgrade resume`，05:21 UTC 收敛至 `21/21`（`vampire-resume.log`、`vampire-final-verify.log`、`vampire-verified-*.json`）。`verify-physical-release.py vampire` 验收通过：4 MON、2 MGR、4 OSD、4 crash 均收敛至 `22.0.0-3028-gc4a2f304`（镜像 ID `df449e17ca6d`），`min_mon_release=22 (vampire)`、`require_osd_release=vampire`，原 `rbd` 1,000 对象清单和 4 个正文样本 SHA-256 一致，四 OSD `ok-to-stop` 全部通过。升级期 `noautoscale` 已自动解除，CephX 认证迁移提示已自动恢复显示。对 54 个零对象 `nsvu*` 实验 PG 执行定向 deep-scrub，清除了 OSD 重启后重新上报的旧大 OMAP 统计（`vampire-empty-omap-before.json`、`vampire-empty-omap-cleared.json`）。四 OSD 均已实时复核 `osd_class_load_list`（含 `lock` 与 `hnsw_global`）及 `osd_max_write_op_reply_len=128`。
- **四节点三副本项目功能验收已通过**（05:31 UTC，证据目录 `/home/hhf/ceph-inplace-upgrade/physical-vector-deployment-20261224/project-accept-c21lMRrU/summary.json`）。在三副本临时池与最小权限专用客户端下，使用 768 条 32 维向量、32 次 4-worker 覆盖更新与 32 条终态查询，三组（`compute`、`modulo`、`metis`）均实现 0 更新失败、0 重试、初/终全量 checker 零错误零告警、8/8 覆盖 Top-1 命中及 **Recall@10 = 100%**。其中 `compute` 原生 RADOS 调用 `40,708` / CLS `0`；`modulo` CLS 调用 `34,242`；`metis`（METIS + 一级聚合 + 二级微批）CLS 调用降至 `19,974`，距离批均 `2.275` / 最大 `23` 候选，二级微批将 `15,039` 子请求合并为 `11,092` 次 multi-query RPC（单 RPC 最多 4 个子请求），`nsvu-cls-replay-probe` 通过（`reserve_replay_advanced_meta=false`、`finalize_replay_advanced_meta=false`）。15 个临时池和 3 个测试客户端已全部清理。
- **单 zone 原生 RGW/LanceDB 部署与 ANN/重启读回验收已通过**（05:35 UTC，证据见 `rgw-effective-config.jsonl`、`rgw-native-summary.json`、`rgw-ann-stats.json`、`rgw-pools-summary.json`、`rgw-restart-readback.json`）。在 n115 部署 `rgw.nsvuvector.n115.phjboo`（TLS `https://192.168.6.115:9443`，`cephadm-signed` 证书），通过 `ceph config show-with-defaults` 验证生效 `rgw_s3vector_backend=rgw`、`rgw_s3vector_data_s3_bucket=false`、`rgw_s3vector_index_type=ivf_flat`、`rgw_enable_apis` 含 `s3vectors`。创建测试用户 `nsvu-vector-physical`（凭据仅存受保护文件 `rgw-vector-user.json`）后完成全套验收：写入 768 条向量约 2 秒内后台 ANN 收敛为 `numIndexSegments=1`、`numIndexedRows=768`、`numUnindexedRows=0`，`default.rgw.buckets.data` 等 6 个 RGW 池均为 `size=3/min_size=2`（`crush_rule 0`）并真实落盘 37 个数据/索引对象；32 次覆盖后 32 条查询 **Recall@10 = 100%**（8/8 覆盖 Top-1 命中且精确点读一致）、删除 1 条向量生效；执行 `ceph orch daemon restart --force` 确认容器 ID 由 `db17b680ddd2` 重建为 `d7db38f340cc` 后重启读回全部通过（`overwrites_recovered=8`、`deleted_vector_absent=true`），测试向量桶和索引已清理，RGW 服务保留在线。
- **`vampire-compat` 分支（`fceec5d`）已审阅并合入 `main`（`a79f72f`），四节点三副本双路径规模化对照实验及原生 RGW/LanceDB 源码级机制调研均已完成**（2026-12-24 至 2026-12-26 UTC，驱动脚本 [run-vampire-dual-path-benchmark.py](scripts/run-vampire-dual-path-benchmark.py)，绘图脚本 [plot-vampire-dual-path.py](scripts/plot-vampire-dual-path.py)，正式报告见 [Vampire 双路径对照报告](docs/reports/vampire-dual-path-nsvu-vs-rgw-lancedb-2026-12-26.md) 与 [RGW/LanceDB 架构与更新机制深度调研报告](docs/reports/ceph-rgw-s3vectors-lancedb-architecture-and-update-mechanism-2026-12-26.md)）。在四节点同一套 SSD、三副本策略下，完整对比了 `rgw_lancedb`、`nsvu_compute`、`nsvu_osd_modulo`、`nsvu_osd_metis_l1l2` 四组在 GIST10K/100K/1M、Text2Image10M、SIFT-1M 和 Deep-1M 上的表现：
  - **四大百万至千万级数据集在线覆盖更新**：`nsvu_osd_metis_l1l2` 实时维护 HNSW 图的均延较仅落 delta 的 `rgw_lancedb` 快 **8.87×–27.70×**、P99 降 **8.59×–26.55×**（GIST1M `1.43s` vs `39.49s`；Text2Image10M `15.52s` vs `168.00s`；SIFT-1M `1.06s` vs `10.84s`；Deep-1M `1.23s` vs `10.90s`），全部零失败、终态 checker 零错误零告警、8/8 覆盖 Top-1 命中，三副本存储占用省 **1.40×–2.94×**、对象数少 **57×–135×**；高维 GIST1M 查询亦以 `805ms` vs `2,380ms`（P99 降 `10.2×`）反超 RGW。
  - **RGW/LanceDB 源码级根因实证**：源码审计确认 `CreateIndex` 仅在 0 行空表上建 `key_idx` BTree，全仓从未调用 `lancedb_table_optimize()`（无标量索引刷新、无 compaction、无旧版本清理），导致 `PutVectors` upsert 全表扫描呈严格 $O(N^2)$（Text2Image10M 逐百万耗时 `+700s/M`、$R^2=0.9993$，总耗时 `11.46h`，`GetVectors` 点读退化至 `11.5–12.2 min`）、GIST100K 默认入库出现 **8.15×** 空间放大；GIST10K 触发真实同步全量 IVF_FLAT 后台重建期间查询 P99 暴涨 **9.6×**（`344ms → 3,312ms`）；协议硬编码 `float32` 与 `cosine`/`euclidean`，不支持 `IP` 与 `uint8`。
  - 所有双路径临时实验池、最小权限测试客户端、RGW 测试向量桶及 RGW GC 均已清理，动态调优参数（`rgw_s3vector_index_min_rows=256`、`rgw_s3vector_max_put_vectors=500`）已恢复默认。当前后台正按用户指令执行 SIFT100M 与 Deep100M 的三副本 NSVU 三组对照实验。
- 升级前核对停写、独立备份、维护窗口、全节点镜像、健康状态和 runner 锁。每跳以相同 FSID、守护进程版本收敛、最低版本标记、四 OSD `up/in`、PG 全部 `active+clean` 及原数据读回放行。旧的每 owner 单副本配置是历史实验口径。新测试池按现网三副本策略核对实际主 OSD。
- 在四个实际 OSD 的镜像默认类目录部署同版本 CLS，保留 Ceph 内置类。`devicehealth` 曾因替换整个类目录而缺失内置 `lock`，已修复。最终现网验收要证明项目实际发起 CLS 和多查询合批、覆盖及检索结果正确、checker 通过，也要在 Ceph 自带 RGW 中验证创建索引、写入、覆盖、删除和真实后台 ANN 建索引。每步落地后更新本页的运行版本、镜像摘要和验收记录。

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

## 历史实验进度与工件

2026-12-15 UTC 记录：**24/24 组已全部结项验收**（GIST1M 6/6、Text2Image10M 6/6、SIFT100M 6/6、Deep100M 6/6），后台无运行中的实验进程，Ceph 集群已恢复 `135/135 active+clean`、`bluestore_slow_ops_warn_lifetime = 86400`，无残留 `BLUESTORE_SLOW_OP_ALERT`。

- 四个数据集的最终归集目录分别为：GIST1M（见 [GIST1M 专项报告](docs/reports/metis-gist1m-layout-evaluation-2026-11-30.md#原始工件)）、Text2Image10M（`results/text2image10m-six-arm-resume-20261210T115147Z/`）、SIFT100M（`results/sift100m-six-arm-supervised-20261212T061136648444Z/`）、Deep100M（`results/deep100m-six-arm-supervised-20261214T202936492608Z/`）。各目录均含校验通过的 `summary.json`、`manifest.json` 与 `status.json`（`state: "completed"`）。
- Text2Image10M、SIFT100M 与 Deep100M 均按重导入协议（`reimport`）执行，SIFT100M 与 Deep100M 由 `scripts/six_arm_supervisor.py` 与 `scripts/six_arm_checkpoint.py` 监督断点恢复与合规告警过期（严格遵循不屏蔽告警、`bluestore_slow_ops_warn_lifetime` 临时过期后立即恢复校验为 `86400`）。RADOS 快照已通过小规模回滚验证，保留用于后续重复实验按容量评估。
- 研究后续包括 METIS 多轮重复、零等待异步对照和持续更新并发检索场景。当前运维工作优先完成四节点双路径部署和功能验收。[四数据集六组正式报告](docs/reports/four-dataset-six-arm-evaluation-2026-12-15.md) · [实施方案](docs/optimization-implementation-plan.md)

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
- 启动或恢复前核对上文的现网 FSID、Ceph 版本、集群健康、PG、物理映射、剩余空间和 runner 锁 `results/.high-recall-experiment.lock`。保持健康告警可见。
- 池初始化、清理和 CLS 部署会修改运行中的 Ceph，须有用户授权，并按实验手册验证目标。每轮记录 Git commit、CLS 哈希、Ceph 版本、数据集/图/布局哈希与参数、并发度、池和 PG 放置。保留原始日志、阶段指标和产物目录。
- Git 变更前执行 `git status --short --branch`，保留其他工作树修改。按逻辑块实现并验证，检查 `git diff` 和 `git diff --check`，只暂存明确路径并核对 `git diff --cached --name-status`。提交格式为 `type(scope): imperative summary`，正文记录验证范围与限制。检查提交后正常推送到目标分支。
- Git 只提交源码、文档、发布图表及配置示例。数据集、原始实验输出、凭据、机器配置和构建产物保留在仓库之外或 ignored 目录。实验历史归档保留文档、图表及原始数据索引。
