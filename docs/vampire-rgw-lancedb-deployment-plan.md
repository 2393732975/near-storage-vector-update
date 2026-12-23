# 现有四节点 Ceph 原地升级与 RGW/LanceDB 部署计划

2026-12-22 UTC · 已完成整盘重建、第一跳 Squid 升级和四台宿主的 Ubuntu 22.04 升级。复用 n114、n115、n118、n119 和现有物理盘，在同一个 FSID 内调整 SSD 布局并执行 cephadm 原地升级。达到 Vampire 后启用 Ceph 原生 RGW/LanceDB，并部署近存储向量更新项目的兼容版本。项目和 RGW 对照所用的 Ceph 池均落到 SSD，使用同等的副本策略。n114 的虚拟环境用于演练、发布物验证和故障复现。

**滚动升级的放行条件见第 4 节。** 开始维护前，四个活动 OSD 均未通过 `ok-to-stop`。先解决单副本造成的重启阻塞，再逐盘改造。版本升级使用维护窗口内重新核对的 Ceph 健康、镜像和运行时结果。

### 2026-12-22 第一阶段执行记录

- 开场保存了 MON map、OSDMap、CRUSH map、池配置、cephadm 服务规格和认证备份。VM 已导入生产项目的 `nsvu_meta`，正文和 OMAP 校验一致。取证和备份保存在宿主受控目录。
- n118 的故障 `osd.1` 已通过普通 cephadm 流程退役。OSDMap、CRUSH 放置桶和 cephadm 守护进程清单均已移除该实例，原盘未清理。删除 CRUSH 权重后，Ceph 对其余 OSD 上的一部分 PG 重新计算了放置。随后按 PG 恢复结果放行下一项操作。
- 获得授权清理现有项目实验数据后，停止全量实验归档。已清除 102 个项目实验池中的 1,089 个 `hnsw.*` 对象，并逐池确认 HEAD 对象清单为空。保留池定义和放置记录，逐批调整至 `size=3/min_size=2`。四个在役 OSD 分别通过 `ok-to-stop`。`rbd` 池有 1,000 个 RADOS 基线对象，保持其三副本策略，已导出归档并在 VM 对全部 1,000 个条目完成导入试运行。`.mgr` 继续作为系统池使用。
- `osd.2/3/4` 已沿用原编号改为整盘，容量分别为 223.6、223.6、447.1 GiB。加上 n118 的 `osd.0`，四 OSD 合计约 1,341.4 GiB，135 个 PG 回到 `active+clean`。整盘前后的 `rbd` 对象清单及四个样本正文校验一致，完整归档在 n115 独立系统盘完成校验。回填并发在换盘维护期间从 1 临时调至 2，验收后已恢复。
- 旧项目曾将各 OSD 的 `osd_class_dir` 指向自定义目录，导致 `devicehealth` 所需的内置 `lock` 类无法加载。通过单 OSD 可停检查逐个恢复镜像默认类目录并重启，随后用原 `.mgr` 数据库验证 MGR 恢复，`rados lock list` 可正常读取 SQLite 文件的锁信息。Vampire 发布物应在镜像默认类目录中增加项目 CLS，保留镜像内置库。[Ceph SQLite VFS](https://docs.ceph.com/en/quincy/rados/api/libcephsqlite/)
- 四台主机均为 Ubuntu 20.04.6，默认 Python 为 3.8.10。CPU 特征通过 x86-64-v3 预检，宿主 Python 与 cephadm 实际调用路径仍需在进入 Umbrella 前解决。n114 的 MON 空间触及 30% 告警线，已启用 n115 独立 NVMe 文件系统上的归档校验，空间告警按现场实际可用空间复查。[Umbrella 运行要求](https://docs.ceph.com/en/latest/releases/umbrella/#v21-2-0-umbrella)
- 现网 `ceph orch upgrade check` 将 Quay 上摘要 `sha256:7ee84bfe74b0c3b13645338c71c21e08d4e1dd487e60200ddc9bfe230d2d765b` 识别为稳定版 Squid 19.2.8，该摘要用于第一跳。[Squid 发布说明](https://docs.ceph.com/en/latest/releases/squid/#v19-2-8-squid)

### 2026-12-22 Squid 升级执行记录

- 在 n114 的独立单机 VM 内，以 1 MON、2 MGR、3 OSD 演练 Quincy 17.2.8 → Squid 19.2.8，校验升级前后的 RADOS 正文、xattr 和 OMAP 一致。Quincy 的宿主辅助脚本在演练 VM 内修正了 Ubuntu 24.04 上带空格的 AppArmor profile 名解析。现网 Ubuntu 20.04 直接通过四台宿主预检并按发行版默认 cephadm 流程运行。
- 四台宿主均验证了已锁定摘要的 Squid 镜像。n115 直拉其中一层超时，从 n114 导入同一镜像内容后，以原 Quay 摘要再次拉取和启动成功。演练 VM 释放后，现网在 `HEALTH_OK` 下启动滚动升级。
- 现网 4 MON、2 MGR 和 4 OSD 均已收敛到 Squid 19.2.8，最低 MON 和 OSD 发行版均为 Squid。确认原 FSID、135 个 `active+clean` PG 和四个独立可停检查。Cephadm 升级完成后恢复原有 PG autoscaler 设置。使用现有客户端读回 `rbd` 的 1,000 个对象清单，四个正文样本的 SHA-256 均与换盘前一致。
- 升级重启后对 54 个保留旧大 OMAP 统计的项目 PG 重新执行 deep-scrub，确认该项告警消失。Cephadm 已完成 OSD 守护进程密钥轮换。截止当轮验收，`HEALTH_WARN` 仅含 CephX 迁移提示。现网保留旧客户端认证兼容，仍有 11 个客户端身份需要逐项核对。[Squid CephX 密钥轮换](https://docs.ceph.com/en/squid/rados/configuration/auth-config-ref/#upgrading-and-rotating-cephx-keys)
- Umbrella 要求所有宿主的 cephadm 使用 Python 3.9 或更新版本，宿主变更按第 3.4 节维护窗口审阅。Vampire 稳定版发布后再按第 2 节安排正式 RGW/LanceDB 部署。[Umbrella 运行要求](https://docs.ceph.com/en/latest/releases/umbrella/#v21-2-0-umbrella) · [Ceph 发布计划](https://www.ceph.io/en/users/releases/)

### 2026-12-22 Ubuntu 22.04 宿主演练

- 在 n114 的独立 VM 上，将 Ubuntu 20.04.6 原地升级到 Ubuntu 22.04.5 并自动重启。重启后以原 SSH 主机密钥重新连接，确认默认 Python 3.10.12、Docker 自动启动、同一摘要的 Squid 容器恢复，以及独立 LVM 样本正文校验一致。VM 使用 UEFI，四台实机使用 BIOS，实机逐台复核了 GRUB 所指的原 NVMe 系统盘。[Ubuntu Server 跨发行版升级](https://ubuntu.com/server/docs/how-to/software/upgrade-your-release/)
- 四台实机使用同一套 Ceph 的滚动维护窗口，顺序为 n119、n118、n115、n114。每台先通过主机和 OSD 可停检查，再开始 Ubuntu 安装与重启。SSH 重连后核对原身份、系统盘和 LVM 映射、管理地址、Docker 及 cephadm 健康。每次等到四 MON、四 OSD 和全部 135 个 PG 恢复后才进入下一台。[Squid 主机维护流程](https://docs.ceph.com/en/squid/cephadm/host-management/#maintenance-mode)
- n119 首次重启已进入 Ubuntu 22.04.5，GRUB 仍选择原来固定的 5.4 内核。四台原配置均固定此内核。复核 NVMe 启动设备、initramfs 和网卡所用的 `igb` 驱动后，使用 GRUB 单次试启动 Jammy 的 5.15 内核。验证 SSH、Docker 和系统盘及 OSD 物理卷映射后，才指向已试启动的内核，保留旧内核菜单入口。[Ubuntu grub-reboot 手册](https://manpages.ubuntu.com/manpages/jammy/man8/grub-reboot.8.html)
- n114 同时承载操作入口、原 Grafana、Prometheus、Alertmanager 和实验 VM。最后处理 n114 时，先在 n115 临时增加监控副本并切换活动 MGR，用 n114 持久化的 systemd 任务完成重启后的校验和退出维护。四台机器的 BMC 均报告相同管理地址，远程带外恢复入口尚未核实。若主机在重启后无法恢复原 SSH 入口，需要现场控制台协助。[Squid 监控服务](https://docs.ceph.com/en/squid/cephadm/services/monitoring/) · [MGR 切换](https://docs.ceph.com/en/squid/mgr/administrator/#high-availability)

### 2026-12-23 四台宿主升级验收

| 主机 | Ubuntu | 运行内核 | 默认 Python | Docker |
| --- | --- | --- | --- | --- |
| n114 | 22.04 | `5.15.0-217-generic` | `Python 3.10.12` | `28.2.0-rc.1` |
| n115 | 22.04 | `5.15.0-217-generic` | `Python 3.10.12` | `28.2.0-rc.1` |
| n118 | 22.04 | `5.15.0-217-generic` | `Python 3.10.12` | `28.2.0-rc.1` |
| n119 | 22.04 | `5.15.0-217-generic` | `Python 3.10.12` | `28.2.0-rc.1` |

- 四 MON 在 quorum、四 OSD 均 up/in、135 个 PG 全部 `active+clean`。现网运行 Squid 19.2.8。`rbd` 池的 1,000 个对象和升级前清单相符，4 个正文样本的 SHA-256 一致。原项目 PG 陈旧的大 OMAP 统计已通过定向 deep-scrub 清理，健康状态保留已有 CephX 提示。
- n114 的原监控规格、活动 MGR 和两台验收 VM 均已恢复。四台主机均完成远程重启并以原 SSH 主机密钥重连。执行证据保存在 n114 的 `/home/hhf/ceph-inplace-upgrade/ubuntu-jammy-20261222/four-hosts-ubuntu22-accepted.json`。
- n115 重启后的 SSH 启动超出了最初的九分钟等待窗口。待网卡和 SSH 自行恢复后，接续原重启的验收。n114 在下载阶段遇到镜像连接错误，核对包数据库和软件源后，以 Ubuntu 签名索引验证的缓存重试。
- 四台宿主的旧 MLNX_OFED `openibd` 启动报模块不匹配，`systemd-networkd-wait-online` 报超时。ConnectX-6 的链路状态均为 `ACTIVE`。Ceph 通过以太网的 TCP 管理和数据读回均已验证。
- n114 的 Focal `ceph-common` 由 Ubuntu 升级器移除。已换用 Ubuntu Jammy 的同版本 17.2.9 客户端，复验普通 `sudo -n ceph` 管理命令。

宿主 Python 已满足 Umbrella 的最低版本要求。Squid → Umbrella 仍按第 4 节在隔离环境演练并独立验收。正式 RGW/LanceDB 部署继续按第 2 节的 Vampire 发布物和功能验收执行。

## 1. 现网基线与首要阻塞

| 项目 | 2026-12-22 维护开始前的只读结果 |
| --- | --- |
| 软件与控制面 | Quincy `17.2.8`，cephadm 管理。4 MON 在 quorum，n115 为活动 MGR、n114 有备用 MGR。当前没有升级任务。MON 最低发行版和 `require_osd_release` 均为 Quincy |
| 数据面 | n118 的 `osd.0`、n114 的 `osd.2`、n115 的 `osd.3`、n119 的 `osd.4` 为 `up/in`，n118 的 `osd.1` 已 `down/out`。4 个活动 OSD 均使用现有设备 |
| 池和放置 | 104 个池，135 个 PG `active+clean`。102 个池为 `size=1/min_size=1`，`.mgr` 和 `rbd` 是 `size=3/min_size=2`。所有池使用现有复制规则，OSDMap 有 72 条 `pg_upmap_items` |
| 单个 OSD 可停检查 | `osd.0` 会使 42 个 PG 不可用，`osd.2`、`osd.3`、`osd.4` 各会使 20 个 PG 不可用，四项均返回 `ok_to_stop=false` |
| 健康 | `HEALTH_ERR`。55 个大 OMAP 对象，`devicehealth` 报磁盘 I/O 错误，现网读数还出现前后向心跳慢告警，最长约 4.1–4.7 秒 |
| 空间与运行时 | 集群显示约 797 GiB 可用，较小 OSD 为 n114/n115 的两个 111 GiB 设备，各剩约 88 GiB。n114 为 Ubuntu 20.04.6，默认 `python3` 为 3.8.10，宿主根文件系统约 558 GiB 可用。其他三台需通过授权入口核对 Python、CPU 指令集、内核、Docker、LVM、系统根盘空间与备份容量 |

PG 的 `active+clean` 表示已达到该池当前的复制策略。一个单副本 PG 正常时也会显示 clean，唯一 OSD 停止时该 PG 会失去可服务的副本。cephadm 滚动升级依赖可停检查，维护窗口中的业务停写也需要配合消除这道编排阻塞。[Ceph 的可停检查](https://docs.ceph.com/en/latest/man/8/ceph/#osd) · [Quincy cephadm 升级机制](https://docs.ceph.com/en/quincy/cephadm/upgrade/) · [本项目现有布局](reports/metadata-management-and-crush-placement-2026-11-23.md)

### 在役设备和分区复核

现场复核确认，n118 的 `osd.0` 对应 `/dev/sdc`，当前 `up/in` 且 SMART 总体检查通过，继续在役。故障 `osd.1` 对应同机 `/dev/sdd`，序列号 `S45PNC1RC02813`。最新读数仍为 SMART 总体失败，属性 202 当前值 1、阈值 10，设备保留此前的短自检失败记录。Ceph 的 `safe-to-destroy` 已通过 `osd.1`，实施时按第 3.3 节从集群移除该故障实例。[历史短自检和型号记录](archive/reports/baseline-preparation-stop-diagnosis-2026-11-19.md#5-软件侧排查与授权短自检)

| 主机 | 在役 OSD 所用分区 | 同盘另一分区的现状 |
| --- | --- | --- |
| n114 | `osd.2` 使用 `/dev/sdb1`，111.0 GiB | `/dev/sdb2`，112.6 GiB，未发现文件系统或 LVM 签名、挂载或 swap |
| n115 | `osd.3` 使用 `/dev/sdb1`，111.0 GiB | `/dev/sdb2`，112.6 GiB，未发现文件系统或 LVM 签名、挂载、swap 或打开它的进程 |
| n119 | `osd.4` 使用 `/dev/sdb1`，223.0 GiB | `/dev/sdb2`，224.1 GiB，未发现文件系统或 LVM 签名、挂载、swap 或打开它的进程 |

三个第二分区所在的 SSD 都已纳入整盘改造目标。每块盘最终只运行一个 OSD，继续保持四个物理主机故障域。此举增加每个 OSD 的可用容量，现有 SSD 的介质类型与随机读取特性继续作为正式实验基线。四台主机的 4 TB HDD 保留其现有归属。

## 2. 版本路线和两个目标档位

首选桥接路线是 **Quincy `17.2.8` → Squid `19.2.8` → Umbrella `21.2.2` → 经批准的 Vampire `22.2.z`**。Squid 的发布说明明确给出 Quincy 升级入口。Ceph 的稳定版政策覆盖从前两代稳定版滚动升级，因此从 Squid 直达 Umbrella 优先演练，以减少一次全量守护进程重启。若实际发行说明、镜像或演练有阻塞，再采用 Squid → Tentacle `20.2.6` → Umbrella。若阻塞来自宿主运行时或健康告警，先解除原有阻塞。桥接版本是文档当日已发布的点版本，执行前重新锁定版本及镜像摘要。每跳单独验收，MGR、MON、OSD 及最低版本标记收敛后再开始下一跳。[稳定版升级政策](https://docs.ceph.com/en/latest/releases/#stable-releases) · [Squid 升级说明](https://docs.ceph.com/en/latest/releases/squid/#upgrading-from-quincy-or-reef) · [Tentacle 升级说明](https://docs.ceph.com/en/latest/releases/tentacle/#upgrading-from-reef-or-squid) · [三个点版本的官方公告](https://ceph.io/en/news/blog/2026/v21-2-2-v20-2-6-v19-2-8-combo-released/) · [cephadm 版本检查实现](https://github.com/ceph/ceph/blob/cd11c234a14263d1aa406bbce69b7ad5df171be1/src/pybind/mgr/cephadm/upgrade.py)

| 目标档位 | 选择与放行条件 |
| --- | --- |
| **有稳定版后启用** | 默认把同一套集群升级到通过验收的 Umbrella，待 Vampire 稳定版可用后，在现有 n114 VM 上从上一版做真实 cephadm 升级演练，再升级现网。Umbrella 是可停留的稳定桥接点，项目与 RGW 双路径交付在 Vampire 验收后完成 |
| **需要提前启用原生向量** | 现有 VM 已验证 Vampire 提交 `cd11c234a14263d1aa406bbce69b7ad5df171be1` 的原生后端与真实 ANN，可作为功能参照。若管理员明确接受实验集群运行开发版，从合法可追溯的 Vampire 构建中选择候选，核对维护修复、实际版本标识、cephadm 可升级性和回退演练，再审议从已验收的 Umbrella 向该候选前进。当前 vstart 输出的短版本为 `d11c23`，属于源码构建；发布物需实证能被 cephadm 正确解析、识别和编排 |

Vampire 启动开发周期的 `v22.0.0` 中，后台表处理仍是模拟等待。固定 VM 提交有真实后台建索引实现。直接只给 Quincy 增加 Vampire RGW 会引入跨代 RGW、MON、OSD、librados 组合，现有证据只覆盖全栈同版，实施路线以同一目标发行版的守护进程和客户端为准。[官方发布计划](https://www.ceph.io/en/users/releases/) · [v22.0.0 后台处理](https://github.com/ceph/ceph/blob/v22.0.0/src/rgw/rgw_s3vector_background.cc) · [已验证提交的后台实现](https://github.com/ceph/ceph/blob/cd11c234a14263d1aa406bbce69b7ad5df171be1/src/rgw/rgw_s3vector_background.cc)

## 3. 原地升级前的处理顺序

### 3.1 停写、盘点与独立备份

1. **确定维护范围。** 按服务和池确认所有写端，包含项目 Coordinator、导入和清理脚本、定时任务及可能使用 `rbd` 的其他客户端。准备当前实验运行清单和维护窗口。项目部分停写并持有共享 runner 锁，等在途更新结束，保存最后一个确认更新、活跃 label、布局指纹和全量 checker。对其他客户端分别由负责人确认停写或连续性要求。
2. **保留源配置与数据。** 保存 cephadm 服务规格、守护进程镜像摘要、MON/OSDMap、CRUSH、池和 namespace、PG 映射、已有 upmap、CephX 配置与认证的受控备份。关键项目池对当前数据做 `rados export`，RBD 由其应用负责人导出一致性副本，单列快照、克隆、镜像依赖。可重建的历史实验保存冻结图、布局、覆盖和查询工件、日志与哈希。对象数为零的池仍核对快照、克隆和归属，现网已有无 head 对象却占用数据的样例。对持续写入的跨池项目，备份一致性来自停写与排空。
3. **验证恢复。** 备份保存在 Ceph 数据设备之外，经核准可用 n114 的独立宿主文件系统作暂存，有可靠独立备份位置时再做一份复制。核对容量和 SHA-256，用现有 VM 恢复有代表性的一组项目池，校验正文、xattr、OMAP、活跃 label 和查询。对无法从冻结输入重建的内容，要求可读备份及可重复的恢复记录。池快照与数据同属原集群，可作本地复位工件，独立恢复依赖外部备份。恢复演练须写明预计中断和可接受的数据丢失范围。[rados 导出导入](https://docs.ceph.com/en/latest/man/8/rados/) · [RBD 快照、克隆及导出](https://docs.ceph.com/en/latest/man/8/rbd/) · [项目快照与 checker](experiment-runbook.md#用-rados-快照恢复实验索引)

### 3.2 健康问题与单副本整改

| 风险 | 处理方法 | 放行要求 |
| --- | --- | --- |
| `devicehealth` 与心跳 | 取现有 MGR、OSD 和内核的设备及链路日志，核对 SMART、LVM/BlueStore、磁盘和网卡负载、丢包及时间同步。对 `osd.1` 复核 PG、服务依赖与设备身份后独立退役 | 活动 OSD 无持续 I/O 错误和心跳异常。故障 `osd.1` 按第 3.3 节从集群移除 |
| 大 OMAP | 将告警定位到池、对象和当前用途，检查 deep-scrub、导出和重恢复耗时。项目大对象如需细分，以冻结输入在维护完成后单独重导。保持告警可见 | 已逐项分类，能备份并读回，恢复及升级演练通过；受影响池的异常增长或活跃慢操作消退 |
| 102 个单副本池 | 先分为必须保留、可重建、待确认。优先在现有四个 OSD 上按池把保留数据扩成 `size=3/min_size=2`，使用 `host` 故障域。每批先扩 `size`、等复制完成且 PG clean、再设 `min_size`。保留原 upmap 和规则记录，逐批核对 acting set 与最满 OSD 的余量。确实已归档且可重建的实验池如需回收，走单独审批 | 形成完整池清单，四个 `ok-to-stop` 均通过。任何一项阻塞需定位到 PG 和池，即使该池为空。硬盘资源不足以满足可停门槛时，安排容量或归档变更后重测 |

单副本池的 `ceph df detail` 逻辑用量合计约 66.61 GiB。假设全部保留并由一副本升到三副本，新增逻辑副本量粗估约 133.23 GiB，实际写入由快照、对象和 OMAP、放置偏差、恢复余量共同决定。用现有 CRUSH/PG 和逐池容量清单预估最小 OSD 峰值，从小池先试并逐批回读 `ceph osd df tree`。复制动作全部发生在当前四个活动 OSD。历史固定主 OSD 的 upmap 逐条审查，相关实验池的结果和复现参数单独保留。当前单副本、单 PG 布局的旧复位脚本会删除重建固定名称池，从新版运行手册中隔离该入口。[CRUSH 故障域](https://docs.ceph.com/en/latest/rados/operations/crush-map/) · [池与 PG 说明](https://docs.ceph.com/en/latest/rados/operations/pools/) · [项目旧复位脚本](../scripts/initialize-experiment-pools.sh)

### 3.3 故障 OSD 移除与三块 SSD 整盘重建

目标是一台主机一块专用 SATA SSD 承载当前集群的 OSD。按期望保留 `osd.2`、`osd.3`、`osd.4` 的编号和各自主机。改造安排在 Quincy 版本内，验收后再开始版本迁移。

| 顺序 | 主机和设备 | 序列号 | 目标 |
| --- | --- | --- | --- |
| 先退役 | n118 `osd.1`，`/dev/sdd` | `S45PNC1RC02813` | 从当前 Ceph 集群移除故障实例，保留故障介质供交接 |
| 1 | n114 `osd.2`，`/dev/sdb1` → 整块 `/dev/sdb` | `50026B7782339015` | 约 111.0 → 223.6 GiB |
| 2 | n115 `osd.3`，`/dev/sdb1` → 整块 `/dev/sdb` | `50026B77823396FC` | 约 111.0 → 223.6 GiB |
| 3 | n119 `osd.4`，`/dev/sdb1` → 整块 `/dev/sdb` | `S45PNC1RC02815` | 约 223.0 → 447.1 GiB |

上述为整盘物理容量估算，实际 OSD 容量以 `ceph osd df tree` 为准。仅移除已停用的 `osd.1` 不减少当前有效容量。整盘改造后，四个活动 OSD 的原始容量预计由约 **892 GiB 增至 1,341 GiB**，增加约 **449 GiB**，可用逻辑容量仍按副本数、最满 OSD 与恢复余量核算。

1. **移除 `osd.1`。** 维护窗口内复核当前 FSID、n118、序列号、`down/out`、无 PG 和 `safe-to-destroy`。用 cephadm 的普通 OSD 移除流程，监控移除队列，确认 `osd.1` 从 OSDMap、CRUSH 和 cephadm daemon 清单消失。设备保持退役并保留原盘。对 n118 的 `osd.0` 与 MON 保持正常服务。[Quincy cephadm 移除 OSD](https://docs.ceph.com/en/quincy/cephadm/services/osd/#remove-an-osd)
2. **把可恢复性放在整盘清理之前。** 完成第 3.1 节备份和第 3.2 节副本整改。对待换 OSD 的全部 PG 保存池、acting set、快照及 upmap，确认其余三台主机容量够承接完整回填，并保有 `nearfull` 安全余量。每次仅处理一块盘，同一时间保持其余三台主机正常。按现场容量验证拟定的 `2 → 3 → 4` 顺序。重新确认待处理整盘的主机、序列号、`/dev/disk/by-id`、ceph-volume/LVM 标签以及 `sdb2` 无新增用途。
3. **逐台迁出并按原编号重建。** 使用 cephadm 的 `--replace` 流程排空目标 OSD，保留原编号的替换位置并观察 `ceph orch osd rm status`。待目标 PG 归零、`safe-to-destroy` 通过、旧守护进程退出后，按原 OSD ID 和 UUID 清理旧 BlueStore/LVM。Quincy 会拒绝直接 zap 仍有分区的整盘。旧 LVM 清理并复核两个分区无占用后，再清理经序列号确认的目标盘分区表。设备清单确认该整盘可用后，只向同一主机提交这一块盘。若实际部署分配了不同 OSD 编号，暂停并核对脚本和 upmap。[Quincy cephadm 替换 OSD 与保留编号](https://docs.ceph.com/en/quincy/cephadm/services/osd/#replacing-an-osd) · [旧设备与 LVM 元数据清理](https://docs.ceph.com/en/quincy/ceph-volume/lvm/zap/#removing-devices)
4. **恢复一个 OSD 后再处理下一个。** 单盘验收包括序列号、整盘容量、OSD 编号、`up/in`、`ssd` 类别、按整盘容量核对 CRUSH 权重、PG 回填完成和基线读回。cephadm 沿用 OSD ID 时可能同时沿用旧权重，应按容量校正后等放置收敛。下一轮开始前复核所有 PG `active+clean` 和待处理 OSD 的 `ok-to-stop`。整批完成后重新记录 OSDMap、CRUSH 以及项目 owner 的实际放置。[CRUSH 权重](https://docs.ceph.com/en/quincy/rados/operations/crush-map/#adjusting-osd-weight)

### 3.4 宿主、容器和客户端先决条件

- **四台宿主逐台预检。** 检查 `cephadm check-host`、宿主 Python、容器运行时、镜像可达性、时间同步、LVM/设备归属、根盘、CPU 与容器基线。Umbrella 起要求 cephadm 使用 Python 3.9 或更新版本，官方 Umbrella 镜像另要求 x86-64-v3。现网从 Ubuntu 20.04 的 Python 3.8.10 基线出发，通过获批的 Ubuntu 22.04 升级解决宿主解释器依赖。宿主重启和 Ceph 版本跳转分别验收。保留原 SSH、LVM 和 cephadm 服务身份，沿用现有 `sudo -n` 授权。[Umbrella 运行要求](https://docs.ceph.com/en/latest/releases/umbrella/#v21-2-0-umbrella) · [cephadm 主机先决条件](https://docs.ceph.com/en/latest/cephadm/install/#requirements)
- **逐跳核对客户端兼容。** Quincy 到新补丁版 Squid 前，按该版的 Critical Upgrade Steps 核对认证迁移。cephadm 负责守护进程密钥的升级和轮换，应用客户端的兼容性检查与密钥轮换另行按维护流程执行。清点旧 librados 客户端和 RBD/CephFS 内核客户端，任何密钥材料只输出到权限受控的备份文件夹。[Squid 的关键升级步骤入口](https://docs.ceph.com/en/latest/releases/squid/#upgrading-from-quincy-or-reef) · [Tentacle 的关键升级步骤入口](https://docs.ceph.com/en/latest/releases/tentacle/#upgrading-from-reef-or-squid)
- **构建和预拉取。** 对每跳锁镜像 digest、验证镜像版本和完整源码身份，在全部宿主预先核对能拉取、能启动，并核算镜像空间。用现有 n114 VM 同盘或其受限空间的临时盘做单机 cephadm 升级、样本对象恢复与持久性演练，按容量复用工件。vstart 功能验收和 cephadm 升级验收分别记录。项目 CLS 调用在中间版本阶段保持停用，最终 Vampire 镜像通过兼容验收后恢复。如果其他客户端依赖某自定义 CLS，逐跳先提供兼容插件及受影响服务清单。[自定义镜像升级](https://docs.ceph.com/en/latest/cephadm/upgrade/#using-customized-container-images) · [Ceph 容器来源](https://docs.ceph.com/en/latest/install/containers/)

## 4. 现有 FSID 内的滚动升级剧本

下列命令是审阅后执行的模板，所有参数取同一维护清单。集群状态查询为只读，`upgrade check` 可能触发目标镜像检查或拉取。每跳由管理员确认后才提交 cephadm 任务，使用固定镜像摘要并监控至完成。

```bash
set -euo pipefail
ceph_site=(sudo -n ceph -c "$SITE_CONF" --keyring "$SITE_ADMIN_KEYRING")
test "$("${ceph_site[@]}" fsid)" = "$SITE_FSID"
"${ceph_site[@]}" status
"${ceph_site[@]}" versions
"${ceph_site[@]}" orch upgrade status
"${ceph_site[@]}" osd df tree
for osd in 0 2 3 4; do
  "${ceph_site[@]}" osd ok-to-stop "$osd"
done
"${ceph_site[@]}" orch upgrade check "$TARGET_IMAGE_DIGEST"
```

| 顺序 | 工作与阶段末验收 |
| --- | --- |
| U0 · 维护前 | 已移除故障 `osd.1`，`osd.2/3/4` 已整盘重建。完成备份和恢复演练，集群健康、四 OSD 可停、备用 MGR、MON quorum 符合门槛。维护清单记录原 autoscaler 模式、集群标志、调度器配置、镜像、FSID 和守护进程状态。按发行版说明在升级窗口内暂缓必要的 PG 变化，记录恢复值 |
| U1 · Quincy 到 Squid | 先过该版关键升级步骤。在 `upgrade check` 与主机检查通过后，以 `ceph orch upgrade start --image <digest>` 启动。观察 MGR、MON 和 OSD 的顺序与状态。每个 OSD 重启后核对 `up/in`、PG 和副本恢复，重点观察大 OMAP、心跳和磁盘告警 |
| U2 · 到 Umbrella | U1 全部版本收敛且旧客户端健康、四节点通过 Python、CPU 和镜像运行检查后，走已演练的 Squid → Umbrella 路径。需要加 Tentacle 桥接时，同样逐跳执行。复验 PG autoscaler 的实际行为、`min_mon_release`、`require_osd_release` 和池放置。Umbrella 可作为稳定停留点并复核现有服务 |
| U3 · 到 Vampire | 目标版本、维护补丁和镜像符合第 2 节。现有 VM 已完整演练上一版至该候选，原生 RGW 上游 ANN、CLS 重放与重启持久性全部通过。现网升级目标镜像在实际 OSD 类目录中具备匹配插件，RGW 在核心守护进程全部收敛后启用 |
| U4 · 升级结项 | `ceph versions` 与 cephadm 容器摘要匹配，4 OSD `up/in`、PG 全部 `active+clean`。核对最低版本标记按 cephadm 的支持流程推进，清还维护期临时的调度和集群标志，执行项目与原生 RGW 双路径验证，再按时序开放业务 |

cephadm 下优先由编排器控制守护进程重启，使用 `ceph orch upgrade status`、`ceph versions` 和 cephadm 事件监督。发现不可停、PG 不可用、长时间降级、MON quorum 不稳、宿主掉线、认证失败、磁盘故障、镜像版本异常或备份校验失败，先暂停升级并冻结相关写入。保存状态并按目标版本排障，恢复后重新核对门槛再继续。cephadm 在完成一批 OSD 升级时可能自动推进最低 OSD 版本，最低版本标志不用于规避升级检查。[Quincy 升级命令 API](https://docs.ceph.com/en/quincy/api/mon_command_api/#cephadm) · [升级及分阶段操作](https://docs.ceph.com/en/latest/cephadm/upgrade/)

## 5. Vampire 上部署项目与原生向量

两套系统共享同一批 SSD OSD。项目以 librados 访问自己的 meta/owner 池，OSD 上的 `hnsw_global` 负责对象内操作。RGW 处理 S3 Vectors 并调用内嵌 LanceDB，使用自己的 zone 池持久化。逻辑 owner、chunk 和 OID 由项目决定，随后 RADOS 按对象和池映射到 PG，CRUSH/OSDMap 决定当前主 OSD 与副本。实验池使用可验证的 `ssd` 设备类别放置规则与 `host` 故障域，开跑前核对各池 acting set 的介质和副本数。复制策略改变和滚动重启后重新采样实际落点。[Ceph 对象与 PG 映射](https://docs.ceph.com/en/latest/architecture/dynamic-cluster-management/) · [CRUSH 设备类别](https://docs.ceph.com/en/quincy/rados/operations/crush-map/#device-classes) · [原生 S3 Vectors 存储](https://docs.ceph.com/en/latest/radosgw/s3vectors/)

### 5.1 项目发布、原数据检查与 CLS

1. **审查并纳入适配提交。** 已在本仓库的本地 `vampire-compat` 分支整理代码，提交 `fceec5dfe2936d6c3d909fd7365cbfb17c045c8d`。隔离工作树在 n114 的 `/home/hhf/ceph-vampire-lab/nsvu-port`。现网发布前将该提交纳入实际部署版本。Vampire 使用目标 Ceph 同一提交的头文件、生成头和 librados 构建客户端与 `.so`，走 C++23 和类型化 CLS。只读接口用 `IoCtx::exec`，写接口用 `ObjectWriteOperation::exec` 与 `OPERATION_RETURNVEC`。保留方法名、对象命名与协议编码，Quincy 保留旧构建方式，两种都已在独立产物目录中通过 `all check`。[Ceph 对象类 SDK](https://docs.ceph.com/en/latest/rados/api/objclass-sdk/) · [Ceph 上游写回复测试](https://github.com/ceph/ceph/blob/cd11c234a14263d1aa406bbce69b7ad5df171be1/src/test/cls_hello/test_cls_hello.cc)
2. **固定容器发布物和上线权限。** 使用目标版本可验证的官方镜像加匹配 CLS，或从同一源码和子模块打包整个镜像。确认 RGW 包含 `WITH_RADOSGW=ON`、`WITH_RADOSGW_LANCEDB=ON`、`WITH_RADOSGW_RADOS=ON` 对应功能，检查运行镜像内的 LanceDB 共享库、CephFS Python 绑定、RADOS 类依赖及实际版本。将 `libcls_hnsw_global.so` 放进 OSD 镜像的 `osd_class_dir`，在 `osd_class_load_list` 保留原类并添加 `hnsw_global`，保持 `osd_class_default_list` 为发行版默认。实测 vstart 将默认执行列表设为 `*` 时，`allow rwx pool=<池名>` 可以执行项目 CLS，收窄到发行版默认列表后该 cap 返回 `-EPERM`。本轮验证的生产口径是专用客户端 `mon 'allow r'`，对**每个指定项目池**单列 OSD cap `allow * pool=<池名>`，其他池访问被拒绝。确需再缩减方法范围时用目标版本单独复验。发布后在所有可能承接项目 PG 的 OSD 核对镜像、插件摘要、有效配置和实调用。写业务客户端、导入器和检查器显式指定集群配置、身份、私有 keyring、预期 FSID 和池清单。[类型化客户端接口](https://github.com/ceph/ceph/blob/cd11c234a14263d1aa406bbce69b7ad5df171be1/src/include/rados/librados.hpp) · [OSD 类加载机制](https://github.com/ceph/ceph/blob/cd11c234a14263d1aa406bbce69b7ad5df171be1/src/osd/ClassHandler.cc) · [CephX 权限](https://docs.ceph.com/en/latest/rados/operations/user-management/)
3. **应用并验证写回复配置。** VM 中 `reserve_insert_id` 带封套为 112 字节，目标版本的默认 64 字节回复限制触发了 `-EOVERFLOW`。协议测试已固定检验这条回复和 52 字节的状态回复。先在最终镜像重测写回复大小，确认现有项目协议可用 128 字节上限，再把该值作用到可能承接项目 PG 的 OSD，并逐个读回。重放探针验证 reserve/finalize 及 CAS 等写回复，记录未重复推进元数据。算距和多查询 CLS 是只读操作，写回复上限与它们的返回报文大小分开检查。[写回复大小限制](https://github.com/ceph/ceph/blob/cd11c234a14263d1aa406bbce69b7ad5df171be1/src/osd/PrimaryLogPG.cc#L4784)
4. **验证原池读回。** 原地升级保留对象与数据盘。先在原项目池以只读身份检查向量正文、OMAP、active label、冻结布局指纹和小批终态真实查询。将旧池的备用复制和变更后的物理映射写入清单。写验收使用独立沙盒池或从同一冻结图新导入的实验池，成功后才按单写者原则恢复原项目写入。若选定旧图编码或布局不合格，保持原数据并在**同一 FSID**下新建项目池，从冻结工件重新导入并验收。旧的全实验复位脚本会重建既有名称池，采用新版显式带前缀入口。

### 5.2 启用原生 RGW/LanceDB

- 在升级收敛后发布一个独立的 RGW 服务，首选资源测量后可承载的现有主机，配置单 zone、TLS、专用 S3 用户和新向量桶。保留 RGW 的其他所需 API 并追加 `s3vectors`。读有效 `rgw_s3vector_backend=rgw`、`rgw_s3vector_data_s3_bucket=false` 和索引类型（VM 为 `ivf_flat`），再建向量桶。后端存储选项在建桶时确定。该部署用现有 Ceph 上的 RGW 池和同类复制策略，与项目池的权限和名称分离。[RGW 服务规格](https://docs.ceph.com/en/latest/cephadm/services/rgw/) · [S3 Vectors 后端和建桶语义](https://docs.ceph.com/en/latest/radosgw/s3vectors/)
- 用已知向量走写入、覆盖、点读、Top-K、删除和重启恢复，再跑固定目标版本的 `test_background_index_rebuild` 与 `test_query_consistency_before_and_after_index_build`。使用该提交的 SDK 扩展调用 `GetIndexStats`，要求索引分段由 0 增至至少 1，索引行数上升，索引对象实际出现于 RGW 数据池，建索引前后查询满足正确性。后续如果引入第二 RGW 作为可用性对照，在同 zone 上做 A 写 B 读和重部署读回。该版本 S3 Vectors 的跨 zone 同步范围按该版文档和测试认定，首轮选单 zone。[上游 RGW 测试](https://github.com/ceph/ceph/blob/cd11c234a14263d1aa406bbce69b7ad5df171be1/src/test/rgw/s3vectors/s3vector_test.py) · [SDK 扩展](https://github.com/ceph/ceph/blob/cd11c234a14263d1aa406bbce69b7ad5df171be1/examples/rgw/boto3/s3vectors-service-2.sdk-extras.json)

### 5.3 优化路径与旧 runner 的迁移边界

| 组件 | 迁移所需操作与验收 |
| --- | --- |
| 取模与 METIS | 复用冻结图、旧版布局和协议，以布局工件 SHA、owner 数、chunk 容量和已存布局指纹对齐导入、更新、查询与 checker。必要时用与原试验一致的 hnswlib 工件、METIS 版本、索引宽度和参数从原冻结图生成布局，变更布局或对象划分须在新池重导。METIS 产生的是应用层对象布局，Ceph 的 CRUSH 再决定对象当前落点。[项目放置模型](reports/metis-gist1m-layout-evaluation-2026-11-30.md) · [Ceph PG 与池放置](https://docs.ceph.com/en/latest/rados/operations/placement-groups/) |
| 一级聚合 | 在同一逻辑目标对象上执行 `distance_to_local_batch`。在同图、同输入的关闭组和开启组记录调用次数、候选数与最大候选批大小。开启后须有大于 1 的真实候选批。保留 Ceph 单对象执行边界。 |
| 二级聚合 | 保留同目标对象分组、多个执行线程和跨更新微批。用 4 worker、250 μs 等待、5 个执行线程、最多 32 个子请求验证真实 `distance_multi_query_batch`；记录子请求数、实际 RPC 数与最大批大小，要求至少存在一个子请求数大于 1 的批。正式多 OSD 试验还要观察按主 OSD 分布和队列变化。查询脚本沿用项目支持的一级聚合，双级路径由并发更新验证。 |
| 大规模 RADOS 请求 | 预检每个对象的预计正文、每批写入量、OMAP 请求大小及微批报文。现场 Quincy 与本次 VM 的对象上限均为 128 MiB、单写上限为 90 MiB。GIST 按原方案每对象 16,000 条 960 维 float32，正文本身约 58.6 MiB。需在发布清单显式记录每个数据集的维度、向量格式、chunk 容量和导入批大小，逐池/逐 OSD 验证配置，依靠试导入确认 OMAP 和尾部更新开销。采用与布局工件一致的容量参数。[固定提交的 OSD 对象上限](https://github.com/ceph/ceph/blob/cd11c234a14263d1aa406bbce69b7ad5df171be1/src/common/options/global.yaml.in) · [写入上限](https://github.com/ceph/ceph/blob/cd11c234a14263d1aa406bbce69b7ad5df171be1/src/common/options/osd.yaml.in) |
| 实验启动与观测 | 驱动器必须传入目标 Ceph 版本、配置、身份、FSID、白名单池和预期放置。原地升级保留同一个 FSID，单凭 FSID 无法识别旧参数。旧初始化/复位脚本含固定池名、单 PG、单副本及手动映射假设，旧 snapshot/digest 脚本依赖默认配置和 `client.admin`，慢告警 guard 绑定历史 OSD 和 journal 单元。正式 runner 需要按目标版本和实验清单重绑定这些入口，无法适配的快照流程先用每组新建池并重导的方式。避免把历史运行脚本、旧 upmap 和旧健康例外直接带到正式新一轮实验。[初始化脚本](../scripts/initialize-experiment-pools.sh) · [快照脚本](../scripts/index-pool-snapshot.py) · [旧告警 guard](../scripts/baseline_cluster_guard.py) |

Vampire 兼容工作树的构建方式如下。`CEPH_BUILD` 指目标 Ceph 的构建树，交付时还需核对容器内实际 librados 和 CLS 装载路径。Quincy 用原有 Gnu++17 选项及独立输出目录。

```bash
CEPH_SRC="$CEPH_SOURCE_DIR/src" CEPH_BUILD="$CEPH_BUILD_DIR" \
CEPH_LIBDIR="$CEPH_BUILD_DIR/lib" HNSWLIB_INCLUDE="$HNSWLIB_HEADERS" \
NSVU_TYPED_CLS=1 BUILD_DIR=build/vampire bash scripts/build.sh all check
```

## 6. 移植和可比性验收

| 顺序 | 验收动作与证据 |
| --- | --- |
| 小图复现 | 先复用 768 条 960 维的 GIST 工件和精确 L2 真值。取模与 METIS 均从同一冻结图导入独立池，各跑 Compute 和 OSD 的全关、仅一级、两级全开，共 8 组。Compute 原生调用大于零且 CLS 为零，OSD 侧有真实 CLS，更新零失败、全量 checker 零错误零告警。四 worker 下核对实际合批、布局拒绝和错 FSID 拒绝，记录 PG 与主 OSD、重放和旧数据读回 |
| 四主机验收 | 以最终 Vampire 镜像、现网四块 SSD、各池明确的 PG 和复制设置，逐个物理 OSD 验证插件、权限及写回复上限。确认 4 个逻辑 owner 的实际主 OSD 分布符合选定实验口径。滚动重启或允许的 PG 主副切换后复验 CLS 和写回复。对每个保留的冻结图查旧数据格式、Key/OMAP 及布局并运行同一套六组优化。留存 RGW ANN 上游回归结果 |
| 对照扩大 | 1 万到 10 万点先做容量、恢复和索引峰值校验，再跑 GIST1M。RGW 从完全覆盖的基础 ANN 开始，项目沿用高召回门槛。固定存储资源、数据语义、请求并发和客户端位置，每轮重置逻辑输入并轮换顺序。为了可比性，正式实验中项目池和 RGW 数据池保持相同介质与副本策略，完整记录 PG、upmap 和版本 |
| 指标拆分 | 点读返回完整向量，Top-10 查询统一结果字段，单条和批量更新分开。更新分别测请求确认、精确新内容首次可查、进入 ANN 索引，另测重建实际触发期间的查询尾延迟。VM 中 RGW 每轮的 72 条覆盖已可查询但仍待索引，因而这一轮写入确认耗时独立报告。同步记录 Recall@10、P50/P95/P99、失败/重试、RPC 与阶段耗时 |
| 切回项目正常运行 | 核对原池版本、活跃 label、停止写入点与维护后的完整性。目标项目版本仅用指定 FSID、池和身份接管。记录恢复写入时点、RGW endpoint 接入范围、可供复跑的验收证据 |

原始迁移证据在 n114 的 `/home/hhf/ceph-vampire-lab/验收记录.md`、`向量读写时延.md` 与 `evidence/`。正式配对沿用项目 Recall@10 至少 90%、Compute/OSD 绝对差不超过 0.5 个百分点的高召回口径。四 OSD 复制实验与原 Quincy 单副本案例属于不同物理口径，归档时附实际映射明细。[项目质量门槛](../AGENTS.md#对照口径与实验结果) · [实验手册](experiment-runbook.md)

**2026-12-22 兼容性复验。** 固定 Ceph 提交 `cd11c234a14263d1aa406bbce69b7ad5df171be1`，使用 768 条 GIST 向量、4 个逻辑 owner 和 4 个更新 worker。8 组各完成 72 次覆盖和 72 次终态查询，更新均无失败和重试，checker 均无错误及告警，Recall@10 均为 100%。METIS 一级组观测到单批 21 个候选，双级组的 28,287 个子请求合入 21,663 次多查询 CLS，单批最多 4 个子请求。缺失 METIS 布局、访问其他池及错误 FSID 的负向检查均按预期拒绝。VM 的 OSD 改用发行版默认类执行列表并重启后，受限项目账户的重放、METIS 双级聚合完整更新与检索、RGW 两项上游 ANN 用例再次通过。受限客户端的额外一组完成了 72 次覆盖，Recall@10 为 100%。以上证据来自单物理 OSD，正式放行仍需最终镜像、四物理 OSD 和正式规模对照通过。

证据见 n114 上 `/home/hhf/ceph-vampire-lab/evidence/optimization-matrix-20261222T080725/`，含适配补丁、冻结图及插件哈希、布局清单、逐组结构检查、RPC、Recall@10、CephX 与 RGW 回归日志和实际 PG 映射。对应的实验脚本在 `/home/hhf/ceph-vampire-lab/guest-vampire-optimization-matrix.sh`，其 VM FSID 是固定的，迁移到现网时使用实际维护清单重新绑定执行入口。

## 7. 故障停止、前向修复与恢复责任

| 时点 | 处置 |
| --- | --- |
| 开始版本升级前 | 阻塞项可在现有版本继续整改。停止维护轮变更，恢复经验证的客户端运行状态；池或放置改动按逐项审核和备份执行，保留新增副本只要匹配可用性要求 |
| 已开始某跳升级 | 使用 cephadm 暂停和收集证据，辨别已更新守护进程和最低标志，排查镜像、Quorum、宿主、认证和 I/O 后优先前向完成当前版本。停止编排任务只结束调度，已升级的数据和二进制需要按实际版本处置。严禁按旧容器镜像回写同一份已升级 OSD 数据 |
| 最终版本上的应用问题 | 暂停对应项目写端或隔离 RGW 测试入口。保留兼容同一 Ceph 版本、同一磁盘格式的上一个已验收镜像和应用产物，可在独立验证后滚动回到该应用或插件版本。原池检查和更新流水确认后恢复写入 |
| 必须恢复到旧 Ceph 数据格式 | 以已验证的独立备份重建可用环境。只有四台旧机器时，这可能意味着维护中断、在原设备重建以及回放业务记录，需要单独审阅并授权。按最后一个一致性备份和已存更新流水明确恢复完整度 |

维护按三个窗口展开。第一窗口完成备份、故障 OSD 移除、三块 SSD 逐台整盘重建和四 OSD 可停复核。第二窗口执行至经确认的稳定桥接版本。第三窗口选择 Vampire 稳定版或单独批准开发版，完成项目与 RGW 部署验收。每一跳留存前后健康、镜像摘要、最低版本、客户端可用性、PG 和变更记录。数据和凭据管理按 [AGENTS.md](../AGENTS.md#实验机操作与仓库协作) 执行。[Ceph 对停止升级的语义](https://docs.ceph.com/en/latest/releases/squid/#upgrading-from-quincy-or-reef) · [cephadm 重新部署操作](https://docs.ceph.com/en/latest/cephadm/operations/#redeploying-or-reconfiguring-a-daemon)
