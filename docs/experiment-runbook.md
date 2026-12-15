# 实验复现与数据准备手册

本文的命令从仓库根目录执行。实验原始工件及本机数据路径见[实验数据索引](experiment-evidence.md)。
同期只运行一个写入 Ceph 的实验 runner。池初始化、清理及 CLS 部署遵循仓库的实验授权。

## 当前正式基线与下一轮实验

截至 2026-11-30，四数据集高召回基线已完成 **12 个配对、24 个合格 case**。同轮
Compute 与 OSD/CLS 使用同一冻结图，各自独立导入后执行同一批覆盖更新。第 1、3 轮
先跑 Compute，第 2 轮先跑 OSD/CLS。环境为 Ceph Quincy `17.2.8`，4 个 owner
映射到 `osd.0/2/3/4`，每池单 PG、单副本。每轮用一个 Coordinator 和 4 个更新
worker，固定 `frontier_window=1`，关闭自适应 frontier、跨更新微批和按目标限流。
复核口径见[四数据集高召回基线实验报告](reports/high-recall-baseline-four-dataset-report-2026-11-30.md)。

| 数据集 | `M` / `efConstruction` / `efUpdate` / `efQuery` | 每 case 更新 / 终态查询 | 已完成工件目录 |
| --- | --- | --- | --- |
| Deep100M | 16 / 200 / 256 / 256 | 2,000 / 1,000 | `results/high-recall-formal-auto-resume-20261126T113624.245041Z/` |
| GIST1M | 16 / 200 / 256 / 256 | 400 / 400 | 同上 |
| SIFT100M | 16 / 200 / 256 / 256 | 2,000 / 1,000 | 同上 |
| Text2Image10M | 32 / 400 / 2,048 / 2,048 | 2,000 / 1,000 | `results/text2image10m-retune-20261127T044706Z/formal-paired-run/` |

复核时读取各目录的 `formal-summary.json` 或 `retune-summary.json`、`manifest.json`
和 `graphs.json`，并在 `pilot/cases/<dataset>/rep-<n>/<route>/` 核对 `case.json`、
`update.json`、`updates.jsonl`、`final-score.json` 和 `checker.json`。终态验收核对
固定成功更新数、全量 checker、查询与动态真值哈希，要求两路 Recall@10 均至少
90%，同轮绝对差不超过 0.5 个百分点。统一参数批次里 Text2Image10M 的旧配置 case
用于诊断，正式 Text2Image10M 对照取重测目录。

此批 OSD/CLS 的冻结版本采用同步、同一步按对象分组。异步派发和跨更新微批关闭。
当前优化矩阵的同步 OSD/CLS 控制另用取模、两级关闭的配置。

### 当前取模与 METIS 六组对照

四个数据集各跑取模与 METIS 两种布局，每种布局各跑两级关闭、仅开一级、两级全开三组。
使用上表高召回参数，统一固定 `frontier_window=1`，关闭自适应 frontier 和 per-target
inflight 上限。一级聚合通过 `--distance-object-batch` 启用，将同一步同一对象的候选
合成一次 CLS 距离调用。`--distance-microbatch` 启用双级路径，异步调度就绪对象请求，
并合并发往同一物理对象的就绪子请求。计时更新使用 4 个 worker，二级组的等待窗口为
250 μs、执行线程数为 5、每次调用最多 32 个子请求。共同分母为取模、两级关闭。
终态验证查询串行执行，固定启用一级聚合。

截至 **2026-12-14 20:43 UTC**，四个数据集全部 **24/24 组均已完成验收**（GIST1M 6/6、Text2Image10M 6/6、SIFT100M 6/6、Deep100M 6/6）。Text2Image10M、SIFT100M 和 Deep100M 均采用 `reimport` 复位协议，并由 `scripts/six_arm_supervisor.py`、`scripts/six_arm_checkpoint.py` 与 `scripts/six_arm_recovery_health.py` 完成断点校验、PG 巡检等待与回收窗口慢告警的合规过期恢复。Deep100M 另保留独立高召回五组机制诊断用于拆分异步、合批及等待窗口。
[四数据集六组正式报告](reports/four-dataset-six-arm-evaluation-2026-12-15.md) · [Deep100M 五组诊断](reports/phase5a-four-dataset-formal-ab-report-2026-10-27.md#deep100m-高召回五组诊断)

复核已结项的四数据集最终结果与监督审计可使用以下只读命令。`status.json` 的 `completed` 只计入更新、终态 Recall 和 checker 都通过的组，每组另留 `update.json`、`updates.jsonl`、`final-score.json` 和 `checker.json`。

```bash
cat results/text2image10m-six-arm-resume-20261210T115147Z/summary.json
cat results/sift100m-six-arm-supervised-20261212T061136648444Z/summary.json
cat results/deep100m-six-arm-supervised-20261214T202936492608Z/summary.json
```

后续如需开展重复实验或从中断断点续跑，只在 PG 均为 `active+clean` 且所有 OSD 无硬件错误时执行；容量判断按四个 OSD 中最少的 nearfull 余量（Deep100M 单次导入门槛 18.5 GiB）。快照复用的要求见[快照恢复](#用-rados-快照恢复实验索引)。

### METIS 对象布局

离线工具读取 hnswlib 的 64 位小端冻结缓存。以下示例用 GIST1M 的 400 个更新向量
在初始图上做只读回放。准备支持 NumPy 的 Python 和 `gpmetis`，并按正式 `graphs.json`
核对各轮冻结图的 SHA-256。`--output` 接受新的目录，保存原始 METIS 输出、映射及其哈希。

```bash
make build/metis-hnsw-input
base_run=results/high-recall-preparation-20261117T162632Z
cache="$base_run/graphs/gist1m/m16-efc200/base.hnsw"
update="$base_run/splits/gist1m/update.fbin"
layout_run=$(mktemp -d results/metis-gist1m.XXXXXX)
build/metis-hnsw-input --index-cache "$cache" --edges "$layout_run/edges.tsv" \
  --queries "$update" --query-count 400 --ef 256 --metric l2 \
  --traces "$layout_run/frozen-search.tsv"
python3 scripts/partition-metis-layout.py --vertices 1000000 --owners 4 \
  --points-per-object 16000 --edges "$layout_run/edges.tsv" \
  --output "$layout_run/partition"
python3 scripts/evaluate-metis-layout.py --vertices 1000000 --owners 4 \
  --points-per-object 16000 --edges "$layout_run/edges.tsv" \
  --traces "$layout_run/frozen-search.tsv" --layout "$layout_run/partition/layout.tsv" \
  --output "$layout_run/evaluation.json"
```

线上 A/B 使用各自新建的实验池与相同冻结图。METIS 组给导入器、Coordinator 的 `update`
和 `query`、checker 都传 `--placement-layout "$layout_run/partition/layout.tsv"`，
参数 `--owners 4 --points-per-object 16000` 一致，对照组使用默认取模。导入命令使用
`--index-cache-mode load`。核对导入、查询、更新和 checker 记录的 `placement_layout_identity`，
验收使用终态有效标签 GT。六组矩阵中的两级关闭组更新指标 `distance_object_batch`
和 `distance_microbatch` 均为 `false`，距离调用按候选产生。终态查询统一启用一级
聚合以减少验收耗时，查询只用于评估 Recall。线上实验池初始化遵守仓库的实验授权。
[GIST1M 回放与线上六组对照](reports/metis-gist1m-layout-evaluation-2026-11-30.md)

## 1. 实验与入口对应关系

本节后保留历史 PPT runner 和阶段 0、1、5A、6 的复现命令。当前基线参数、对照口径
和运行入口以上文为准。采用四 OSD 布局前，按该次 manifest 核对 OSD、PG 和对象映射。

| 实验 | 目的 | 模式 | 入口 |
| --- | --- | --- | --- |
| 历史 PPT 背景实验 | 测量计算节点拉回候选向量的数据移动开销 | `compute` | `scripts/run-ppt-baselines.sh` |
| 历史 PPT OSD/CLS baseline | 测量距离算子下沉后的更新性能和阶段开销 | `osd` | `scripts/run-ppt-baselines.sh` |
| 历史 PPT 同轮 compute/OSD 对照 | 在同一提交和集群配置下获取两条路径结果 | `compute osd` | `scripts/run-ppt-baselines.sh` |
| 阶段 0 正确性验收 | 三轮 OSD 更新，并在每轮后检查图一致性 | `osd` | `scripts/run-phase0-validation.sh` |
| 阶段耗时汇总 | 汇总已有 `update.json`，不访问集群 | 两者均可 | `scripts/summarize-stage-costs.py` |

前四项会操作 Ceph。阶段耗时汇总是纯离线操作。

## 2. 构建与集群前置条件

准备与 OSD daemon 版本匹配的 Ceph 源码和 hnswlib 头文件：

```bash
export CEPH_SRC=/path/to/ceph/src
export HNSWLIB_INCLUDE=/path/to/hnswlib/include

scripts/build.sh
make CEPH_SRC="$CEPH_SRC" HNSWLIB_INCLUDE="$HNSWLIB_INCLUDE" check
```

构建产物为 importer、Coordinator、离线检查器和
`build/libcls_hnsw_global.so`。协议或 CLS 代码变化后，必须按集群运维流程把同一
CLS 二进制部署到所有 OSD，并逐节点验证 SHA-256；新 Coordinator 不能与旧 CLS
混用。部署和 OSD 重启会改变集群状态，必须另行获得明确授权。

设置运行环境：

```bash
export CEPH_KEYRING=/secure/path/ceph.client.experiment.keyring
export DATASET_ROOT=/data/vector-benchmarks
export EXPECTED_CEPH_FSID="$(ceph --keyring "$CEPH_KEYRING" fsid)"
```

实验前保存并检查：

```bash
git rev-parse HEAD
sha256sum build/nsvu-update-coordinator build/nsvu-base-importer \
  build/libcls_hnsw_global.so
ceph --keyring "$CEPH_KEYRING" versions
ceph --keyring "$CEPH_KEYRING" osd stat
ceph --keyring "$CEPH_KEYRING" pg stat
```

要求实验声明的活动 OSD 为 `up/in`，声明排除的 OSD 与清单一致，所有 PG 为
`active+clean`。历史五 OSD 复现则要求对应的五个活动 OSD 均为 `up/in`。
不得通过屏蔽健康告警来满足实验条件。

## 3. 数据集参数与目录

runner 的数据参数固定在脚本中。目录和文件名必须如下：

| 数据集 | base / update 文件 | 数量 / 维度 / 类型 | 距离 | 导入线程 | points/object |
| --- | --- | --- | --- | --- | ---: |
| GIST1M | `gist1m/base.1M.fbin` / `query.public.1K.fbin` | 1M / 960 / f32 | L2 | 32 | 16,000 |
| Text2Image10M | `text2image10m/base.10M.fbin` / `query.public.100K.fbin` | 10M / 200 / f32 | IP | 48 | 60,000 |
| Deep100M | `deep100m/base.100M.fbin` / `query.public.10K.fbin` | 100M / 96 / f32 | L2 | 64 | 160,000 |
| SIFT100M | `sift100m/base.u8bin` / `queries.u8bin` | 100M / 128 / u8 | L2 | 64 | 250,000 |

当前更新上限分别为 1,000、10,000、10,000 和 10,000。固定时间窗通常会在达到
上限前停止。`.fbin` 和 `.u8bin` 都以两个 little-endian `uint32` 开头，依次为
向量数和维度，随后是连续向量元素。

阶段 1 还要求以下 ground-truth 文件。它们以两个 little-endian `uint32` 开头，
依次为 query 数和每条 query 的邻居数，随后是连续 `uint32` base ID：

| 数据集 | ground truth | header |
| --- | --- | ---: |
| GIST1M | `gist1m/gt.public.1K.top1000.ibin` | 1,000 × 1,000 |
| Text2Image10M | `text2image10m/text2image-10M.gt.bin` | 100,000 × 100 |
| Deep100M | `deep100m/deep-100M.gt.bin` | 10,000 × 100 |
| SIFT100M | `sift100m/gt_100.bin` | 10,000 × 100 |

### 3.1 Deep100M 与 Text2Image10M

Deep1B 和 Text-to-Image1B 的文件地址来自
[Big ANN Benchmarks 数据集注册表](https://github.com/harsha-simhadri/big-ann-benchmarks/blob/main/benchmark/datasets.py)。
本项目只取 base 文件前 100M/10M 个向量：

```bash
mkdir -p "$DATASET_ROOT/deep100m" "$DATASET_ROOT/text2image10m"

curl -L --fail --range 0-38400000007 \
  https://storage.yandexcloud.net/yandex-research/ann-datasets/DEEP/base.1B.fbin \
  -o "$DATASET_ROOT/deep100m/base.100M.fbin"
curl -L --fail \
  https://storage.yandexcloud.net/yandex-research/ann-datasets/DEEP/query.public.10K.fbin \
  -o "$DATASET_ROOT/deep100m/query.public.10K.fbin"

curl -L --fail --range 0-8000000007 \
  https://storage.yandexcloud.net/yandex-research/ann-datasets/T2I/base.1B.fbin \
  -o "$DATASET_ROOT/text2image10m/base.10M.fbin"
curl -L --fail \
  https://storage.yandexcloud.net/yandex-research/ann-datasets/T2I/query.public.100K.fbin \
  -o "$DATASET_ROOT/text2image10m/query.public.100K.fbin"
```

服务器必须支持 HTTP Range；下载后一定检查文件大小。截取文件保留原始 1B header，
runner 通过 `--num-vectors` 限制实际读取数量，这是预期行为。

### 3.2 SIFT100M

SIFT 使用 Big ANN Benchmarks 的 `BigANNDataset` 公共文件，截取 base 的前 100M：

```bash
mkdir -p "$DATASET_ROOT/sift100m"

curl -L --fail --range 0-12800000007 \
  https://dl.fbaipublicfiles.com/billion-scale-ann-benchmarks/bigann/base.1B.u8bin \
  -o "$DATASET_ROOT/sift100m/base.u8bin"
curl -L --fail \
  https://dl.fbaipublicfiles.com/billion-scale-ann-benchmarks/bigann/query.public.10K.u8bin \
  -o "$DATASET_ROOT/sift100m/queries.u8bin"
```

也可以使用已准备为 100M header 的可信镜像，但必须记录来源、文件大小和
SHA-256，不能混用不同版本。

### 3.3 GIST1M

GIST1M 的原始 `fvecs` 来源由
[ANN Benchmarks 的 GIST 配置](https://github.com/erikbern/ann-benchmarks/blob/main/ann_benchmarks/datasets.py)
指向 TexMex corpus：

```bash
mkdir -p "$DATASET_ROOT/gist1m"
curl -L --fail \
  ftp://ftp.irisa.fr/local/texmex/corpus/gist.tar.gz \
  -o "$DATASET_ROOT/gist1m/gist.tar.gz"
tar -xzf "$DATASET_ROOT/gist1m/gist.tar.gz" -C "$DATASET_ROOT/gist1m"
```

将 `gist_base.fvecs` 和 `gist_query.fvecs` 转为 runner 使用的 `.fbin`：

```bash
python3 - "$DATASET_ROOT/gist1m" <<'PY'
import struct
import sys
from pathlib import Path

root = Path(sys.argv[1])

def convert(source, target):
    size = source.stat().st_size
    with source.open("rb") as src:
        dim = struct.unpack("<I", src.read(4))[0]
    record_bytes = 4 * (dim + 1)
    assert size % record_bytes == 0
    count = size // record_bytes
    with source.open("rb") as src, target.open("wb") as dst:
        dst.write(struct.pack("<II", count, dim))
        while True:
            block = src.read(record_bytes * 4096)
            if not block:
                break
            assert len(block) % record_bytes == 0
            rows = len(block) // record_bytes
            vectors = bytearray(rows * dim * 4)
            for row in range(rows):
                source_offset = row * record_bytes
                assert struct.unpack_from("<I", block, source_offset)[0] == dim
                target_offset = row * dim * 4
                vectors[target_offset:target_offset + dim * 4] = \
                    block[source_offset + 4:source_offset + record_bytes]
            dst.write(vectors)

convert(root / "gist/gist_base.fvecs", root / "base.1M.fbin")
convert(root / "gist/gist_query.fvecs", root / "query.public.1K.fbin")
PY
```

### 3.4 数据完整性检查

当前四组文件的期望大小为：

| 文件 | 字节数 |
| --- | ---: |
| `gist1m/base.1M.fbin` | 3,840,000,008 |
| `gist1m/query.public.1K.fbin` | 3,840,008 |
| `text2image10m/base.10M.fbin` | 8,000,000,008 |
| `text2image10m/query.public.100K.fbin` | 80,000,008 |
| `deep100m/base.100M.fbin` | 38,400,000,008 |
| `deep100m/query.public.10K.fbin` | 3,840,008 |
| `sift100m/base.u8bin` | 12,800,000,008 |
| `sift100m/queries.u8bin` | 1,280,008 |

执行一次大小和 SHA-256 检查，并把输出保存到实验 manifest；不要把大型数据文件
或校验日志提交仓库：

```bash
find "$DATASET_ROOT" -type f \( -name '*.fbin' -o -name '*.u8bin' \) \
  -exec stat -c '%n %s bytes' {} +
sha256sum \
  "$DATASET_ROOT"/gist1m/{base.1M,query.public.1K}.fbin \
  "$DATASET_ROOT"/text2image10m/{base.10M,query.public.100K}.fbin \
  "$DATASET_ROOT"/deep100m/{base.100M,query.public.10K}.fbin \
  "$DATASET_ROOT"/sift100m/{base,queries}.u8bin
```

读取每个文件的 header：

```bash
python3 - "$DATASET_ROOT" <<'PY'
import struct
import sys
from pathlib import Path

root = Path(sys.argv[1])
names = (
    "gist1m/base.1M.fbin", "gist1m/query.public.1K.fbin",
    "text2image10m/base.10M.fbin", "text2image10m/query.public.100K.fbin",
    "deep100m/base.100M.fbin", "deep100m/query.public.10K.fbin",
    "sift100m/base.u8bin", "sift100m/queries.u8bin",
)
for name in names:
    path = root / name
    with path.open("rb") as stream:
        count, dim = struct.unpack("<II", stream.read(8))
    print(f"{name}: header_count={count} dim={dim} bytes={path.stat().st_size}")
PY
```

PPT baseline runner 不使用 ground truth；阶段 1 runner 要求相同规模、相同 query
的 ground-truth 文件，并按更新提交前搜索结果计算静态 Recall@K。

## 4. 运行 PPT 背景 compute 实验

该实验的整个更新协议只使用原生 librados 对象读写和 OMAP API：label、向量、
邻接、patch、stale 标记与 global meta 都由 Coordinator 读写；候选向量拉回后在
计算节点算距，全程不调用 CLS。务必创建从未使用过的 `RUN_ROOT`：

```bash
run_root="$PWD/results/ppt-background-$(date -u +%Y%m%dT%H%M%SZ)"
test ! -e "$run_root"
mkdir -p "$run_root"

nohup env \
  CEPH_KEYRING="$CEPH_KEYRING" \
  DATASET_ROOT="$DATASET_ROOT" \
  MODES=compute \
  DATASETS="gist1m text2image10m deep100m sift100m" \
  WINDOW_SECONDS=300 \
  UPDATE_PARALLELISM=4 \
  RUN_ROOT="$run_root" \
  scripts/run-ppt-baselines.sh \
  >"$run_root/runner.log" 2>&1 &

runner_pid=$!
printf '%s\n' "$runner_pid" >"$run_root/runner.pid"
printf 'PID=%s RUN_ROOT=%s\n' "$runner_pid" "$run_root"
```

runner 会在每个数据集结束后强制验证 `storage_access_mode=raw_rados`、
`total_cls_exec_calls=0` 和 `total_raw_rados_calls>0`。任一条件不满足都会终止实验。
compute baseline 只支持单个 Coordinator 进程；可以使用进程内
`UPDATE_PARALLELISM`，但不得让多个 runner/Coordinator 同时写同一组实验池。

## 5. 运行 OSD/CLS baseline

参数与背景实验保持一致，只改变 `MODES`：

```bash
run_root="$PWD/results/ppt-osd-$(date -u +%Y%m%dT%H%M%SZ)"
test ! -e "$run_root"
mkdir -p "$run_root"

nohup env \
  CEPH_KEYRING="$CEPH_KEYRING" \
  DATASET_ROOT="$DATASET_ROOT" \
  MODES=osd \
  DATASETS="gist1m text2image10m deep100m sift100m" \
  WINDOW_SECONDS=300 \
  UPDATE_PARALLELISM=4 \
  RUN_ROOT="$run_root" \
  scripts/run-ppt-baselines.sh \
  >"$run_root/runner.log" 2>&1 &

printf '%s\n' "$!" >"$run_root/runner.pid"
```

## 6. 运行阶段 1 严格 compute/OSD 对照

正式对照使用 `run-phase1-ab.sh`。它会对每个数据集和模式重新建池、重新导入
base，执行三次独立重复；奇数轮按 compute→OSD、偶数轮按 OSD→compute，减少
固定顺序偏差。每次更新后运行一致性检查，并统计提交前 level-0 搜索相对原始
base ground truth 的静态 Recall@10。检查器还会从原始 base 均匀抽样节点，将每条
level-0 图边与确定性的随机对照边比较；图边距离优于对照的比例必须达到 0.60，
用于拦截 internal ID 与 external label 错配这类“结构合法、语义错误”的索引。
其中 compute 是全链路原生 RADOS baseline，不是“仅距离在计算侧、其余仍调用
CLS”的混合路径；runner 将零 CLS 调用作为正式结果的硬门禁。
当前 CLS 协议为 schema v1；请求和响应都带版本化信封。运行 OSD 路径前必须确认
所有 OSD 已部署同一提交的 `libcls_hnsw_global.so`，否则 Coordinator 与旧 CLS
协议不兼容，实验会失败。

默认 `MODES="compute osd"`。只验证不影响 compute baseline 的 OSD 改动时可设置
`MODES=osd`；runner 仍会为每个数据集、每次重复独立重建池和导入，但不会运行
compute 或共同前缀 paired Recall。单路径结果只能与相同配置的既有正式结果纵向
比较，不能生成当轮 compute/OSD 横向加速比。

```bash
run_root="$PWD/results/phase1-ab-$(date -u +%Y%m%dT%H%M%SZ)"
test ! -e "$run_root"
mkdir -p "$run_root"

nohup env \
  CEPH_KEYRING="$CEPH_KEYRING" \
  DATASET_ROOT="$DATASET_ROOT" \
  DATASETS="gist1m text2image10m deep100m sift100m" \
  REPETITIONS=3 \
  WINDOW_SECONDS=300 \
  UPDATE_PARALLELISM=4 \
  CHECKER_BATCH_SIZE=8192 \
  SEMANTIC_SAMPLES=256 \
  SEMANTIC_MIN_EDGE_WIN_RATE=0.60 \
  OSD_OP_TIMEOUT_SECONDS=45 \
  OSD_OP_RETRY_LIMIT=3 \
  RECALL_K=10 \
  PAIRED_RECALL_MAX_REGRESSION=0.005 \
  RUN_ROOT="$run_root" \
  scripts/run-phase1-ab.sh --confirm-reset \
  >"$run_root/runner.log" 2>&1 &

printf '%s\n' "$!" >"$run_root/runner.pid"
printf 'PID=%s RUN_ROOT=%s\n' "$!" "$run_root"
```

ground truth 必须位于第 3 节列出的数据集目录。该 Recall 是更新提交前的静态
回归门槛，不是修改后语料库的精确 Recall；精确动态质量评估需要重新计算 ground
truth。每轮虽然使用新池，但导入会预热缓存，因此结果应标记为
`fresh-pool-after-import`，不能声称是受控冷缓存结果。
每个重复/数据集完成两种模式后，runner 会取从 query 0 开始的最长共同前缀，生成
`rep-N/paired-quality/<dataset>.json`；OSD Recall@10 相对 compute 下降超过默认
0.005（0.5 个百分点）时立即失败。该配对门禁解决固定时间窗完成更新数不同造成的
不可比问题。

正常结束后自动生成 `summary.md` 和 `summary.json`。若需要重新汇总：

```bash
python3 scripts/summarize-phase1-ab.py "$run_root" \
  --output "$run_root/summary.md" --json-output "$run_root/summary.json"
```

### 6.1 阶段 5A 只读 RemoteExecutor smoke

阶段 5A 只改变 OSD 距离读取：同一次搜索中不同对象的请求并发提交，不同 update
发往同一对象的请求可在短等待窗口内合并为一个 multi-query CLS RPC。每个子请求
保留独立 query 和候选集合，HNSW frontier 顺序不变。该开关禁止与 `compute`
同时运行，也不启用任何修改型微批。

协议包含新的 CLS 方法，因此必须在得到部署授权后，先把当前提交构建的
`libcls_hnsw_global.so` 部署到全部 OSD，再运行最小 GIST1M smoke：

```bash
run_root="$PWD/results/stage5-read-smoke-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$run_root"

env \
  CEPH_KEYRING="$CEPH_KEYRING" \
  DATASET_ROOT="$DATASET_ROOT" \
  MODES=osd \
  DATASETS=gist1m \
  REPETITIONS=1 \
  WINDOW_SECONDS=30 \
  UPDATE_PARALLELISM=4 \
  DISTANCE_MICROBATCH=true \
  DISTANCE_MICROBATCH_WAIT_US=100 \
  DISTANCE_MICROBATCH_MAX_BYTES=262144 \
  DISTANCE_MICROBATCH_MAX_CANDIDATES=256 \
  DISTANCE_MICROBATCH_MAX_SUBREQUESTS=32 \
  DISTANCE_EXECUTOR_THREADS=5 \
  RUN_ROOT="$run_root" \
  scripts/run-phase1-ab.sh --confirm-reset
```

runner 会强制检查 multi-query RPC 和逻辑子请求均大于 0。`update.json` 还记录
`distance_subrequests_per_rpc`、`distance_queries_per_rpc`、候选复用率、微批排队
时间和物理 RPC/update。正式性能判断必须另跑同提交、同参数且关闭
`DISTANCE_MICROBATCH` 的 M2 控制组；smoke 只验证协议、正确性和合批是否发生。

## 7. 运行阶段 0 正确性验收

阶段 0 固定使用 OSD 模式，每个数据集只导入一次，然后连续更新三轮；每轮结束后
运行离线索引检查器。它比 baseline 更慢，但结果可用于正确性验收：

```bash
run_root="$PWD/results/phase0-validation-$(date -u +%Y%m%dT%H%M%SZ)"
test ! -e "$run_root"

CEPH_KEYRING="$CEPH_KEYRING" \
DATASET_ROOT="$DATASET_ROOT" \
DATASETS="gist1m text2image10m deep100m sift100m" \
ROUNDS=3 \
WINDOW_SECONDS=300 \
UPDATE_PARALLELISM=4 \
CHECKER_BATCH_SIZE=8192 \
OSD_OP_TIMEOUT_SECONDS=45 \
OSD_OP_RETRY_LIMIT=3 \
RUN_ROOT="$run_root" \
scripts/run-phase0-validation.sh --confirm-reset
```

通过条件是每轮 `failed_updates=0`，并且 `index-check.json` 中
`status=pass`、`errors=0`、`warnings=0`。

## 8. 参数说明

| 参数 | baseline | 阶段 0 | 阶段 1 | 建议 |
| --- | ---: | ---: | ---: | --- |
| `MODES` | 可选子集 | 固定 OSD | compute、OSD 或两者 | 单路径正式复测使用 `osd` |
| `DATASETS` | 四数据集 | 四数据集 | 四数据集 | 调试可选子集，正式实验全部运行 |
| `WINDOW_SECONDS` | 300 | 300 | 300 | 正式对照保持一致 |
| `UPDATE_PARALLELISM` | 1 | 4 | 4 | 本项目正式基线显式设为 4 |
| `FRONTIER_WINDOW` | 1 | 1 | 1 | 阶段 3 扫描 4/8/16/32；1 保持逐 frontier 控制组 |
| `FRONTIER_ADAPTIVE` | false | false | false | 阶段 3 配合 `FRONTIER_WINDOW>=2` 启用收益预算选择 |
| `FRONTIER_SLACK_FRACTION` | 0.25 | 0.25 | 0.25 | 自适应 lookahead 距离范围，取值 `[0,1]` |
| `FRONTIER_CANDIDATE_BUDGET` | 0.20 | 0.20 | 0.20 | 自适应额外候选累计预算 |
| `FRONTIER_MIN_BATCH_SAVINGS_RATIO` | 0.25 | 0.25 | 0.25 | 接受扩窗所需的预计对象批次降幅 |
| `DISTANCE_MICROBATCH` | false | false | false | 阶段 5A 仅在 `MODES=osd` 时启用 |
| `DISTANCE_MICROBATCH_WAIT_US` | 100 | 100 | 100 | 阶段 5A 扫描 50/100/250/500 μs |
| `DISTANCE_MICROBATCH_MAX_BYTES` | 262144 | 262144 | 262144 | 单个物理 RPC 的近似请求字节上限 |
| `DISTANCE_MICROBATCH_MAX_CANDIDATES` | 256 | 256 | 256 | 所有子请求候选总数上限 |
| `DISTANCE_MICROBATCH_MAX_SUBREQUESTS` | 32 | 32 | 32 | 单个物理 RPC 的 query 子请求上限 |
| `DISTANCE_EXECUTOR_THREADS` | 5 | 5 | 5 | 初始与实验 OSD 数一致；正式扫描需记录 |
| `DISTANCE_TARGET_MAX_INFLIGHT` | 0 | 0 | 0 | 0 表示不限制；阶段 6 仅在 OSD microbatch 路径扫描 1/2/4 |
| `RUN_ROOT` | 自动时间戳 | 自动时间戳 | 自动时间戳 | 始终使用新目录 |
| `ROUNDS` / `REPETITIONS` | 不适用 | 3 | 3 | 阶段 1 必须是独立重新导入 |
| `CHECKER_BATCH_SIZE` | 不适用 | 8192 | 8192 | 内存不足时降低 |
| `SEMANTIC_SAMPLES` | 不适用 | 不适用 | 256 | 正式实验不得关闭语义抽样 |
| `SEMANTIC_MIN_EDGE_WIN_RATE` | 不适用 | 不适用 | 0.60 | 图边优于随机对照的最低比例 |
| `RECALL_K` | 不适用 | 不适用 | 10 | 当前 ground truth 至少含 top-100 |
| `OSD_OP_TIMEOUT_SECONDS` | 45 | 45 | 45 | 不为掩盖 slow-op 而任意增大 |
| `OSD_OP_RETRY_LIMIT` | 3 | 3 | 3 | 记录在 manifest |

### 阶段 5A 执行器线程与更新并发度消融

本节及其后的固定轨迹、正式 A/B 和阶段 6 扫描属于历史五 OSD 配置。

三轮 250 μs 重复门禁通过后，使用专用 runner 先扫描执行器线程
`1/2/5/10`（更新并发度固定为 4），再从通过性能与配对 Recall 门禁的配置中选择
平均延迟最低者，扫描更新并发度 `1/2/4/8`。每个配置都会独立重建实验池并重新
导入 GIST1M；控制组关闭 microbatch，实验组固定等待窗口 250 μs。

```bash
run_root="$PWD/results/stage5a-concurrency-$(date -u +%Y%m%dT%H%M%SZ)"
env \
  CEPH_KEYRING=/path/to/untracked.keyring \
  DATASET_ROOT=/path/to/datasets \
  RUN_ROOT="$run_root" \
  scripts/run-stage5a-concurrency-ablation.sh --confirm-reset
```

runner 在 `thread-scan/selection.json` 记录线程选择，在顶层 `summary.md` 和
`summary.json` 汇总两级扫描。线程配置只有在共同前缀 Recall 下降不超过
0.5 pp、平均延迟至少降低 5% 且 P99 不回退超过 5% 时才可进入第二级扫描。

缩短窗口、减少数据集或降低检查规模只能用于 smoke test，不能与正式结果混合。

### 阶段 5A 固定更新轨迹门禁

并发度消融后，用固定数量的前 200 个 GIST1M query 分离语义门禁与
时间窗性能指标。runner 首先生成一份 HNSW index cache，之后的每次独立建池
都加载同一份索引，并在每轮前后核对 SHA-256，避免多线程 Importer 重建出不同
基础图。并发度 1 要求控制组和优化组的 query 序号、目标 label、
新 global ID、随机层级、top-K 候选哈希和 Recall 命中数逐项一致；并发度 4
做三次独立重导入，仍要求零失败、checker 通过、Recall 下降不超过
0.5 pp，且三轮平均延迟至少改善 5%、P99 不回退超过 5%。

```bash
run_root="$PWD/results/stage5a-fixed-trace-$(date -u +%Y%m%dT%H%M%SZ)"
env \
  CEPH_KEYRING=/path/to/untracked.keyring \
  DATASET_ROOT=/path/to/datasets \
  FIXED_NUM_UPDATES=200 \
  PARALLEL_REPETITIONS=3 \
  RUN_ROOT="$run_root" \
  scripts/run-stage5a-fixed-trace.sh --confirm-reset
```

通用 `run-phase1-ab.sh` 仅在显式同时设置 `FIXED_NUM_UPDATES=N` 和
`WINDOW_SECONDS=0` 时切换为固定数量模式；默认仍是 300 s 时间窗。
`HNSW_INDEX_CACHE=/path/index.bin` 必须与 `HNSW_INDEX_CACHE_MODE=build|load`
成对使用；`build` 拒绝覆盖已有文件，`load` 会校验节点数、维度和 M。

### 阶段 5A 四数据集正式 A/B

固定轨迹门禁通过后，使用专用 runner 比较 OSD-only M2 控制组与 Stage 5A
优化组。每个数据集、每个重复单独构建一份 HNSW cache，同一 A/B 对复用该 cache，
奇数轮 control→optimized、偶数轮 optimized→control。正式配置为四数据集、三次
重复、300 s、更新并发度 4；优化组固定 250 μs 和 5 个执行器线程。

```bash
run_root="$PWD/results/stage5a-full-ab-$(date -u +%Y%m%dT%H%M%SZ)"
env \
  CEPH_KEYRING=/path/to/untracked.keyring \
  DATASET_ROOT=/path/to/datasets \
  DATASETS="gist1m text2image10m deep100m sift100m" \
  REPETITIONS=3 \
  WINDOW_SECONDS=300 \
  UPDATE_PARALLELISM=4 \
  RUN_ROOT="$run_root" \
  scripts/run-stage5a-full-ab.sh --confirm-reset
```

顶层 `cache-manifest.txt` 记录每对基础图的 SHA-256 和大小；cache 在正式报告落盘前
保留。`summary.md` 和 `summary.json` 在全部 24 个 case 完成后生成。每个数据集
只有在三轮平均延迟至少改善 5%、P99 不回退超过 5%、所有更新零失败且三轮共同
前缀 Recall 均通过时，正式门禁才通过。

### 阶段 6 Deep100M per-target inflight 扫描

阶段 6 首轮只改变只读距离调度，不修改 HNSW frontier、写路径、超时或线程数。
专用 runner 固定 250 μs、5 个 executor、更新并发度 4，对
`unlimited/1/2/4` 做三次 Deep100M 轮换顺序实验；每个 repetition 内四个配置
加载同一份 HNSW cache。`0` 表示阶段 5A 的无限制控制组。

```bash
run_root="$PWD/results/stage6-inflight-scan-$(date -u +%Y%m%dT%H%M%SZ)"
env \
  CEPH_KEYRING=/path/to/untracked.keyring \
  DATASET_ROOT=/path/to/datasets \
  REPETITIONS=3 \
  WINDOW_SECONDS=300 \
  UPDATE_PARALLELISM=4 \
  TARGET_INFLIGHT_CAPS="0 1 2 4" \
  RUN_ROOT="$run_root" \
  scripts/run-stage6-inflight-scan.sh --confirm-reset
```

每个 `update.json` 记录全局和逐 owner/chunk target 的 executor queue、RPC、CLS
service、推导 roundtrip/queue P50/P95/P99，以及峰值 inflight 和受限请求比例。
固定上限候选必须零失败、零 RADOS retry、配对 Recall 通过、三轮 P99 不高于当轮
uncapped 均值，并保持相对历史 M2 至少 5% 的平均延迟收益；否则不得进入 AIMD。

## 9. 进度、输出与汇总

启动前先确认没有重复 runner：

```bash
pgrep -af 'run-ppt-baselines|run-phase0-validation|run-phase1-ab|nsvu-base-importer|nsvu-update-coordinator'
```

baseline 输出结构：

```text
RUN_ROOT/<mode>/<dataset>/
├── import.json
├── import.progress.json
├── update.json
└── update.progress.json
```

阶段 0 还包含 `manifest.txt`、`suite.log`、`placement.txt`，以及每轮的
`round-N/index-check.json`。阶段 1 的单轮路径为
`rep-N/<mode>/<dataset>/`，正常结束标志是日志中的
`phase-1 strict A/B passed`。检查进度和完成标志：

```bash
ps -p "$(cat "$run_root/runner.pid")" -o pid,stat,etime,cmd
tail -n 50 "$run_root/runner.log"
find "$run_root" -name update.json -o -name index-check.json
```

baseline 正常结束时日志包含 `PPT baseline outputs:`。生成阶段汇总：

```bash
python3 scripts/summarize-stage-costs.py "$run_root" \
  --output "$run_root/stage-costs.md"
```

至少检查 `failed_updates`、吞吐、平均延迟、P99、`remote_vector_bytes`、
`stage_profile` 和失败分类。并发运行时不要直接相加 JSON 的旧 `*_pct`；具体统计
口径见[阶段耗时与数据移动打点](stage-profiling.md)。

### 高召回正式重测自动续跑

上文登记的高召回正式批次已经收口。下列命令用于追溯当时的续跑过程。后续新实验
使用各自的运行清单及冻结输入。

从仓库根目录用正式实验的 Python 环境运行。脚本从 `results/high-recall-formal.latest-launch.json` 读取最近一次停止的正式批次及其冻结 runner。

```bash
/tmp/nsvu-osd-plot-venv/bin/python scripts/auto-resume-high-recall-formal.py
```

默认只读检查 Ceph。输出 `ready` 时会列出下一条 case 和已完成数量。带 `--confirm-reset` 才会续跑。续跑会按原四 OSD 布局重建 `nsvu_meta` 和 `nsvu_owner_0` 至 `nsvu_owner_3`，保留已完成的 case，从对应冻结图重新导入中断的 case。以下命令可在 `tmux` 中执行，`--launcher-log` 将重定向的日志路径登记到最新运行清单。

```bash
resume_log=results/high-recall-formal-auto-resume.log
/tmp/nsvu-osd-plot-venv/bin/python scripts/auto-resume-high-recall-formal.py \
  --confirm-reset --launcher-log "$resume_log" >>"$resume_log" 2>&1
```

仅当正式 runner 因已识别的 BlueStore 慢操作中断 case，且期间 OSD 日志连续、设备和布局复核通过、I/O 进入静默窗口时，脚本才继续。设备错误、OSD 重启和日志缺失会阻止恢复。`--max-attempts` 默认为 3，`--wait-seconds` 默认为 600，用于仍有正常 I/O 时的等待。最新批次状态与汇总路径可从 `results/high-recall-formal.latest-launch.json` 查到。

### 用 RADOS 快照恢复实验索引

`index-pool-snapshot.py` 用于单独验证快照恢复。选定一份冻结图，导入完成后、第一次更新前保存快照。创建和恢复期间要排空实验池的写入。脚本持有高召回实验使用的共享锁，并核对 FSID、池 ID、PG 和实际 OSD 落点。

```bash
snapshot_args=(
  --checkpoint "$run_root/index-snapshot.json"
  --keyring "$CEPH_KEYRING"
  --expected-fsid "$EXPECTED_CEPH_FSID"
)
/usr/bin/python3 scripts/index-pool-snapshot.py capture "${snapshot_args[@]}" \
  --placement "$run_root/pool-placement-latest.json"
```

`--placement` 指向当前 runner 记录的池映射文件。若使用正式 runner 的外层目录，映射文件位于 `pilot/pool-placement-latest.json`。独立实验池需要在所有快照操作中传入同一个 `--pool-prefix`，即池名去掉 `_meta` 或 `_owner_N` 后的部分。脚本接受普通池映射数组，也接受包含 `pools` 字段的映射文件。索引更新和终态验收完成后，可先预览变动对象，再恢复。

```bash
/usr/bin/python3 scripts/index-pool-snapshot.py plan "${snapshot_args[@]}"
/usr/bin/python3 scripts/index-pool-snapshot.py restore "${snapshot_args[@]}"
```

恢复会按对象版本和大小找出变动项，包括只有 OMAP 变动的对象。快照后新增的对象会被移除，快照后删除的对象会被恢复。脚本核对恢复后的对象清单，并将回滚对象的正文和 OMAP 摘要与快照逐一比较。`restore` 输出回滚对象数与耗时。中断时检查点保持 `restoring`，使用原检查点再次执行 `restore`。试验结束后，可用 `drop` 删除该检查点对应的快照。快照依附于原实验池，重建池会丢失快照。

高召回 Compute/OSD 正式基线每 case 全量导入。样例池已验证快照恢复可复原正文、OMAP、
全局元数据及对象增删，见本机 `results/snapshot-live-check-20261207/nsvux_snaptest_b639a496f5fa.validation.json`。
六组矩阵 runner 只有在快照 helper 哈希匹配、恢复校验通过、单 OSD 容量满足保留量时才会
自动选择快照。容量不足时用全量重导入，状态与收据保留在当次运行目录。Quincy 在对象
首次改写时可能为快照复制完整 OMAP，需在分析中单列准备或恢复耗时及可能影响计时的
写入成本。[Ceph Quincy 池快照](https://docs.ceph.com/en/quincy/rados/operations/pools/#making-a-snapshot-of-a-pool) · [BlueStore 克隆实现](https://github.com/ceph/ceph/blob/v17.2.8/src/os/bluestore/BlueStore.cc#L16792-L16859)

## 10. 实验后清理

先预览白名单，再带 FSID 保护执行删除：

```bash
CEPH_KEYRING="$CEPH_KEYRING" \
EXPECTED_CEPH_FSID="$EXPECTED_CEPH_FSID" \
scripts/cleanup-experiment-pools.sh

CEPH_KEYRING="$CEPH_KEYRING" \
EXPECTED_CEPH_FSID="$EXPECTED_CEPH_FSID" \
scripts/cleanup-experiment-pools.sh --confirm-cleanup
```

脚本只删除 `nsvu_meta` 和 `nsvu_owner_0`–`nsvu_owner_4`。退出码 3 表示池已成功
删除、PG 已恢复 `active+clean`，但集群仍有其他健康告警。实验池删除后无法从
Ceph 恢复，必须先确认所有 JSON、报告和日志已落盘；BlueStore 空间回收是异步的。

## 11. 正式实验记录清单

每次正式运行必须记录：

- Git commit，以及 Coordinator、Importer、CLS 的 SHA-256；
- 数据来源、文件大小、header、SHA-256 和实际 `--num-vectors`；
- Ceph daemon/client 版本、FSID、健康状态；
- pool size、PG 数和实际 owner→OSD 落点；
- 模式、数据集、窗口、并发度、超时、重试和探针参数；
- 成功/失败更新数、失败分类、一致性检查结果；
- 吞吐、平均与尾延迟、数据移动量和分阶段耗时；
- 运行期间的 slow-op、OSD 重启、网络异常等干扰因素。

原始工件保留在 `results/`，仓库只提交经过核对的汇总报告。任何零失败但未执行
一致性检查的 baseline，都应明确标注“性能结果”，不能称为完整正确性验收。
