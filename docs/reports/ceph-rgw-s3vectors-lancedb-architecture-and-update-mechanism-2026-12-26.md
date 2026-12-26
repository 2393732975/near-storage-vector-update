# Ceph 原生 RGW/LanceDB（S3 Vectors）向量存储与更新机制深度调研报告

日期：2026-12-26 UTC
调研源码基线：Ceph Vampire 开发版 **`22.0.0-3028-gc4a2f304`**（源码提交 `c4a2f3042fd4c3a01b6ca98ea1f4e36d7011af9d`），内嵌 Rust 依赖 `lancedb = 0.33.0`、`lance / lance-io / lance-core = 9.0.0`、`arrow-array = 58.0`、`object_store = 0.13`。
核心核查文件：`src/rgw/rgw_s3vector.{h,cc}`、`src/rgw/rgw_rest_s3vector.{h,cc}`、`src/rgw/rgw_s3vector_background.{h,cc}`、`src/rgw/lancedb-rgw-store/src/{store,provider,ffi}.rs`、`src/rgw/lancedb-c/src/{table,index,query,connection}.rs`、`src/common/options/rgw.yaml.in`、`doc/radosgw/s3vectors.rst`。
配套实测报告：[Ceph Vampire 四节点三副本双路径对照实验报告](vampire-dual-path-nsvu-vs-rgw-lancedb-2026-12-26.md)。

---

## 1. 调研目的与总体结论

Ceph 从 **Vampire（22.x）** 开始在 RADOS Gateway（RGW）中引入原生向量存储能力 **S3 Vectors**，对外兼容 AWS S3 Vectors REST API，对内通过进程内嵌入 **LanceDB（Rust）** 并将 LanceDB 的对象存储抽象直接对接到 RGW SAL（Storage Abstraction Layer），实现“无需外部向量数据库、向量与索引直接落盘 Ceph RADOS 池”的原生方案。

通过逐行审计 Ceph Vampire 源码并结合四节点物理集群上的 10K–10M 实测证据，本调研得出五项核心架构认识：

1. **计算仍在网关层，而非 OSD 近存储层**：尽管 RGW 通过 `lancedb-rgw-store` 绕过了 S3 HTTP 环回、直接调用进程内 SAL C FFI 访问 RADOS 对象，但**所有向量读写、upsert 去重、距离计算与 ANN 索引构建全部在 RGW 守护进程内完成**，OSD 仍只承担普通对象块读写的被动角色。
2. **存储格式是不可变版本化列存（Lance）+ 伪装 `"s3://"` 条件提交**：LanceDB 将每个向量索引映射为一个 `<index>.lance/` 表目录，数据按不可变 fragment 文件（`.lance`）、删除位图（`_deletions/`）、索引段（`_indices/`）与版本清单（`_versions/*.manifest`）存为 RADOS 对象；`lancedb-rgw-store` 刻意注册在 `"s3"` scheme 下以激活 LanceDB 的 `S3CommitHandler` 条件创建（`PutMode::Create` → RADOS `if-none-match="*"`），避免多写者互相覆盖 manifest。
3. **写路径是全表 Upsert 合并插入，而非增量图更新**：`PutVectors` 固定调用 `lancedb_table_merge_insert(on="key", when_matched_update_all=1, when_not_matched_insert_all=1)`，每次写入产生新数据片段与（覆盖时的）删除位图，**不会实时更新向量索引**；`DeleteVectors` 同样只写删除位图（tombstone/ghost rows）。
4. **索引维护采用“阈值触发 + 分布式锁 + 全量同步重建”模式**：后台管理器 `s3vector::Manager` 用独立 `s3v-mainloop` 线程定期检查未索引行比例（默认 `>=10%`）或幽灵删除行比例（默认 `>=20%`），通过桶内 `.s3v-lock/<index>.lock` 对象（RADOS 排他创建 + ETag 条件续约）互斥，在 `s3v-worker-*` 线程上同步阻塞调用 `lancedb_table_create_vector_index(..., replace=1)` 重建整张 IVF_FLAT 索引。
5. **当前 Vampire 实现存在两个决定性的工程缺口**：
   - **缺口 A**：`CreateIndex` 在 **0 行空表** 上创建了 `key_idx` BTree 标量索引，但整个 RGW 代码中**从未调用 `lancedb_table_optimize()`**。因此所有后写入的 $N$ 行永远处于 `key_idx` 未索引态，导致 `PutVectors` 的 `merge_insert` 退化为 $O(N)$ 全分片扫描（累计入库 **$O(N^2)$**），`GetVectors` 点读退化为全表扫描（10M 规模达 **11.5–12.2 分钟**）。
   - **缺口 B**：同样因为从未调用 `optimize`（无 compaction 与旧版本清理 `cleanup_old_versions`），每次更新产生的新片段与每次 `replace=1` 重建遗留的旧索引段永久堆积在 RADOS 数据池中，造成高达 **8.15× 的空间放大**与上万个零碎对象。

---

## 2. 整体系统架构与软件栈分层

Ceph Vampire 将 `lancedb-c`（LanceDB C FFI 封装）与 `lancedb-rgw-store`（实现 Apache Arrow `object_store::ObjectStore` trait 的 RGW SAL 适配器）聚合编译为单个共享库 **`librgw_lancedb.so`**，直接链接进 `radosgw` 进程（`src/rgw/rgw-lancedb/Cargo.toml`）。

```mermaid
flowchart TD
    Client["客户端 / AWS SDK (s3vectors)<br/>POST /PutVectors, /QueryVectors, /GetVectors<br/>JSON Body + AWS SigV4"]
    REST["RGW REST 层<br/>rgw_rest_s3vector.cc<br/>权限校验 / JSON 解析 / 请求限流"]
    Core["RGW S3Vector 核心层<br/>rgw_s3vector.cc<br/>Arrow RecordBatch 组装 / 过滤器翻译<br/>lancedb_run_on_stack (1 MiB 栈切换)"]
    BG["后台索引管理器 s3vector::Manager<br/>rgw_s3vector_background.cc<br/>s3v-mainloop (扫描+锁续约) + s3v-worker (同步重建)<br/>全局 Session 缓存 (sessions map)"]
    FFI["librgw_lancedb.so (Rust + Tokio)<br/>lancedb-c 0.33.0 / lance 9.0.0<br/>merge_insert / vector_query / create_index"]
    Store["lancedb-rgw-store<br/>RGWObjectStore (ObjectStore trait)<br/>注册为 s3:// scheme 激活 S3CommitHandler"]
    SAL["RGW SAL C Wrapper<br/>rgw_put_object_conditional / rgw_get_object / list<br/>进程内直接调 rgw::sal::Driver"]
    RADOS["Ceph RADOS 集群 (OSD / BlueStore)<br/>default.rgw.buckets.data (Lance 分片/索引/清单/锁)<br/>default.rgw.buckets.index (桶对象目录)"]

    Client --> REST --> Core
    Core -->|通知变更 / 获取 Session| BG
    Core --> FFI
    BG -->|同步 FFI 建索引| FFI
    BG -->|条件 PUT/DELETE 分布式锁| SAL
    FFI --> Store --> SAL --> RADOS
```

### 关键架构细节（源自源码核实）

1. **协程栈隔离（`lancedb_run_on_stack`）**：RGW 处理 HTTP 请求的 Boost.Asio 协程默认栈较小，而 Rust/Tokio 与 LanceDB 执行计划/建索引栈深极大。源码在 `rgw_s3vector.cc:1060, 2114` 以及 `rgw_s3vector_background.cc:185` 均显式分配 **1 MiB 独立栈**（`protected_fixedsize_stack{1024*1024}`）来执行 LanceDB FFI 调用，避免栈溢出崩溃。
2. **伪装 `"s3"` URI Scheme 换取原子提交语义**：在 `rgw_s3vector.cc:90–94` 中，`RGW_PROVIDER_SCHEME` 被特意定义为 `"s3"`（URI 形如 `s3://<vector_bucket>/` 或 `s3://<bucket>/<account>/`）。源码注释明确指出：如果注册自定义 scheme，LanceDB 会回退到 `unsafe` commit handler，无条件覆盖表 manifest，导致并发写互相丢失数据；伪装成 `"s3"` 后，LanceDB 自动选用基于 `PutMode::Create`（`if-none-match="*"`）的 S3 条件提交器，底层经 `lancedb-rgw-store/src/store.rs:465–489` 调用 `rgw_put_object_conditional`，最终映射为 RADOS 对象的排他创建原子原语。
3. **长生命周期 Session 与内存缓存**：`rgw_s3vector.cc:248–340` 区分两类连接：
   - 桶/索引管理操作（`CreateIndex` 等）使用短命 Session（`LanceDBSessionOptions{1, 1}`）；
   - 数据读写与查询操作（`PutVectors`、`GetVectors`、`QueryVectors`、`DeleteVectors`）调用 `open_table_with_session_handle()`，从后台管理器 `Manager::sessions` 获取**按向量桶常驻的长生命周期 `LanceDBSession`**（创建时 `options = nullptr`，即沿用 LanceDB 默认的大尺寸索引缓存与元数据缓存）。这直接解释了我们在四节点实测中观察到的两个现象：
     - RGW 进程内存在 GIST1M / Text2Image10M / SIFT-1M 期间上升并常驻在 **`8.2–11.5 GiB`**；
     - 在低维数据集（Deep-1M、SIFT-1M）稳态下，IVF_FLAT 索引常驻 RGW 内存缓存，查询可低至 `244 ms`。

---

## 3. 存储模型、Schema 与 RADOS 对象映射

### 3.1 后端模式与命名空间隔离

通过 `rgw_s3vector_backend` 与 `rgw_s3vector_data_s3_bucket` 控制存储落地方式（`doc/radosgw/s3vectors.rst:28–115`）：

| 配置组合 | 数据落点 | 特性与限制 |
| --- | --- | --- |
| `backend=rgw`, `data_s3_bucket=false`（**默认，本实验采用**） | 向量桶自身隐藏存储（落入 `default.rgw.buckets.data` 与 `default.rgw.buckets.index`） | 无需预建 S3 桶；原始 Lance 文件对普通 S3 API 完全不可见；建桶时自动禁用 multisite 同步 |
| `backend=rgw`, `data_s3_bucket=true` | 同名普通 S3 桶（必须预先存在） | 原始 Lance 文件可通过普通 S3 API 直接看到；文档要求手动禁 sync、禁版本控制、禁 Object Lock |
| `backend=local` | RGW 本地目录 `rgw_s3vector_local_path` | 仅单机测试，多 RGW 不可共享 |

在 RADOS 层面，所有对象统一遵循该 zone 的 placement pool 副本策略（本集群 6 个 RGW 池均为 `size=3/min_size=2`、`crush_rule 0`）。`RGWObjectStore`（`lancedb-rgw-store/src/store.rs:70, 134`）按 `rgw_max_chunk_size`（默认 `4 MiB`）流式分片读取大对象，支持范围读（`GetRange`）与条件读/写（`if_match` / `if_none_match`）。

### 3.2 Arrow Table Schema 与硬编码约束

`create_table_schema()`（`rgw_s3vector.cc:839–854`）为每个 S3 Vectors Index 创建固定结构的 Lance 表：

| 列名 | Arrow 类型 | 说明 |
| --- | --- | --- |
| `key` | `utf8` | 向量唯一主键（1–1024 字符），建表时在其上创建 `key_idx` BTree 标量索引 |
| `data` | `FixedSizeList<Float32, D>` | 向量主体，**硬编码为 `float32`**（`rgw_s3vector.cc:435, 842`），维度 1–4096 |
| `metadata` | `utf8` | 完整 JSON 元数据文档（用于返回和 post-filtering） |
| `<filterable_key_i>` | `utf8 / float64 / bool / List<...>` | 可选（最多 10 列），通过 Ceph 扩展 `filterableMetadataKeys` 声明，用于下推 pre-filtering |

表的附加元数据中记录 `distance_metric`（仅允许 `"cosine"` 或 `"euclidean"`，`rgw_s3vector.cc:566–582`）和 `nonFilterableMetadataKeys`。**`LANCEDB_DISTANCE_DOT`（内积 `IP`）和 `uint8`/`float16` 均未在协议层开放**。

### 3.3 Lance 表目录在 RADOS 中的文件布局

一个名为 `bench-idx` 的向量索引在向量桶内形成如下逻辑对象树（所有路径经 SAL 写入 `default.rgw.buckets.data` 并在 `default.rgw.buckets.index` 建 OMAP 索引）：

```text
<vector-bucket>/
├── .s3v-lock/
│   └── bench-idx.lock                     # 分布式重建锁（JSON: {token, timestamp} + ETag）
└── bench-idx.lance/
    ├── _versions/
    │   ├── 1.manifest                     # 空表创建版本
    │   ├── 2.manifest                     # 建 key_idx 标量索引版本
    │   ├── 3.manifest ... k.manifest      # 每次 PutVectors/DeleteVectors/Rebuild 递增新版本
    ├── data/
    │   ├── <uuid-1>.lance                 # 不可变 Lance 列存数据片段（每批写入生成新片段）
    │   └── <uuid-n>.lance
    ├── _deletions/
    │   └── <frag-id>-<ver>-<uuid>.arrow   # 覆盖或删除旧行产生的行号删除位图（ghost rows）
    ├── _transactions/
    │   └── <ver>-<uuid>.txn               # 事务记录（供并发冲突检测与重试）
    └── _indices/
        ├── <scalar-uuid>/                 # 建空表时创建的 key_idx（空 BTree，之后从未刷新）
        └── <vector-uuid>/                 # 每次后台重建生成的完整 IVF_FLAT 向量索引段
```

---

## 4. 写入、覆盖更新、删除与查询全路径解析

### 4.1 写入与覆盖更新：`PutVectors`（`rgw_s3vector.cc:1762–2116`）

1. **请求校验与批上限**：校验向量条数在 `1 .. rgw_s3vector_max_put_vectors`（默认 `500`）之间，请求体不超过 `rgw_s3vector_max_request_size`（默认 `20 MiB`）。
2. **零拷贝 Arrow 打包**：将 JSON 中的全部 `float32` 向量扁平写入单块连续缓冲区，再包装为 `arrow::FixedSizeListArray` 与 `key`、`metadata` 列组成 `arrow::RecordBatch`，通过 Arrow C Data Interface 导出给 `lancedb_record_batch_reader_from_arrow`。
3. **Upsert 合并插入（核心瓶颈所在）**：
   ```cpp
   // src/rgw/rgw_s3vector.cc:2071-2082
   const LanceDBMergeInsertConfig merge_config = {
     .when_matched_update_all = 1,
     .when_not_matched_insert_all = 1
   };
   const LanceDBError result = lancedb_table_merge_insert(
       table, batch_reader, key_columns /* {"key"} */, 1, &merge_config, &error_message);
   ```
   在 Lance 9.0 内部，`merge_insert` 的执行语义是：
   - 对输入 batch 中的所有 `key`，与目标表已有数据进行连接匹配（anti/semi join）；
   - **若 `key` 已存在（覆盖更新）**：在旧 fragment 对应的 `_deletions/` 中写入删除位图标记旧行为 ghost row，同时将新向量写入一个新的 `.lance` 数据片段；
   - **若 `key` 不存在（纯新插入）**：仍必须先完成全表匹配确认不存在重复 key，再写入新 `.lance` 片段；
   - 最后通过 `PutMode::Create`（`if-none-match="*"`）向 `_versions/<V+1>.manifest` 提交新版本。若并发写发生版本冲突（`CommitConflict`），Lance 在事务层重新读取最新 manifest 并重试提交。
4. **异步通知后台**：提交成功后调用 `notify_index_update()`，仅把 `(ns, bucket, index)` 加入内存集合 `pending_mutations`，**立即返回 HTTP 200 给客户端**。此时新写入/覆盖的向量位于未索引 delta fragment 中，**尚未进入 ANN 索引**。

### 4.2 删除：`DeleteVectors`（`rgw_s3vector.cc:2536–2589`）

1. 构造 DataFusion 谓词表达式 `key IN ("k1", "k2", ...)`（每次最多 500 个 key）。
2. 调用 `lancedb_table_df_delete(table, in_expr)`：扫描匹配行并在 `_deletions/` 写入 tombstone 删除位图，提交新 manifest 版本；**不物理删除旧向量数据，也不从 IVF_FLAT 索引中摘除幽灵条目**。
3. 调用 `notify_index_delete()` 标记表有变更，由后台检查幽灵行比例是否超过 `20%`。

### 4.3 精确点读：`GetVectors`（`rgw_s3vector.cc:2286–2372`）

1. 按 `returnData` / `returnMetadata` 设置投影列。
2. 构造 DataFusion 过滤表达式 `key IN ("k1", ...)`（每次最多 100 个 key），调用 `lancedb_query_execute(query)`。
3. **关键点**：`GetVectors` 并非直接做 RADOS K/V 点查，而是走 LanceDB DataFusion 查询引擎。当 `key_idx` 覆盖全表时走 BTree 查找；而当 `key_idx` 未覆盖已入库数据时，必须扫描全部未索引 fragment 的 `key` 列并跳过 `_deletions` 掩码！

### 4.4 相似性检索：`QueryVectors`（`rgw_s3vector.cc:2655–2878`）

1. 打开表与缓存 Session，校验查询向量维度。
2. 元数据过滤拆分（`rgw_s3vector_filter.cc`）：
   - 声明在 `filterableMetadataKeys` 中的字段翻译为 DataFusion 列过滤下推（**Pre-Filtering**）；
   - 未声明的 JSON 字段留在检索后通过 `lancedb_json_matches` 过滤（**Post-Filtering**），并按 `rgw_s3vector_topk_post_filter_factor`（默认 `1.0`）放大召回候选数。
3. 执行混合 ANN 查询（`lancedb_vector_query_execute`）：
   - **已索引段**：在最新 IVF_FLAT 索引上定位最近的 `nprobes` 个倒排分区计算距离，并通过 `_deletions` 位图剔除已覆盖/已删除的幽灵行；
   - **未索引 Delta 段**：对所有 `numUnindexedRows` 所在的新增 fragment 做**暴力线性扫描（Flat Scan）**；
   - 合并两路结果取 Top-K 返回。
   - **注意**：RGW 未调用 `lancedb_vector_query_nprobes()` 或 `lancedb_vector_query_refine_factor()`，查询精度和开销完全锁死在 LanceDB 默认参数。

---

## 5. 后台索引重建状态机与分布式锁协议

后台索引管理完全由 `src/rgw/rgw_s3vector_background.cc` 中的单例 `rgw::s3vector::Manager` 驱动，其并发模型与分布式协调机制设计非常具有代表性。

### 5.1 双 `io_context` 线程隔离架构

`Manager::init()`（`rgw_s3vector_background.cc:1655–1728`）刻意拆出两套独立执行器：
- **专用主循环线程 `s3v-mainloop`**（运行 `main_loop_io_context`）：每秒唤醒一次运行 `process_tables()`，负责扫描 `pending_mutations`、检查冷却时间与并发配额、派发重建任务，以及**刷新所有在途重建的分布式锁租约**。
- **重建工作线程池 `s3v-worker-0..N`**（运行 `io_context`，线程数由 `rgw_s3vector_background_workers` 控制，默认 `2`）：运行 `process_table()` 重建协程和 `process_messages()` 会话控制协程。

之所以必须独立出 `s3v-mainloop`，是因为 `lancedb_table_create_vector_index()` 是**同步阻塞 FFI 调用**，百万级以上重建会霸占工作线程数分钟至半小时；如果锁续约和重建共享线程池，多个并发重建会饿死锁续约，导致租约过期被其他 RGW 抢锁并引发重复重建与 `CommitConflict`。

### 5.2 重建触发判定逻辑（全配置参数汇总）

| 配置项（`rgw.yaml.in`） | 默认值 | 作用说明 |
| --- | --- | --- |
| `rgw_s3vector_index_type` | `ivf_flat` | 支持 `ivf_flat`、`ivf_pq`、`ivf_hnsw_pq`、`ivf_hnsw_sq`、`auto` |
| `rgw_s3vector_index_min_rows` | `256` | 表总行数低于该值不建向量索引 |
| `rgw_s3vector_index_insert_rebuild_ratio` | `0.10` | `numUnindexedRows / total_rows >= 0.10` 触发插入重建 |
| `rgw_s3vector_index_delete_rebuild_ratio` | `0.20` | `num_deleted_rows / (num_indexed_rows + num_deleted_rows) >= 0.20` 触发删除重建 |
| `rgw_s3vector_index_rebuild_cooldown` | `5` (s) | 同一张表连续两次评估/重建之间的最小冷却间隔 |
| `rgw_s3vector_max_concurrent_rebuilds` | `4` | 单 RGW 实例最大并发重建任务数（设为 `0` 可暂停新重建但保持在途锁续约） |
| `rgw_s3vector_background_workers` | `2` | 后台同步重建工作线程数 |
| `rgw_s3vector_index_lock_ttl_seconds` | `120` (s) | 分布式锁对象租约 TTL，续约周期固定为 `TTL / 3 = 40 s` |
| `rgw_s3vector_max_put_vectors` | `500` | 单次 `PutVectors` 最大向量数 |
| `rgw_s3vector_max_request_size` | `20 MiB` | 单次 S3 Vectors HTTP 请求体上限 |

### 5.3 基于 RADOS 条件原语的分布式重建锁协议

多 RGW 部署下，为防止多个网关同时对同一向量索引执行全量重建并触发 Lance `CommitConflict`，`Manager` 在桶内维护保留路径锁对象 `.s3v-lock/<index_name>.lock`（`rgw_s3vector_background.cc:448–882, 1228–1334`）：

```mermaid
sequenceDiagram
    participant M as s3v-mainloop (RGW-A)
    participant W as s3v-worker (RGW-A)
    participant S as RADOS 锁对象 (.s3v-lock/idx.lock)
    participant L as LanceDB (RADOS 数据池)

    W->>L: 1. 无锁预检 get_vector_index_stats() & get_deleted_row_count()
    Note over W: 判断 unindexed/total >= 10% 或 deleted/(indexed+deleted) >= 20%
    W->>S: 2. GET 锁对象 (读 body.timestamp + ETag)
    alt 锁存在且 age < 120s
        W-->>W: 跳过（其他 RGW 正在重建）
    else 锁过期 (age >= 120s)
        W->>S: 条件 DELETE (if_match=旧ETag) 清理陈旧锁
    end
    W->>S: 3. 条件 PUT (if_none_match="*", token=随机32字符)
    S-->>W: 成功返回新 ETag (仅一个 RGW 能胜出)
    W->>L: 4. 锁内复核删除比例 + 同步执行 create_vector_index(replace=1)
    loop 每 TTL/3 = 40 秒 (重建耗时期间)
        M->>S: 条件覆盖 PUT (if_match=当前ETag, 刷新 timestamp)
        S-->>M: 返回新 ETag (若 PRECONDITION_FAILED 则标记 lock_lost)
    end
    L-->>W: 5. 整表 IVF_FLAT 重建完成并提交新 manifest
    W->>S: 6. 释放锁: GET 核验 token == 己方 -> 条件 DELETE (if_match=ETag)
```

这套锁协议利用了 RADOS 的强一致原子条件写（`if_none_match="*"` 建锁、`if_match=etag` 续租和删锁防 TOCTOU），在工程上十分严谨；但其**前提假设是“重建必须是粗粒度、低频的整表同步重造”**，这与高频在线覆盖更新场景存在根本冲突。

---

## 6. 源码级根因诊断：实测五大瓶颈的逐项对照

将上述源码逻辑与我们在四节点 Vampire 集群上实测的 10K–10M 数据逐一核对，每一个异常数字都能在源码中找到精确对应的代码行：

| 实测瓶颈现象 | 实测量化证据 | 精确源码位置与机理根因 |
| --- | --- | --- |
| **1. 批量入库呈严格 $O(N^2)$** | Text2Image10M 逐百万耗时由 `810.6 s` 线性涨至 `7,049.6 s`（$R^2=0.9993$），总耗时 `11.46 h`；入库时集群 `~2.5k–3k rd/s` vs `~28 wr/s` | `rgw_s3vector.cc:1026` 仅在 **0 行空表** 建 `key_idx` BTree；全仓**从未调用 `lancedb_table_optimize()`**；每次 `PutVectors` 的 `lancedb_table_merge_insert`（`rgw_s3vector.cc:2076`）必须全表扫描全部未索引分片做 `key` 去重，单批 $O(N)$、累计 $O(N^2)$ |
| **2. 单条覆盖与 `GetVectors` 点读崩塌** | Text2Image10M 单条覆盖均延 `168.0 s`、精确点读 `688.9 s`（11.5 min）；SIFT-1M 点读 `44.4 s`、覆盖 `10.8 s` | 同上根因：`GetVectors`（`rgw_s3vector.cc:2336`）与 `PutVectors` 均依赖 `key` 列匹配，由于 `key_idx` 覆盖率为 0%，每次请求都跨 RADOS 扫描全量未索引数据分片 |
| **3. 空间放大高达 8.15× 且对象数暴涨** | GIST100K 默认配置占用 `10.76 GiB`（8.15×）；Text2Image10M 达 `17,689` 对象；SIFT-1M 400 次覆盖使对象从 `1,709` 暴涨至 `3,912`（`+5.5 obj/update`） | 全仓**无 compaction、无 `cleanup_old_versions`**；每次 `PutVectors` 产生新 fragment + deletion file + manifest + txn 多个 RADOS 对象；每次 `run_vector_index_build`（`rgw_s3vector_background.cc:903, 911`）以 `replace=1` 写全新索引副本，旧索引段与旧版本永久滞留 |
| **4. 覆盖不入索引 & 重建期查询 P99 暴涨 9.6×** | GIST1M/SIFT-1M/Deep-1M 400 次覆盖后 `numUnindexedRows=400`；GIST10K 触发真实重建期间查询 P99 `344 → 3,312 ms`（`9.63×`） | `insert_rebuild_ratio=0.10` 使 `<10%` 更新永久停留在 delta；一旦越过阈值，`lancedb_table_create_vector_index` 在 RGW 单进程内同步全量重建，与并发查询争抢 CPU、内存缓存与 RADOS 带宽 |
| **5. 高维查询反被超越 & 协议/多站点受限** | GIST1M（960 维）查询 `2,380 ms`（P99 `11.32 s`），慢于 NSVU `805 ms`（P99 `1.11 s`）；SIFT-1M 被迫转 `f32` 膨胀 4×；无 `IP` 度量 | `rgw_s3vector.cc:435, 575, 842` 硬编码 `float32` 与 `cosine`/`euclidean`；未开放 `nprobes`；计算集中在单 RGW 节点，960 维高带宽 IVF_FLAT 扫描击穿单机瓶颈；`doc/radosgw/s3vectors.rst:146` 明确不支持 multisite |

---

## 7. 与本项目 NSVU 的架构本质对比及演进启示

### 7.1 两种范式的根本分歧

| 对比维度 | Ceph 原生 RGW/LanceDB（网关计算 + 不可变列存批重建） | 本项目 NSVU（OSD 近存储算子卸载 + 实时图维护） |
| --- | --- | --- |
| **算距执行位置** | 集中于 RGW 网关进程，需经 SAL 将数据分片拉回网关计算 | 下沉至各物理 OSD 内的 `libcls_hnsw_global.so`，仅回传 4B 距离标量 |
| **索引结构与更新策略** | 不可变列存 + IVF_FLAT；更新写 delta + deletion bitmap，凑够 10%/20% 后全量重建 | RADOS 对象正文（向量）+ OMAP（邻接）；每次覆盖实时 HNSW 搜图、写新节点、修补反向邻接、CAS 切活跃版本 |
| **数据放置局部性** | 按写入批次生成时间碎片，无向量图拓扑感知 | METIS 对基础图拓扑分区 + 一级对象内聚合 + 二级跨更新微批，将同步/并发距离计算聚拢至极少数 OSD 对象 |
| **空间回收机制** | 依赖外部或未实现的 Lance compaction + old-version prune，当前版本持续膨胀 | 新节点按需追加、旧版本标记 stale，固定有界对象数（68–173 对象），空间紧凑可控 |
| **并发与分布式协调** | 写通过 Lance 乐观版本提交（高并发易 `CommitConflict`）；重建靠桶级排他锁串行 | 标签切换采用对象级单键 CAS，距离计算完全只读无锁并行 |
| **读写不对称权衡** | **读优化（低维稳态） / 写极重（大库 $O(N^2)$）** | **写与高维更新极快 / 低维纯只读查询暂无客户端热点缓存** |

### 7.2 对上游 Ceph RGW/LanceDB 与本项目的双向启示

1. **若上游 Ceph RGW/LanceDB 要解决当前实测瓶颈，至少需要三项核心改造**：
   - 在 `rgw_s3vector_background.cc` 中引入周期性 `lancedb_table_optimize()`（合并小 fragment、**刷新 `key_idx` BTree 标量索引**、清理过期版本 `cleanup_old_versions`），这是打破 $O(N^2)$ upsert、12 分钟点读与 8.15× 空间放大的首要前提；
   - 对纯新导入场景提供 `append`（非 upsert）批写路径，避免冷库建表阶段为每个新批次付出全表去重代价；
   - 开放 `dot`/`ip` 度量、`uint8`/`float16` 向量类型、可调 `nprobes`/`refine_factor` 以及 `ivf_hnsw_sq` 增量索引评估。
2. **对本项目 NSVU 架构价值的实证印证**：
   - 即使上游未来补齐 `key_idx` 优化与 compaction，基于不可变列存的 **“写入写 delta + 周期性全量/分段重构索引”** 架构在持续覆盖更新场景下，仍不可避免面临 **更新后实时索引覆盖率、重建期间查询尾延迟抖动（实测 9.6×）、以及网关侧高维向量拉取带宽瓶颈** 三大结构性矛盾。
   - 本项目通过 **OSD 侧近存储算距卸载（CLS）+ METIS 图拓扑放置 + 两级请求聚合**，将向量更新的 I/O 放大、网络传输与图维护成本消化在存储节点内部，在四节点三副本真实 SSD 集群上实证了 **8.87×–27.70× 的在线覆盖更新加速、1.40×–2.94× 的空间节省以及高维场景下查询均延 2.96× / P99 10.22× 的反超**，验证了近存储算子卸载路线在动态向量存储场景下的不可替代性。
