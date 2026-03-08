# Cabin 数据库架构设计 v0（Logs / Traces / Metrics）

## 1. 目标与边界

### 1.1 核心目标
- 高性能：高并发写入、低延迟查询。
- 高可靠：崩溃可恢复、数据一致、可校验可修复。
- 低资源占用：内存常驻量低、磁盘空间利用率高。
- 统一引擎：以 Fjall 为底层存储核心，在其上构建多模型观测数据能力。

### 1.2 设计边界（v0）
- 聚焦单机/单节点引擎能力，先做本地可靠存储与查询。
- 先支持时间范围 + 精确匹配 + 小规模聚合查询。
- 暂不做复杂分布式一致性协议（Raft）和跨节点查询优化。

## 2. 总体架构（分层）

```text
┌─────────────────────────────────────────────────────────┐
│ API Layer (ingest/query)                               │
├─────────────────────────────────────────────────────────┤
│ Logical Model Layer (logs/traces/metrics 统一逻辑模型) │
├─────────────────────────────────────────────────────────┤
│ Index & Segment Layer (索引构建、段管理、压缩编码)      │
├─────────────────────────────────────────────────────────┤
│ Storage Adapter Layer (Fjall 适配、列族/分区映射)       │
├─────────────────────────────────────────────────────────┤
│ Fjall KV Core (WAL/LSM/compaction)                     │
└─────────────────────────────────────────────────────────┘
```

### 2.1 各层职责
- API Layer
  - 提供写入接口（批量优先）与查询接口。
  - 执行限流、认证、租户隔离、请求级背压。
- Logical Model Layer
  - 将日志/链路/指标规范化为统一记录头 + 类型化负载。
  - 处理 schema 映射、字段标准化（时间戳、资源标签、service、trace_id 等）。
- Index & Segment Layer
  - 构建时间分片段（segment）。
  - 写路径维护最小索引，后台异步构建增强索引。
  - 负责压缩编码、段合并、TTL 到期清理。
- Storage Adapter Layer
  - 将逻辑对象映射为 Fjall key/value 布局。
  - 管理列族/分区、key 编码、版本兼容。
- Fjall KV Core
  - 提供持久化、WAL、LSM、压缩与崩溃恢复基础能力。

## 3. 数据模型设计

## 3.1 统一记录头（Unified Record Header）
每条数据都包含：
- `tenant_id`
- `signal_type` (`log` | `trace` | `metric`)
- `timestamp_ns`
- `resource_fingerprint`
- `attributes_fingerprint`
- `ingest_seq`（单调递增，保证幂等和重放顺序）

这使得三类数据共享：
- 时间分区策略
- 生命周期管理（TTL）
- 统一恢复与校验流程

## 3.2 Logs
- 主体：`body`（字符串或 bytes）
- 关键字段：`severity`, `service`, `trace_id`, `span_id`, `attributes`
- 建议索引：
  - 主索引：`(tenant_id, day_bucket, timestamp_ns, ingest_seq)`
  - 辅助索引：`(tenant_id, service, day_bucket, timestamp_ns)`
  - 可选倒排索引（v1）：针对高频标签和值

## 3.3 Traces
- 主体：`trace_id`, `span_id`, `parent_span_id`, `duration_ns`, `status`, `events`
- 建议索引：
  - 主索引：`(tenant_id, day_bucket, timestamp_ns, trace_id, span_id)`
  - 追踪索引：`(tenant_id, trace_id, timestamp_ns)`
  - 服务索引：`(tenant_id, service, day_bucket, timestamp_ns)`

## 3.4 Metrics
- 主体：`metric_name`, `metric_type`, `value`, `labels`
- 建议索引：
  - 主索引：`(tenant_id, metric_fingerprint, time_bucket, timestamp_ns)`
  - 标签索引：`(tenant_id, label_pair_fingerprint, time_bucket, timestamp_ns)`
- 聚合策略：优先使用预聚合块（1s/10s/1m）减少查询扫描成本

## 4. 物理存储布局（基于 Fjall）

## 4.1 Key 编码原则
- 固定前缀：`version | tenant | signal | bucket | ...`
- 时间倒序编码（可选）：优化最近数据查询。
- 统一大端编码：保持字典序与数值序一致。

示例（概念）：
- `P:<tenant>:<signal>:<day_bucket>:<ts>:<seq> -> payload`
- `I1:<tenant>:<service>:<day_bucket>:<ts>:<pk> -> null`
- `M:<tenant>:<segment_id> -> segment_meta`

## 4.2 Segment 策略
- 按时间窗口滚动（例如 15 分钟或 1 小时）形成 segment。
- segment 内按列压缩存储（轻量列组），减少重复字段。
- 小段后台 merge 成大段，降低读放大和索引碎片。

## 4.3 压缩与编码
- Logs/Traces：
  - 字段字典化（service/attributes key）
  - payload 压缩（zstd 可配等级）
- Metrics：
  - 时间戳 delta-of-delta
  - 数值 Gorilla/RLE（按数据类型选择）
- 目标：
  - 可观测数据综合压缩率达到 4x~12x（与数据分布有关）

## 5. 写路径设计

```text
Client -> Ingest Queue -> Validate/Normalize -> WAL Append
       -> MemTable/Mutable Segment -> Flush -> Fjall
       -> Async Index Build / Compaction
```

关键点：
- 先 WAL 后 ACK（默认可靠模式）。
- 批量写入（micro-batch）降低 syscall 和锁竞争。
- 多分片队列（按 tenant + hash）减少热点。
- 内存预算触发主动 flush + 背压，避免 OOM。

## 6. 查询路径设计

```text
Query -> Planner (time/tenant/service pruning)
      -> Segment Selector -> Index Scan
      -> Data Block Decode -> Filter/Aggregate
      -> Stream Result
```

关键点：
- 强制时间范围查询（默认）减少全盘扫描。
- 先做段裁剪再做数据解码。
- 查询执行采用流式输出，控制峰值内存。
- 对高频查询建立结果缓存（短 TTL）。

## 7. 可靠性与一致性

## 7.1 崩溃恢复
- 重启时按 `ingest_seq` 重放 WAL。
- 幂等写入：同主键重复写只保留最新版本或直接去重。
- segment 状态机：`Mutable -> Flushing -> Immutable -> Compacted`，恢复时可判定安全状态。

## 7.2 数据校验
- 每个 segment 保存 checksum（块级 + 段级）。
- 后台巡检任务发现坏块后标记并尝试从冗余副本/重建来源修复（v1 单机可先标记隔离）。

## 7.3 删除与 TTL
- TTL 使用 tombstone + 后台清理。
- 支持租户级 retention policy（例如 logs 7 天，traces 3 天，metrics 30 天）。

## 8. 资源控制（内存与存储）

## 8.1 内存控制
- 全局内存预算池：写缓存、查询缓存、索引缓存统一限额。
- 使用 arena/slab 降低小对象分配开销。
- 高基数字段限制（例如 labels cardinality guard）。

## 8.2 存储控制
- 分层保留：热数据高性能编码，冷数据高压缩编码。
- 自动 compaction 策略按读写负载动态调整。
- 周期性统计：压缩率、放大率、碎片率。

## 9. 可观测性（系统自身）

引擎必须自带以下指标：
- ingest qps / rejected qps
- WAL fsync latency p50/p95/p99
- flush/compaction backlog
- query latency p50/p95/p99
- memory usage by pool
- disk usage, compression ratio, write amplification

## 10. 模块划分建议（Rust）

```text
src/
  api/
  model/
  ingest/
  query/
  index/
  segment/
  storage/
    fjall_adapter/
  lifecycle/
  reliability/
  config/
```

建议先定义 trait，隔离 Fjall 与上层：
- `StorageEngine`
- `SegmentStore`
- `IndexStore`
- `Wal`
- `QueryExecutor`

## 11. 里程碑路线图

### M0（1~2 周）
- 统一模型 + 写入 WAL + 基础落盘
- logs/traces/metrics 最小查询（按时间范围 + 精确过滤）

### M1（2~4 周）
- segment 管理、后台 flush/compaction
- 基础二级索引（service, trace_id, metric_fingerprint）
- TTL + retention

### M2（4~8 周）
- 指标预聚合、查询 planner 优化
- 查询缓存、内存池、背压策略完善
- 数据校验与恢复增强

## 12. 验收指标（建议）
- 写入吞吐：单机持续写入目标（按你们硬件设定）
- 查询延迟：典型查询 p99 < 200ms（热数据）
- 崩溃恢复：RTO < 60s（中等数据规模）
- 内存上限：固定预算下无 OOM
- 压缩率：综合 >= 4x（目标值按真实数据修正）

## 13. 当前建议决策
- 先做“单机强可靠 + 低资源”再扩展分布式。
- 查询能力优先支持高价值路径（time + tags + trace_id）。
- 指标预聚合作为第一批性能杠杆，优先级高于复杂全文检索。

