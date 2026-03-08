# Cabin 实现进度

## 当前阶段
- 时间：2026-03-08
- 阶段：M0（进行中）

## 已完成
- 统一数据模型与核心 trait：`Wal`/`SegmentStore`/`IndexStore`/`StorageEngine`。
- M0 引擎闭环：
  - `write_batch`: 校验 -> ingest_seq 打标 -> WAL append -> mutable buffer。
  - flush 触发：
    - 按 `segment_max_rows` 行数阈值。
    - 按 `segment_window_ns` 窗口切换。
  - `query`: 段索引裁剪 + 已落盘段扫描 + mutable buffer 扫描。
  - 二级索引裁剪：按 `exact_tags` 倒排 postings 交集筛选段。
  - `enforce_ttl`: 已落盘段 + mutable buffer 的 TTL 清理。
  - `compact`: 合并同租户同信号的小段（总行数不超过阈值）。
- 引擎后端可插拔：
  - `M0Engine` 已支持注入 `Wal/SegmentStore/IndexStore`。
  - 启动时自动从 WAL 与 segment meta 自举 `next_ingest_seq` / `next_segment_id`。
  - 默认启动入口已统一为 `M0Engine::open(config)`（走 `config.data_path` 的真实 Fjall）。
  - 内存后端构造仅保留测试场景。
- 维护调度：
  - `MaintenanceScheduler` 支持按周期触发 `flush/compact/ttl`。
  - `runtime::EngineRuntime` 支持后台线程持续调度维护任务。
  - `runtime::RuntimeProbe` 支持单次 tick 验证。
- 服务生命周期：
  - `service::EngineService` 封装 `M0Engine + EngineRuntime`，支持 `start/stop/health`。
  - 服务对象对外暴露 `write_batch/query/stats_snapshot`，用于进程层接入。
- SQL API 层：
  - `api::SqlApi` 提供统一执行入口：`ApiCommand -> ApiResponse`。
  - 支持 `SqlCommandParser` 适配你的 `sqlparse`（或闭包 `execute_sql_with`）。
  - 已支持插入、查询、维护命令、指标与健康查询。
- 指标：
  - `metrics::EngineStats` / `EngineStatsSnapshot`。
  - 引擎可导出写入、查询、flush、compact、ttl 的统计快照。
  - `metrics::export_prometheus` 支持 Prometheus 文本格式导出。
  - 服务指标增加 `cabin_service_running` gauge。
- 存储实现：
  - `storage::memory`: InMemoryWal / InMemorySegmentStore / InMemoryIndexStore。
  - `storage::key_codec`: 主键编码。
  - `storage::fjall_adapter`:
    - `FjallWalStore` / `FjallSegmentStore` / `FjallIndexStore`。
    - 二进制编解码 + keyspace + postings/reverse postings。
    - `DiskFjallKv`（基于真实 `fjall::Database` + 多 keyspace）。
    - `open_disk_kv(path)` 与 `M0Engine::open_fjall(config, path)`。
    - `InMemoryFjallKv` 保留为测试替身。
- 测试：
- 当前共 23 条单测，全部通过。

## 下一步（M1）
1. 在服务进程入口接入 `EngineService::open`（配置下发：`data_path`、维护周期等）。
2. 增加崩溃恢复流程测试（异常中断后的 WAL replay 与 segment/index 一致性）。
3. 将 `SqlApi` 暴露为网络 API（HTTP/gRPC），并补充背压与租户限流。
