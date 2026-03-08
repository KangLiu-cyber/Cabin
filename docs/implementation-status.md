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
- 指标：
  - `metrics::EngineStats` / `EngineStatsSnapshot`。
  - 引擎可导出写入、查询、flush、compact、ttl 的统计快照。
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
  - 当前共 16 条单测，全部通过。

## 下一步（M1）
1. 在服务进程中调用 `M0Engine::open(config)` 并接入配置下发（`data_path` 等）。
2. 将 `EngineRuntime` 接入服务进程生命周期（启动/健康检查/优雅退出）。
3. 增加指标导出接口（文本或 Prometheus 格式）。
4. 增加崩溃恢复流程测试（异常中断后的 WAL replay 与 segment/index 一致性）。
