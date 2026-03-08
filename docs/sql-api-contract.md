# SQL API 契约（对接 sqlparse）

## 目标
- 你已有 `sqlparse` 解析层，本契约只定义“解析结果如何驱动引擎执行”。
- 约定流程：`SQL 文本 -> sqlparse AST -> ApiCommand -> ApiResponse`。

## 执行入口
- 代码入口：`api::SqlApi`
- 两种调用方式：
  - `execute_sql(sql, parser)`：通过实现 `SqlCommandParser` 适配器执行。
  - `execute_sql_with(sql, |sql| -> Result<ApiCommand, String>)`：用闭包快速接入。

## 命令模型
- `ApiCommand::Insert { rows }`
  - 用于 `INSERT`，解析层需要把 values 映射为 `Vec<SignalRecord>`。
- `ApiCommand::Select { predicate, limit }`
  - 用于 `SELECT`。
  - `predicate` 包含：`tenant_id`、`signal_type`、`time_range`、`exact_tags`。
  - `limit` 必须大于 0。
- `ApiCommand::FlushAll`
  - 可映射 `FLUSH` / `CHECKPOINT` 一类运维 SQL。
- `ApiCommand::Compact`
  - 可映射 `OPTIMIZE` 一类运维 SQL。
- `ApiCommand::EnforceTtl { now_ns }`
  - 可映射 `TTL CLEANUP` 等运维 SQL。
- `ApiCommand::StatsSnapshot`
  - 用于 `SHOW STATS`。
- `ApiCommand::MetricsPrometheus`
  - 用于 `SHOW METRICS`（Prometheus 文本）。
- `ApiCommand::Health`
  - 用于 `SHOW HEALTH`。

## 响应模型
- `ApiResponse::Ack { last_seq, accepted_rows }`
  - `INSERT` 成功响应。
- `ApiResponse::Rows(Vec<SignalRecord>)`
  - `SELECT` 结果。
- `ApiResponse::StatsSnapshot(EngineStatsSnapshot)`
  - 引擎统计快照。
- `ApiResponse::MetricsPrometheus(String)`
  - Prometheus 指标文本。
- `ApiResponse::Health(ServiceHealth)`
  - 服务健康信息（状态、mutable 缓冲规模）。
- `ApiResponse::Ok`
  - 运维命令成功响应。

## 错误模型
- `ApiError::Parse(String)`：sqlparse/适配器解析失败。
- `ApiError::InvalidCommand(String)`：命令参数非法（如 `limit=0`、空插入）。
- `ApiError::Execute(String)`：底层引擎执行失败（存储、锁、数据校验等）。

## 推荐适配策略
- 解析器层仅负责语义抽取和字段校验，不直接触达存储。
- 在 parser adapter 中做“SQL 方言 -> 统一命令”转换：
  - 表名/库名 -> `signal_type`
  - `WHERE tenant_id = ?` -> `predicate.tenant_id`
  - 时间条件 -> `predicate.time_range`
  - 标签等值条件 -> `predicate.exact_tags`
  - `LIMIT` -> `limit`
- 保持 `ApiCommand` 为引擎唯一入口，避免多套执行路径造成一致性问题。
