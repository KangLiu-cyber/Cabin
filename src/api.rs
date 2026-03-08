use crate::architecture::{IngestSeq, QueryPredicate, SignalRecord, StorageError};
use crate::config::EngineConfig;
use crate::lifecycle::MaintenanceIntervals;
use crate::metrics::EngineStatsSnapshot;
use crate::service::{EngineService, ServiceHealth, ServiceState};
use std::fmt::{Display, Formatter};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq)]
pub enum ApiCommand {
    Insert {
        rows: Vec<SignalRecord>,
    },
    Select {
        predicate: QueryPredicate,
        limit: usize,
    },
    FlushAll,
    Compact,
    EnforceTtl {
        now_ns: u64,
    },
    StatsSnapshot,
    MetricsPrometheus,
    Health,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ApiResponse {
    Ack {
        last_seq: IngestSeq,
        accepted_rows: usize,
    },
    Rows(Vec<SignalRecord>),
    StatsSnapshot(EngineStatsSnapshot),
    MetricsPrometheus(String),
    Health(ServiceHealth),
    Ok,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApiError {
    Parse(String),
    InvalidCommand(String),
    Execute(String),
}

impl Display for ApiError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            ApiError::Parse(msg) => write!(f, "parse error: {msg}"),
            ApiError::InvalidCommand(msg) => write!(f, "invalid command: {msg}"),
            ApiError::Execute(msg) => write!(f, "execution error: {msg}"),
        }
    }
}

impl std::error::Error for ApiError {}

impl From<StorageError> for ApiError {
    fn from(value: StorageError) -> Self {
        ApiError::Execute(format!("{value:?}"))
    }
}

pub trait SqlCommandParser {
    fn parse_command(&self, sql: &str) -> Result<ApiCommand, String>;
}

pub struct SqlApi {
    service: EngineService,
}

impl SqlApi {
    pub fn open(
        config: EngineConfig,
        intervals: MaintenanceIntervals,
        tick_interval: Duration,
    ) -> Result<Self, StorageError> {
        Ok(Self {
            service: EngineService::open(config, intervals, tick_interval)?,
        })
    }

    pub fn new(service: EngineService) -> Self {
        Self { service }
    }

    pub fn start(&mut self) {
        self.service.start();
    }

    pub fn stop(&mut self) {
        self.service.stop();
    }

    pub fn state(&self) -> ServiceState {
        self.service.state()
    }

    pub fn execute_command(&self, command: ApiCommand) -> Result<ApiResponse, ApiError> {
        match command {
            ApiCommand::Insert { rows } => {
                if rows.is_empty() {
                    return Err(ApiError::InvalidCommand(
                        "insert rows must not be empty".to_string(),
                    ));
                }
                let accepted_rows = rows.len();
                let last_seq = self.service.write_batch(&rows)?;
                Ok(ApiResponse::Ack {
                    last_seq,
                    accepted_rows,
                })
            }
            ApiCommand::Select { predicate, limit } => {
                if limit == 0 {
                    return Err(ApiError::InvalidCommand(
                        "select limit must be greater than zero".to_string(),
                    ));
                }
                let mut rows = self.service.query(&predicate)?;
                if rows.len() > limit {
                    rows.truncate(limit);
                }
                Ok(ApiResponse::Rows(rows))
            }
            ApiCommand::FlushAll => {
                self.service.flush_all()?;
                Ok(ApiResponse::Ok)
            }
            ApiCommand::Compact => {
                self.service.compact()?;
                Ok(ApiResponse::Ok)
            }
            ApiCommand::EnforceTtl { now_ns } => {
                self.service.enforce_ttl(now_ns)?;
                Ok(ApiResponse::Ok)
            }
            ApiCommand::StatsSnapshot => {
                Ok(ApiResponse::StatsSnapshot(self.service.stats_snapshot()))
            }
            ApiCommand::MetricsPrometheus => Ok(ApiResponse::MetricsPrometheus(
                self.service.export_metrics_prometheus(),
            )),
            ApiCommand::Health => Ok(ApiResponse::Health(self.service.health())),
        }
    }

    pub fn execute_sql<P: SqlCommandParser>(
        &self,
        sql: &str,
        parser: &P,
    ) -> Result<ApiResponse, ApiError> {
        let command = parser.parse_command(sql).map_err(ApiError::Parse)?;
        self.execute_command(command)
    }

    pub fn execute_sql_with<F>(&self, sql: &str, parser: F) -> Result<ApiResponse, ApiError>
    where
        F: FnOnce(&str) -> Result<ApiCommand, String>,
    {
        let command = parser(sql).map_err(ApiError::Parse)?;
        self.execute_command(command)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use crate::architecture::{
        LogRecord, QueryPredicate, SignalRecord, SignalType, TimeRange, UnifiedHeader,
    };
    use crate::config::EngineConfig;
    use crate::engine::M0Engine;
    use crate::lifecycle::MaintenanceIntervals;
    use crate::service::EngineService;

    use super::{ApiCommand, ApiError, ApiResponse, SqlApi, SqlCommandParser};

    fn sample_log(tenant_id: u64, ts_ns: u64, service: &str) -> SignalRecord {
        SignalRecord::Log(LogRecord {
            header: UnifiedHeader {
                tenant_id,
                signal_type: SignalType::Log,
                timestamp_ns: ts_ns,
                resource_fingerprint: 1,
                attributes_fingerprint: 1,
                ingest_seq: 0,
            },
            service: service.to_string(),
            severity: "INFO".to_string(),
            body: b"ok".to_vec(),
            trace_id: None,
            span_id: None,
            attributes: BTreeMap::new(),
        })
    }

    #[test]
    fn sql_api_executes_insert_and_select_commands() {
        let service = EngineService::new(
            M0Engine::new(EngineConfig::default()),
            MaintenanceIntervals::default(),
            Duration::from_millis(10),
        );
        let api = SqlApi::new(service);

        let insert_resp = api
            .execute_command(ApiCommand::Insert {
                rows: vec![
                    sample_log(7, 100, "api"),
                    sample_log(7, 101, "worker"),
                    sample_log(7, 102, "worker"),
                ],
            })
            .expect("insert should succeed");
        assert_eq!(
            insert_resp,
            ApiResponse::Ack {
                last_seq: 3,
                accepted_rows: 3
            }
        );

        let rows_resp = api
            .execute_command(ApiCommand::Select {
                predicate: QueryPredicate {
                    tenant_id: 7,
                    signal_type: SignalType::Log,
                    time_range: TimeRange {
                        start_ns: 0,
                        end_ns: 1_000,
                    },
                    exact_tags: BTreeMap::new(),
                },
                limit: 2,
            })
            .expect("select should succeed");
        match rows_resp {
            ApiResponse::Rows(rows) => assert_eq!(rows.len(), 2),
            other => panic!("unexpected response: {other:?}"),
        }
    }

    struct SimpleParser;

    impl SqlCommandParser for SimpleParser {
        fn parse_command(&self, sql: &str) -> Result<ApiCommand, String> {
            if sql.eq_ignore_ascii_case("SHOW HEALTH") {
                Ok(ApiCommand::Health)
            } else {
                Err("unsupported sql".to_string())
            }
        }
    }

    #[test]
    fn sql_api_executes_commands_from_parser() {
        let service = EngineService::new(
            M0Engine::new(EngineConfig::default()),
            MaintenanceIntervals::default(),
            Duration::from_millis(10),
        );
        let api = SqlApi::new(service);

        let resp = api
            .execute_sql("SHOW HEALTH", &SimpleParser)
            .expect("parser command should execute");
        match resp {
            ApiResponse::Health(health) => assert_eq!(health.mutable_rows_pending, 0),
            other => panic!("unexpected response: {other:?}"),
        }
    }

    #[test]
    fn sql_api_maps_parser_and_validation_errors() {
        let service = EngineService::new(
            M0Engine::new(EngineConfig::default()),
            MaintenanceIntervals::default(),
            Duration::from_millis(10),
        );
        let api = SqlApi::new(service);

        let parse_err = api.execute_sql_with("BAD SQL", |_| Err("bad syntax".to_string()));
        assert_eq!(parse_err, Err(ApiError::Parse("bad syntax".to_string())));

        let invalid = api.execute_command(ApiCommand::Select {
            predicate: QueryPredicate {
                tenant_id: 1,
                signal_type: SignalType::Log,
                time_range: TimeRange {
                    start_ns: 0,
                    end_ns: 1,
                },
                exact_tags: BTreeMap::new(),
            },
            limit: 0,
        });
        assert!(matches!(invalid, Err(ApiError::InvalidCommand(_))));
    }
}
