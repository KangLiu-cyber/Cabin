use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::architecture::{IngestSeq, QueryPredicate, SignalRecord, StorageEngine, StorageError};
use crate::config::EngineConfig;
use crate::engine::M0Engine;
use crate::lifecycle::MaintenanceIntervals;
use crate::metrics::{EngineStatsSnapshot, export_prometheus};
use crate::runtime::EngineRuntime;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceState {
    Initialized,
    Running,
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceHealth {
    pub state: ServiceState,
    pub mutable_buffer_count: usize,
    pub mutable_rows_pending: usize,
}

pub struct EngineService {
    engine: Arc<Mutex<M0Engine>>,
    runtime: Option<EngineRuntime>,
    intervals: MaintenanceIntervals,
    tick_interval: Duration,
    state: ServiceState,
}

impl EngineService {
    pub fn open(
        config: EngineConfig,
        intervals: MaintenanceIntervals,
        tick_interval: Duration,
    ) -> Result<Self, StorageError> {
        let engine = M0Engine::open(config)?;
        Ok(Self::new(engine, intervals, tick_interval))
    }

    pub fn new(engine: M0Engine, intervals: MaintenanceIntervals, tick_interval: Duration) -> Self {
        Self {
            engine: Arc::new(Mutex::new(engine)),
            runtime: None,
            intervals,
            tick_interval,
            state: ServiceState::Initialized,
        }
    }

    pub fn start(&mut self) {
        if self.runtime.is_none() {
            self.runtime = Some(EngineRuntime::start(
                self.engine.clone(),
                self.intervals,
                self.tick_interval,
            ));
        }
        self.state = ServiceState::Running;
    }

    pub fn stop(&mut self) {
        if let Some(mut runtime) = self.runtime.take() {
            runtime.stop();
        }
        self.state = ServiceState::Stopped;
    }

    pub fn state(&self) -> ServiceState {
        self.state
    }

    pub fn health(&self) -> ServiceHealth {
        if let Ok(engine) = self.engine.lock() {
            ServiceHealth {
                state: self.state,
                mutable_buffer_count: engine.mutable_buffer_count(),
                mutable_rows_pending: engine.mutable_rows_pending(),
            }
        } else {
            ServiceHealth {
                state: self.state,
                mutable_buffer_count: 0,
                mutable_rows_pending: 0,
            }
        }
    }

    pub fn write_batch(&self, batch: &[SignalRecord]) -> Result<IngestSeq, StorageError> {
        let mut engine = self
            .engine
            .lock()
            .map_err(|e| StorageError::Unavailable(format!("engine lock poisoned: {e}")))?;
        engine.write_batch(batch)
    }

    pub fn query(&self, predicate: &QueryPredicate) -> Result<Vec<SignalRecord>, StorageError> {
        let engine = self
            .engine
            .lock()
            .map_err(|e| StorageError::Unavailable(format!("engine lock poisoned: {e}")))?;
        engine.query(predicate)
    }

    pub fn stats_snapshot(&self) -> EngineStatsSnapshot {
        if let Ok(engine) = self.engine.lock() {
            engine.stats_snapshot()
        } else {
            EngineStatsSnapshot::default()
        }
    }

    pub fn flush_all(&self) -> Result<(), StorageError> {
        let mut engine = self
            .engine
            .lock()
            .map_err(|e| StorageError::Unavailable(format!("engine lock poisoned: {e}")))?;
        engine.flush_all()
    }

    pub fn compact(&self) -> Result<(), StorageError> {
        let mut engine = self
            .engine
            .lock()
            .map_err(|e| StorageError::Unavailable(format!("engine lock poisoned: {e}")))?;
        engine.compact()
    }

    pub fn enforce_ttl(&self, now_ns: u64) -> Result<(), StorageError> {
        let mut engine = self
            .engine
            .lock()
            .map_err(|e| StorageError::Unavailable(format!("engine lock poisoned: {e}")))?;
        engine.enforce_ttl(now_ns)
    }

    pub fn export_metrics_prometheus(&self) -> String {
        let snapshot = self.stats_snapshot();
        let mut out = export_prometheus(&snapshot);
        let state = match self.state {
            ServiceState::Initialized | ServiceState::Stopped => 0_u64,
            ServiceState::Running => 1_u64,
        };
        out.push_str("# TYPE cabin_service_running gauge\n");
        out.push_str("cabin_service_running ");
        out.push_str(&state.to_string());
        out.push('\n');
        out
    }
}

impl Drop for EngineService {
    fn drop(&mut self) {
        self.stop();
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

    use super::{EngineService, ServiceState};

    #[test]
    fn service_transitions_state_and_exports_running_metric() {
        let engine = M0Engine::new(EngineConfig::default());
        let mut service = EngineService::new(
            engine,
            MaintenanceIntervals::default(),
            Duration::from_millis(5),
        );

        assert_eq!(service.state(), ServiceState::Initialized);
        service.start();
        assert_eq!(service.state(), ServiceState::Running);
        let running_metrics = service.export_metrics_prometheus();
        assert!(running_metrics.contains("cabin_service_running 1"));

        service.stop();
        assert_eq!(service.state(), ServiceState::Stopped);
        let stopped_metrics = service.export_metrics_prometheus();
        assert!(stopped_metrics.contains("cabin_service_running 0"));
    }

    #[test]
    fn service_wraps_engine_write_and_query() {
        let engine = M0Engine::new(EngineConfig::default());
        let service = EngineService::new(
            engine,
            MaintenanceIntervals::default(),
            Duration::from_millis(10),
        );

        let row = SignalRecord::Log(LogRecord {
            header: UnifiedHeader {
                tenant_id: 42,
                signal_type: SignalType::Log,
                timestamp_ns: 100,
                resource_fingerprint: 1,
                attributes_fingerprint: 1,
                ingest_seq: 0,
            },
            service: "api".to_string(),
            severity: "INFO".to_string(),
            body: b"ok".to_vec(),
            trace_id: None,
            span_id: None,
            attributes: BTreeMap::new(),
        });

        let seq = service
            .write_batch(&[row])
            .expect("service write should work");
        assert_eq!(seq, 1);

        let rows = service
            .query(&QueryPredicate {
                tenant_id: 42,
                signal_type: SignalType::Log,
                time_range: TimeRange {
                    start_ns: 0,
                    end_ns: 1_000,
                },
                exact_tags: BTreeMap::new(),
            })
            .expect("service query should work");
        assert_eq!(rows.len(), 1);
    }
}
