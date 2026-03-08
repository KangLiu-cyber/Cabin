use crate::architecture::{SignalType, TimestampNs};
use std::path::PathBuf;

const SECOND_NS: TimestampNs = 1_000_000_000;
const DAY_NS: TimestampNs = 24 * 60 * 60 * SECOND_NS;

#[derive(Debug, Clone)]
pub struct EngineConfig {
    pub data_path: PathBuf,
    pub max_batch_rows: usize,
    pub segment_max_rows: usize,
    pub segment_window_ns: TimestampNs,
    pub log_ttl_ns: TimestampNs,
    pub trace_ttl_ns: TimestampNs,
    pub metric_ttl_ns: TimestampNs,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            data_path: PathBuf::from("./.cabin-data"),
            max_batch_rows: 16_384,
            segment_max_rows: 4_096,
            segment_window_ns: 15 * 60 * SECOND_NS,
            log_ttl_ns: 7 * DAY_NS,
            trace_ttl_ns: 3 * DAY_NS,
            metric_ttl_ns: 30 * DAY_NS,
        }
    }
}

impl EngineConfig {
    pub fn ttl_for_signal(&self, signal_type: SignalType) -> TimestampNs {
        match signal_type {
            SignalType::Log => self.log_ttl_ns,
            SignalType::Trace => self.trace_ttl_ns,
            SignalType::Metric => self.metric_ttl_ns,
        }
    }
}
