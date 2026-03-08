use crate::architecture::{SignalType, StorageEngine, StorageError, TimeRange};
use crate::engine::M0Engine;

#[derive(Debug, Clone, Copy)]
pub struct MaintenanceIntervals {
    pub flush_every_ns: u64,
    pub compact_every_ns: u64,
    pub ttl_every_ns: u64,
}

impl Default for MaintenanceIntervals {
    fn default() -> Self {
        Self {
            flush_every_ns: 30 * 1_000_000_000,
            compact_every_ns: 120 * 1_000_000_000,
            ttl_every_ns: 60 * 1_000_000_000,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MaintenanceStats {
    pub flush_runs: u64,
    pub compact_runs: u64,
    pub ttl_runs: u64,
}

#[derive(Debug, Default)]
pub struct MaintenanceScheduler {
    intervals: MaintenanceIntervals,
    last_flush_ns: Option<u64>,
    last_compact_ns: Option<u64>,
    last_ttl_ns: Option<u64>,
    stats: MaintenanceStats,
}

impl MaintenanceScheduler {
    pub fn new(intervals: MaintenanceIntervals) -> Self {
        Self {
            intervals,
            ..Self::default()
        }
    }

    pub fn tick(&mut self, now_ns: u64, engine: &mut M0Engine) -> Result<(), StorageError> {
        if due(self.last_flush_ns, now_ns, self.intervals.flush_every_ns) {
            engine.flush_all()?;
            self.last_flush_ns = Some(now_ns);
            self.stats.flush_runs += 1;
        }
        if due(
            self.last_compact_ns,
            now_ns,
            self.intervals.compact_every_ns,
        ) {
            engine.compact()?;
            self.last_compact_ns = Some(now_ns);
            self.stats.compact_runs += 1;
        }
        if due(self.last_ttl_ns, now_ns, self.intervals.ttl_every_ns) {
            engine.enforce_ttl(now_ns)?;
            self.last_ttl_ns = Some(now_ns);
            self.stats.ttl_runs += 1;
        }
        Ok(())
    }

    pub fn stats(&self) -> MaintenanceStats {
        self.stats
    }
}

fn due(last_run_ns: Option<u64>, now_ns: u64, interval_ns: u64) -> bool {
    if interval_ns == 0 {
        return false;
    }
    match last_run_ns {
        None => true,
        Some(last) => now_ns >= last.saturating_add(interval_ns),
    }
}

pub fn count_signal_segments(engine: &M0Engine, tenant_id: u64, signal_type: SignalType) -> usize {
    engine
        .list_segments(
            tenant_id,
            signal_type,
            TimeRange {
                start_ns: 0,
                end_ns: u64::MAX,
            },
        )
        .map(|v| v.len())
        .unwrap_or(0)
}
