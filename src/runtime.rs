use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::engine::M0Engine;
use crate::lifecycle::{MaintenanceIntervals, MaintenanceScheduler, MaintenanceStats};

pub struct EngineRuntime {
    stop_flag: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl EngineRuntime {
    pub fn start(
        engine: Arc<Mutex<M0Engine>>,
        intervals: MaintenanceIntervals,
        tick_interval: Duration,
    ) -> Self {
        let stop_flag = Arc::new(AtomicBool::new(false));
        let stop = stop_flag.clone();

        let handle = thread::spawn(move || {
            let mut scheduler = MaintenanceScheduler::new(intervals);
            while !stop.load(Ordering::Relaxed) {
                let now_ns = unix_now_ns();
                if let Ok(mut locked) = engine.lock() {
                    let _ = scheduler.tick(now_ns, &mut locked);
                }
                thread::sleep(tick_interval);
            }
        });

        Self {
            stop_flag,
            handle: Some(handle),
        }
    }

    pub fn stop(&mut self) {
        self.stop_flag.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for EngineRuntime {
    fn drop(&mut self) {
        self.stop();
    }
}

#[derive(Debug, Default)]
pub struct RuntimeProbe {
    scheduler: MaintenanceScheduler,
}

impl RuntimeProbe {
    pub fn new(intervals: MaintenanceIntervals) -> Self {
        Self {
            scheduler: MaintenanceScheduler::new(intervals),
        }
    }

    pub fn tick_once(
        &mut self,
        now_ns: u64,
        engine: &mut M0Engine,
    ) -> Result<MaintenanceStats, crate::architecture::StorageError> {
        self.scheduler.tick(now_ns, engine)?;
        Ok(self.scheduler.stats())
    }
}

fn unix_now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}
