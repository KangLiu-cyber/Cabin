use crate::architecture::{
    IndexStore, IngestSeq, QueryExecutor, QueryPredicate, SegmentStore, SignalRecord, SignalType,
    StorageEngine, StorageError, TimeRange, Wal,
};
use crate::config::EngineConfig;
use crate::ingest::{stamp_ingest_seq, validate_batch};
use crate::metrics::{EngineStats, EngineStatsSnapshot};
use crate::query::matches_predicate;
use crate::storage::fjall_adapter::{
    FjallIndexStore, FjallSegmentStore, FjallWalStore, open_disk_kv,
};
#[cfg(test)]
use crate::storage::memory::{InMemoryIndexStore, InMemorySegmentStore, InMemoryWal};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct BufferKey {
    tenant_id: u64,
    signal_type: SignalType,
    window_start_ns: u64,
}

#[derive(Debug, Default)]
struct MutableBuffer {
    rows: Vec<SignalRecord>,
    min_ts_ns: u64,
    max_ts_ns: u64,
}

impl MutableBuffer {
    fn push(&mut self, record: SignalRecord) {
        let ts = record.header().timestamp_ns;
        if self.rows.is_empty() {
            self.min_ts_ns = ts;
            self.max_ts_ns = ts;
        } else {
            self.min_ts_ns = self.min_ts_ns.min(ts);
            self.max_ts_ns = self.max_ts_ns.max(ts);
        }
        self.rows.push(record);
    }
}

pub struct M0Engine {
    config: EngineConfig,
    wal: Box<dyn Wal + Send>,
    segment_store: Box<dyn SegmentStore + Send>,
    index_store: Box<dyn IndexStore + Send>,
    mutable_buffers: HashMap<BufferKey, MutableBuffer>,
    next_ingest_seq: IngestSeq,
    next_segment_id: u64,
    latest_observed_ts_ns: u64,
    stats: Mutex<EngineStats>,
}

impl M0Engine {
    #[cfg(test)]
    fn new_in_memory(config: EngineConfig) -> Self {
        Self::with_stores(
            config,
            Box::new(InMemoryWal::default()),
            Box::new(InMemorySegmentStore::default()),
            Box::new(InMemoryIndexStore::default()),
        )
    }

    #[cfg(test)]
    pub fn new(config: EngineConfig) -> Self {
        Self::new_in_memory(config)
    }

    pub fn with_stores(
        config: EngineConfig,
        wal: Box<dyn Wal + Send>,
        segment_store: Box<dyn SegmentStore + Send>,
        index_store: Box<dyn IndexStore + Send>,
    ) -> Self {
        let next_ingest_seq = wal
            .replay_from(0)
            .ok()
            .and_then(|rows| rows.into_iter().map(|r| r.header().ingest_seq).max())
            .map(|seq| seq.saturating_add(1))
            .unwrap_or(1);
        let next_segment_id = index_store
            .list_segment_meta()
            .ok()
            .and_then(|metas| metas.into_iter().map(|m| m.segment_id).max())
            .map(|id| id.saturating_add(1))
            .unwrap_or(1);

        Self {
            config,
            wal,
            segment_store,
            index_store,
            mutable_buffers: HashMap::new(),
            next_ingest_seq,
            next_segment_id,
            latest_observed_ts_ns: 0,
            stats: Mutex::new(EngineStats::default()),
        }
    }

    pub fn open_fjall(config: EngineConfig, path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let kv = open_disk_kv(path)?;
        Ok(Self::with_stores(
            config,
            Box::new(FjallWalStore::new(kv.clone())?),
            Box::new(FjallSegmentStore::new(kv.clone())),
            Box::new(FjallIndexStore::new(kv)),
        ))
    }

    pub fn open(config: EngineConfig) -> Result<Self, StorageError> {
        Self::open_fjall(config.clone(), &config.data_path)
    }

    fn allocate_segment_id(&mut self) -> u64 {
        let id = self.next_segment_id;
        self.next_segment_id += 1;
        id
    }

    fn window_start(&self, ts_ns: u64) -> u64 {
        if self.config.segment_window_ns == 0 {
            return ts_ns;
        }
        ts_ns / self.config.segment_window_ns * self.config.segment_window_ns
    }

    fn flush_buffer_key(&mut self, key: BufferKey) -> Result<(), StorageError> {
        let mut buffer = match self.mutable_buffers.remove(&key) {
            Some(buffer) => buffer,
            None => return Ok(()),
        };
        if buffer.rows.is_empty() {
            return Ok(());
        }

        buffer
            .rows
            .sort_by_key(|record| (record.header().timestamp_ns, record.header().ingest_seq));
        let row_count = buffer.rows.len() as u64;
        let segment_id = self.allocate_segment_id();
        let meta = self.segment_store.flush_batch(segment_id, &buffer.rows)?;
        self.index_store
            .index_segment_rows(segment_id, &buffer.rows)?;
        self.index_store.upsert_segment_index(&meta)?;
        if let Ok(mut stats) = self.stats.lock() {
            stats.flush_runs_total += 1;
            stats.flushed_rows_total += row_count;
        }
        Ok(())
    }

    fn flush_expired_windows(&mut self) -> Result<(), StorageError> {
        let current_window = self.window_start(self.latest_observed_ts_ns);
        let to_flush = self
            .mutable_buffers
            .keys()
            .filter(|key| key.window_start_ns < current_window)
            .copied()
            .collect::<Vec<_>>();
        for key in to_flush {
            self.flush_buffer_key(key)?;
        }
        Ok(())
    }

    pub fn flush_all(&mut self) -> Result<(), StorageError> {
        let keys = self.mutable_buffers.keys().copied().collect::<Vec<_>>();
        for key in keys {
            self.flush_buffer_key(key)?;
        }
        Ok(())
    }
}

#[cfg(test)]
impl Default for M0Engine {
    fn default() -> Self {
        Self::new_in_memory(EngineConfig::default())
    }
}

#[cfg(not(test))]
impl Default for M0Engine {
    fn default() -> Self {
        Self::open(EngineConfig::default())
            .expect("failed to open default fjall storage at ./.cabin-data")
    }
}

impl StorageEngine for M0Engine {
    fn write_batch(&mut self, batch: &[SignalRecord]) -> Result<IngestSeq, StorageError> {
        if let Err(err) = validate_batch(batch, &self.config) {
            if let Ok(mut stats) = self.stats.lock() {
                stats.rejected_batches_total += 1;
            }
            return Err(err);
        }
        let (stamped, last_seq) = stamp_ingest_seq(batch, self.next_ingest_seq);
        if let Ok(mut stats) = self.stats.lock() {
            stats.write_batches_total += 1;
            stats.ingested_rows_total += stamped.len() as u64;
        }

        self.wal.append(&stamped)?;
        self.next_ingest_seq = last_seq.saturating_add(1);

        for record in stamped {
            let ts = record.header().timestamp_ns;
            self.latest_observed_ts_ns = self.latest_observed_ts_ns.max(ts);

            let key = BufferKey {
                tenant_id: record.header().tenant_id,
                signal_type: record.header().signal_type,
                window_start_ns: self.window_start(ts),
            };

            let reached_max_rows = {
                let buffer = self.mutable_buffers.entry(key).or_default();
                buffer.push(record);
                buffer.rows.len() >= self.config.segment_max_rows
            };

            if reached_max_rows {
                self.flush_buffer_key(key)?;
            }
        }
        self.flush_expired_windows()?;

        Ok(last_seq)
    }

    fn query(&self, predicate: &QueryPredicate) -> Result<Vec<SignalRecord>, StorageError> {
        // query path is intentionally in-place mutable for counters; this helper keeps external API immutable.
        self.query_internal(predicate)
    }

    fn compact(&mut self) -> Result<(), StorageError> {
        if let Ok(mut stats) = self.stats.lock() {
            stats.compaction_runs_total += 1;
        }
        let mut metas = self.index_store.list_segment_meta()?;
        metas.sort_by_key(|meta| {
            (
                meta.tenant_id,
                meta.signal_type as u8,
                meta.min_ts_ns,
                meta.segment_id,
            )
        });

        let mut group = Vec::new();
        let mut current_key: Option<(u64, SignalType)> = None;

        for meta in metas {
            let key = (meta.tenant_id, meta.signal_type);
            if current_key.is_none() || current_key == Some(key) {
                current_key = Some(key);
                group.push(meta);
            } else {
                self.compact_group(&group)?;
                group.clear();
                current_key = Some(key);
                group.push(meta);
            }
        }
        if !group.is_empty() {
            self.compact_group(&group)?;
        }

        Ok(())
    }

    fn enforce_ttl(&mut self, now_ns: u64) -> Result<(), StorageError> {
        if let Ok(mut stats) = self.stats.lock() {
            stats.ttl_runs_total += 1;
        }
        let metas = self.index_store.list_segment_meta()?;
        for meta in metas {
            let ttl_ns = self.config.ttl_for_signal(meta.signal_type);
            if ttl_ns == 0 {
                continue;
            }
            let cutoff = now_ns.saturating_sub(ttl_ns);
            if meta.max_ts_ns <= cutoff {
                if let Ok(mut stats) = self.stats.lock() {
                    stats.ttl_segments_deleted_total += 1;
                    stats.ttl_rows_deleted_total += meta.row_count;
                }
                self.segment_store.delete_segment(meta.segment_id)?;
                self.index_store.delete_segment_index(meta.segment_id)?;
            }
        }

        let keys = self.mutable_buffers.keys().copied().collect::<Vec<_>>();
        for key in keys {
            let ttl_ns = self.config.ttl_for_signal(key.signal_type);
            if ttl_ns == 0 {
                continue;
            }
            let cutoff = now_ns.saturating_sub(ttl_ns);
            let mut drop_buffer = false;
            if let Some(buffer) = self.mutable_buffers.get_mut(&key) {
                if buffer.max_ts_ns <= cutoff {
                    if let Ok(mut stats) = self.stats.lock() {
                        stats.ttl_rows_deleted_total += buffer.rows.len() as u64;
                    }
                    drop_buffer = true;
                } else {
                    let before = buffer.rows.len();
                    buffer
                        .rows
                        .retain(|record| record.header().timestamp_ns > cutoff);
                    if let Ok(mut stats) = self.stats.lock() {
                        stats.ttl_rows_deleted_total += (before - buffer.rows.len()) as u64;
                    }
                    if buffer.rows.is_empty() {
                        drop_buffer = true;
                    } else {
                        let mut min_ts = buffer.rows[0].header().timestamp_ns;
                        let mut max_ts = min_ts;
                        for record in &buffer.rows {
                            min_ts = min_ts.min(record.header().timestamp_ns);
                            max_ts = max_ts.max(record.header().timestamp_ns);
                        }
                        buffer.min_ts_ns = min_ts;
                        buffer.max_ts_ns = max_ts;
                    }
                }
            }
            if drop_buffer {
                self.mutable_buffers.remove(&key);
            }
        }
        Ok(())
    }
}

impl M0Engine {
    fn query_internal(
        &self,
        predicate: &QueryPredicate,
    ) -> Result<Vec<SignalRecord>, StorageError> {
        if let Ok(mut stats) = self.stats.lock() {
            stats.query_requests_total += 1;
        }
        let candidate_ids = self.index_store.find_candidate_segments(predicate)?;
        let mut out = Vec::new();
        let mut scanned_rows = 0u64;

        for segment_id in candidate_ids {
            let rows = self.segment_store.load_segment(segment_id)?;
            scanned_rows += rows.len() as u64;
            out.extend(
                rows.into_iter()
                    .filter(|record| matches_predicate(record, predicate)),
            );
        }

        for (key, buffer) in &self.mutable_buffers {
            if key.tenant_id != predicate.tenant_id || key.signal_type != predicate.signal_type {
                continue;
            }
            scanned_rows += buffer.rows.len() as u64;
            out.extend(
                buffer
                    .rows
                    .iter()
                    .filter(|record| matches_predicate(record, predicate))
                    .cloned(),
            );
        }

        out.sort_by_key(|record| (record.header().timestamp_ns, record.header().ingest_seq));
        if let Ok(mut stats) = self.stats.lock() {
            stats.query_rows_scanned_total += scanned_rows;
            stats.query_rows_returned_total += out.len() as u64;
        }
        Ok(out)
    }
}

impl M0Engine {
    pub fn replay_from_wal(&self, from: IngestSeq) -> Result<Vec<SignalRecord>, StorageError> {
        self.wal.replay_from(from)
    }

    pub fn list_segments(
        &self,
        tenant_id: u64,
        signal_type: SignalType,
        range: TimeRange,
    ) -> Result<Vec<crate::architecture::SegmentMeta>, StorageError> {
        self.segment_store
            .list_segments(tenant_id, signal_type, range)
    }

    pub fn mutable_buffer_count(&self) -> usize {
        self.mutable_buffers.len()
    }

    pub fn mutable_rows_pending(&self) -> usize {
        self.mutable_buffers.values().map(|b| b.rows.len()).sum()
    }

    pub fn stats_snapshot(&self) -> EngineStatsSnapshot {
        if let Ok(stats) = self.stats.lock() {
            stats.snapshot(self.mutable_buffer_count(), self.mutable_rows_pending())
        } else {
            EngineStatsSnapshot::default()
        }
    }

    fn compact_group(
        &mut self,
        group: &[crate::architecture::SegmentMeta],
    ) -> Result<(), StorageError> {
        if group.len() <= 1 {
            return Ok(());
        }

        let total_rows: usize = group.iter().map(|meta| meta.row_count as usize).sum();
        if total_rows <= self.config.segment_max_rows {
            let mut rows = Vec::with_capacity(total_rows);
            for meta in group {
                rows.extend(self.segment_store.load_segment(meta.segment_id)?);
            }
            rows.sort_by_key(|record| (record.header().timestamp_ns, record.header().ingest_seq));

            let segment_id = self.allocate_segment_id();
            let merged_meta = self.segment_store.flush_batch(segment_id, &rows)?;
            self.index_store.index_segment_rows(segment_id, &rows)?;
            self.index_store.upsert_segment_index(&merged_meta)?;
            if let Ok(mut stats) = self.stats.lock() {
                stats.compacted_segments_total += group.len() as u64;
                stats.compacted_rows_total += rows.len() as u64;
            }

            for meta in group {
                self.segment_store.delete_segment(meta.segment_id)?;
                self.index_store.delete_segment_index(meta.segment_id)?;
            }
            return Ok(());
        }

        Ok(())
    }
}

impl QueryExecutor for M0Engine {
    fn execute(
        &self,
        predicate: &QueryPredicate,
        limit: usize,
    ) -> Result<Vec<SignalRecord>, StorageError> {
        let mut rows = self.query(predicate)?;
        if rows.len() > limit {
            rows.truncate(limit);
        }
        Ok(rows)
    }
}
