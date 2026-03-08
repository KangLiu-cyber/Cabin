use std::collections::{HashMap, HashSet};

use crate::architecture::{
    IndexStore, IngestSeq, QueryPredicate, SegmentId, SegmentMeta, SegmentStore, SignalRecord,
    SignalType, StorageError, TenantId, TimeRange, Wal,
};
use crate::query::ranges_overlap;
use crate::storage::key_codec::day_bucket;

#[derive(Debug, Default)]
pub struct InMemoryWal {
    entries: Vec<(IngestSeq, SignalRecord)>,
    last_seq: IngestSeq,
}

impl Wal for InMemoryWal {
    fn append(&mut self, batch: &[SignalRecord]) -> Result<IngestSeq, StorageError> {
        if batch.is_empty() {
            return Ok(self.last_seq);
        }

        let mut expected_seq = self.last_seq.saturating_add(1);
        for record in batch {
            let seq = record.header().ingest_seq;
            if seq != expected_seq {
                return Err(StorageError::InvalidInput(format!(
                    "wal sequence is not continuous: expected {}, got {}",
                    expected_seq, seq
                )));
            }
            self.entries.push((seq, record.clone()));
            expected_seq += 1;
        }
        self.last_seq = expected_seq.saturating_sub(1);
        Ok(self.last_seq)
    }

    fn replay_from(&self, from: IngestSeq) -> Result<Vec<SignalRecord>, StorageError> {
        Ok(self
            .entries
            .iter()
            .filter(|(seq, _)| *seq > from)
            .map(|(_, record)| record.clone())
            .collect())
    }
}

#[derive(Debug, Default)]
pub struct InMemorySegmentStore {
    segments: HashMap<SegmentId, Vec<SignalRecord>>,
    metas: HashMap<SegmentId, SegmentMeta>,
}

impl SegmentStore for InMemorySegmentStore {
    fn flush_batch(
        &mut self,
        segment_id: SegmentId,
        batch: &[SignalRecord],
    ) -> Result<SegmentMeta, StorageError> {
        if batch.is_empty() {
            return Err(StorageError::InvalidInput(
                "segment flush batch cannot be empty".to_string(),
            ));
        }
        if self.segments.contains_key(&segment_id) {
            return Err(StorageError::InvalidInput(format!(
                "segment {} already exists",
                segment_id
            )));
        }

        let tenant = batch[0].header().tenant_id;
        let signal_type = batch[0].header().signal_type;
        let mut min_ts = batch[0].header().timestamp_ns;
        let mut max_ts = batch[0].header().timestamp_ns;

        let mut rows = Vec::with_capacity(batch.len());
        for record in batch {
            let header = record.header();
            if header.tenant_id != tenant || header.signal_type != signal_type {
                return Err(StorageError::InvalidInput(
                    "all records in a segment must share tenant and signal type".to_string(),
                ));
            }

            min_ts = min_ts.min(header.timestamp_ns);
            max_ts = max_ts.max(header.timestamp_ns);
            rows.push(record.clone());
        }
        rows.sort_by_key(|r| (r.header().timestamp_ns, r.header().ingest_seq));

        let meta = SegmentMeta {
            segment_id,
            tenant_id: tenant,
            signal_type,
            min_ts_ns: min_ts,
            max_ts_ns: max_ts,
            row_count: rows.len() as u64,
        };

        self.segments.insert(segment_id, rows);
        self.metas.insert(segment_id, meta.clone());
        Ok(meta)
    }

    fn load_segment(&self, segment_id: SegmentId) -> Result<Vec<SignalRecord>, StorageError> {
        self.segments
            .get(&segment_id)
            .cloned()
            .ok_or_else(|| StorageError::NotFound(format!("segment {} not found", segment_id)))
    }

    fn list_segments(
        &self,
        tenant_id: TenantId,
        signal_type: SignalType,
        range: TimeRange,
    ) -> Result<Vec<SegmentMeta>, StorageError> {
        let mut metas = self
            .metas
            .values()
            .filter(|meta| meta.tenant_id == tenant_id && meta.signal_type == signal_type)
            .filter(|meta| ranges_overlap(range, meta.min_ts_ns, meta.max_ts_ns))
            .cloned()
            .collect::<Vec<_>>();
        metas.sort_by_key(|meta| (meta.min_ts_ns, meta.segment_id));
        Ok(metas)
    }

    fn delete_segment(&mut self, segment_id: SegmentId) -> Result<(), StorageError> {
        if self.segments.remove(&segment_id).is_none() {
            return Err(StorageError::NotFound(format!(
                "segment {} not found",
                segment_id
            )));
        }
        self.metas.remove(&segment_id);
        Ok(())
    }
}

#[derive(Debug, Default)]
pub struct InMemoryIndexStore {
    metas: HashMap<SegmentId, SegmentMeta>,
    tag_postings: HashMap<TagPostingKey, HashSet<SegmentId>>,
    segment_tag_keys: HashMap<SegmentId, Vec<TagPostingKey>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct TagPostingKey {
    tenant_id: TenantId,
    signal_type: SignalType,
    day_bucket: u32,
    tag_key: String,
    tag_value: String,
}

fn day_buckets_inclusive(range: TimeRange) -> Vec<u32> {
    let start = day_bucket(range.start_ns);
    let end = day_bucket(range.end_ns);
    if end < start {
        return Vec::new();
    }
    let mut buckets = Vec::with_capacity((end - start + 1) as usize);
    for bucket in start..=end {
        buckets.push(bucket);
    }
    buckets
}

impl IndexStore for InMemoryIndexStore {
    fn upsert_segment_index(&mut self, meta: &SegmentMeta) -> Result<(), StorageError> {
        self.metas.insert(meta.segment_id, meta.clone());
        Ok(())
    }

    fn index_segment_rows(
        &mut self,
        segment_id: SegmentId,
        rows: &[SignalRecord],
    ) -> Result<(), StorageError> {
        if rows.is_empty() {
            return Ok(());
        }
        self.clear_segment_postings(segment_id);

        let mut keys_for_segment = HashSet::new();
        for record in rows {
            let header = record.header();
            let bucket = day_bucket(header.timestamp_ns);
            for (tag_key, tag_value) in record.index_tags() {
                keys_for_segment.insert(TagPostingKey {
                    tenant_id: header.tenant_id,
                    signal_type: header.signal_type,
                    day_bucket: bucket,
                    tag_key,
                    tag_value,
                });
            }
        }

        let keys = keys_for_segment.into_iter().collect::<Vec<_>>();
        for key in &keys {
            self.tag_postings
                .entry(key.clone())
                .or_default()
                .insert(segment_id);
        }
        self.segment_tag_keys.insert(segment_id, keys);
        Ok(())
    }

    fn find_candidate_segments(
        &self,
        predicate: &QueryPredicate,
    ) -> Result<Vec<SegmentId>, StorageError> {
        let mut candidates = self
            .metas
            .values()
            .filter(|meta| {
                meta.tenant_id == predicate.tenant_id
                    && meta.signal_type == predicate.signal_type
                    && ranges_overlap(predicate.time_range, meta.min_ts_ns, meta.max_ts_ns)
            })
            .map(|meta| (meta.min_ts_ns, meta.segment_id))
            .collect::<Vec<_>>();
        candidates.sort_unstable();
        let base = candidates
            .into_iter()
            .map(|(_, segment_id)| segment_id)
            .collect::<HashSet<_>>();

        if predicate.exact_tags.is_empty() {
            let mut out = base.into_iter().collect::<Vec<_>>();
            out.sort_unstable();
            return Ok(out);
        }

        let buckets = day_buckets_inclusive(predicate.time_range);
        let mut tag_intersection: Option<HashSet<SegmentId>> = None;
        for (tag_key, tag_value) in &predicate.exact_tags {
            let mut tag_union = HashSet::new();
            for bucket in &buckets {
                let posting_key = TagPostingKey {
                    tenant_id: predicate.tenant_id,
                    signal_type: predicate.signal_type,
                    day_bucket: *bucket,
                    tag_key: tag_key.clone(),
                    tag_value: tag_value.clone(),
                };
                if let Some(ids) = self.tag_postings.get(&posting_key) {
                    tag_union.extend(ids.iter().copied());
                }
            }

            if tag_union.is_empty() {
                return Ok(Vec::new());
            }

            tag_intersection = Some(match tag_intersection {
                None => tag_union,
                Some(existing) => existing.intersection(&tag_union).copied().collect(),
            });
            if tag_intersection.as_ref().is_some_and(HashSet::is_empty) {
                return Ok(Vec::new());
            }
        }

        let mut out = base
            .intersection(&tag_intersection.unwrap_or_default())
            .copied()
            .collect::<Vec<_>>();
        out.sort_unstable();
        Ok(out)
    }

    fn list_segment_meta(&self) -> Result<Vec<SegmentMeta>, StorageError> {
        Ok(self.metas.values().cloned().collect())
    }

    fn delete_segment_index(&mut self, segment_id: SegmentId) -> Result<(), StorageError> {
        self.clear_segment_postings(segment_id);
        self.metas.remove(&segment_id);
        Ok(())
    }
}

impl InMemoryIndexStore {
    fn clear_segment_postings(&mut self, segment_id: SegmentId) {
        if let Some(keys) = self.segment_tag_keys.remove(&segment_id) {
            for key in keys {
                if let Some(ids) = self.tag_postings.get_mut(&key) {
                    ids.remove(&segment_id);
                    if ids.is_empty() {
                        self.tag_postings.remove(&key);
                    }
                }
            }
        }
    }
}
