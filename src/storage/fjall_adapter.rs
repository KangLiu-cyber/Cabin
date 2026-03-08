use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

use fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode};

use crate::architecture::{
    IndexStore, IngestSeq, LogRecord, MetricRecord, MetricType, MetricValue, QueryPredicate,
    SegmentId, SegmentMeta, SegmentStore, SignalRecord, SignalType, SpanRecord, StorageError,
    TenantId, TimeRange, TimestampNs, UnifiedHeader, Wal,
};
use crate::query::ranges_overlap;
use crate::storage::key_codec::{day_bucket, signal_type_code};

pub const KEYSPACE_VERSION: u8 = 1;

const POSTING_MARKER: u8 = 1;
const REVERSE_MARKER: u8 = 2;

pub trait FjallKv {
    fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), StorageError>;
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError>;
    fn delete(&mut self, key: &[u8]) -> Result<(), StorageError>;
    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError>;
}

#[derive(Debug, Default)]
pub struct InMemoryFjallKv {
    entries: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl FjallKv for InMemoryFjallKv {
    fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), StorageError> {
        self.entries.insert(key, value);
        Ok(())
    }

    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        Ok(self.entries.get(key).cloned())
    }

    fn delete(&mut self, key: &[u8]) -> Result<(), StorageError> {
        self.entries.remove(key);
        Ok(())
    }

    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        Ok(self
            .entries
            .range(prefix.to_vec()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cf {
    Wal = 1,
    Primary = 2,
    Secondary = 3,
    SegmentMeta = 4,
}

pub type SharedKv<K> = Arc<Mutex<K>>;

pub fn shared_in_memory_kv() -> SharedKv<InMemoryFjallKv> {
    Arc::new(Mutex::new(InMemoryFjallKv::default()))
}

#[derive(Clone)]
pub struct DiskFjallKv {
    db: Database,
    wal: Keyspace,
    primary: Keyspace,
    secondary: Keyspace,
    segment_meta: Keyspace,
}

impl DiskFjallKv {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let db = Database::builder(path.as_ref())
            .open()
            .map_err(map_fjall_error)?;
        let wal = db
            .keyspace("wal", KeyspaceCreateOptions::default)
            .map_err(map_fjall_error)?;
        let primary = db
            .keyspace("primary", KeyspaceCreateOptions::default)
            .map_err(map_fjall_error)?;
        let secondary = db
            .keyspace("secondary", KeyspaceCreateOptions::default)
            .map_err(map_fjall_error)?;
        let segment_meta = db
            .keyspace("segment_meta", KeyspaceCreateOptions::default)
            .map_err(map_fjall_error)?;
        Ok(Self {
            db,
            wal,
            primary,
            secondary,
            segment_meta,
        })
    }

    fn keyspace_for_marker(&self, marker: u8) -> Result<&Keyspace, StorageError> {
        match marker {
            x if x == Cf::Wal as u8 => Ok(&self.wal),
            x if x == Cf::Primary as u8 => Ok(&self.primary),
            x if x == Cf::Secondary as u8 => Ok(&self.secondary),
            x if x == Cf::SegmentMeta as u8 => Ok(&self.segment_meta),
            _ => Err(StorageError::InvalidInput(format!(
                "unknown keyspace marker {}",
                marker
            ))),
        }
    }

    fn resolve_keyspace(&self, key: &[u8]) -> Result<&Keyspace, StorageError> {
        let marker = key.get(1).copied().ok_or_else(|| {
            StorageError::InvalidInput("key must be at least 2 bytes".to_string())
        })?;
        self.keyspace_for_marker(marker)
    }

    fn persist_journal(&self) -> Result<(), StorageError> {
        self.db
            .persist(PersistMode::Buffer)
            .map_err(map_fjall_error)
    }
}

impl FjallKv for DiskFjallKv {
    fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), StorageError> {
        self.resolve_keyspace(&key)?
            .insert(key, value)
            .map_err(map_fjall_error)?;
        self.persist_journal()
    }

    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
        let value = self
            .resolve_keyspace(key)?
            .get(key)
            .map_err(map_fjall_error)?
            .map(|v| v.to_vec());
        Ok(value)
    }

    fn delete(&mut self, key: &[u8]) -> Result<(), StorageError> {
        self.resolve_keyspace(key)?
            .remove(key.to_vec())
            .map_err(map_fjall_error)?;
        self.persist_journal()
    }

    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StorageError> {
        let mut out = Vec::new();
        for guard in self.resolve_keyspace(prefix)?.prefix(prefix) {
            let (k, v) = guard.into_inner().map_err(map_fjall_error)?;
            out.push((k.to_vec(), v.to_vec()));
        }
        Ok(out)
    }
}

pub fn open_disk_kv(path: impl AsRef<Path>) -> Result<SharedKv<DiskFjallKv>, StorageError> {
    Ok(Arc::new(Mutex::new(DiskFjallKv::open(path)?)))
}

pub fn wal_key(seq: IngestSeq) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + 1 + 8);
    key.push(KEYSPACE_VERSION);
    key.push(Cf::Wal as u8);
    key.extend_from_slice(&seq.to_be_bytes());
    key
}

pub fn segment_meta_key(segment_id: SegmentId) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + 1 + 8);
    key.push(KEYSPACE_VERSION);
    key.push(Cf::SegmentMeta as u8);
    key.extend_from_slice(&segment_id.to_be_bytes());
    key
}

fn wal_prefix() -> [u8; 2] {
    [KEYSPACE_VERSION, Cf::Wal as u8]
}

fn segment_meta_prefix() -> [u8; 2] {
    [KEYSPACE_VERSION, Cf::SegmentMeta as u8]
}

fn segment_row_prefix(segment_id: SegmentId) -> Vec<u8> {
    let mut prefix = Vec::with_capacity(1 + 1 + 8);
    prefix.push(KEYSPACE_VERSION);
    prefix.push(Cf::Primary as u8);
    prefix.extend_from_slice(&segment_id.to_be_bytes());
    prefix
}

fn segment_row_key(segment_id: SegmentId, record: &SignalRecord) -> Vec<u8> {
    let header = record.header();
    let mut key = Vec::with_capacity(1 + 1 + 8 + 8 + 8);
    key.push(KEYSPACE_VERSION);
    key.push(Cf::Primary as u8);
    key.extend_from_slice(&segment_id.to_be_bytes());
    key.extend_from_slice(&header.timestamp_ns.to_be_bytes());
    key.extend_from_slice(&header.ingest_seq.to_be_bytes());
    key
}

pub fn primary_prefix_for_day(
    tenant_id: u64,
    timestamp_ns: TimestampNs,
    signal_code: u8,
) -> Vec<u8> {
    let mut prefix = Vec::with_capacity(1 + 8 + 1 + 4);
    prefix.push(KEYSPACE_VERSION);
    prefix.extend_from_slice(&tenant_id.to_be_bytes());
    prefix.push(signal_code);
    prefix.extend_from_slice(&day_bucket(timestamp_ns).to_be_bytes());
    prefix
}

pub fn primary_key(record: &SignalRecord) -> Vec<u8> {
    let header = record.header();
    let mut key = Vec::with_capacity(1 + 8 + 1 + 4 + 8 + 8);
    key.push(KEYSPACE_VERSION);
    key.extend_from_slice(&header.tenant_id.to_be_bytes());
    key.push(signal_type_code(header.signal_type));
    key.extend_from_slice(&day_bucket(header.timestamp_ns).to_be_bytes());
    key.extend_from_slice(&header.timestamp_ns.to_be_bytes());
    key.extend_from_slice(&header.ingest_seq.to_be_bytes());
    key
}

fn posting_prefix(
    tenant_id: TenantId,
    signal_type: SignalType,
    day: u32,
    tag_key: &str,
    tag_value: &str,
) -> Vec<u8> {
    let mut key =
        Vec::with_capacity(1 + 1 + 1 + 8 + 1 + 4 + 2 + tag_key.len() + 2 + tag_value.len());
    key.push(KEYSPACE_VERSION);
    key.push(Cf::Secondary as u8);
    key.push(POSTING_MARKER);
    key.extend_from_slice(&tenant_id.to_be_bytes());
    key.push(signal_type_code(signal_type));
    key.extend_from_slice(&day.to_be_bytes());
    put_str_u16(&mut key, tag_key);
    put_str_u16(&mut key, tag_value);
    key
}

fn posting_key(
    tenant_id: TenantId,
    signal_type: SignalType,
    day: u32,
    tag_key: &str,
    tag_value: &str,
    segment_id: SegmentId,
) -> Vec<u8> {
    let mut key = posting_prefix(tenant_id, signal_type, day, tag_key, tag_value);
    key.extend_from_slice(&segment_id.to_be_bytes());
    key
}

fn reverse_prefix(segment_id: SegmentId) -> Vec<u8> {
    let mut prefix = Vec::with_capacity(1 + 1 + 1 + 8);
    prefix.push(KEYSPACE_VERSION);
    prefix.push(Cf::Secondary as u8);
    prefix.push(REVERSE_MARKER);
    prefix.extend_from_slice(&segment_id.to_be_bytes());
    prefix
}

fn reverse_key(
    tenant_id: TenantId,
    signal_type: SignalType,
    day: u32,
    tag_key: &str,
    tag_value: &str,
    segment_id: SegmentId,
) -> Vec<u8> {
    let mut key = reverse_prefix(segment_id);
    key.extend_from_slice(&tenant_id.to_be_bytes());
    key.push(signal_type_code(signal_type));
    key.extend_from_slice(&day.to_be_bytes());
    put_str_u16(&mut key, tag_key);
    put_str_u16(&mut key, tag_value);
    key
}

fn parse_reverse_to_posting_key(key: &[u8]) -> Result<Vec<u8>, StorageError> {
    let mut cursor = Cursor::new(key);
    let version = cursor.read_u8()?;
    if version != KEYSPACE_VERSION {
        return Err(StorageError::Corruption(
            "unexpected keyspace version".to_string(),
        ));
    }
    let cf = cursor.read_u8()?;
    if cf != Cf::Secondary as u8 {
        return Err(StorageError::Corruption(
            "unexpected column family".to_string(),
        ));
    }
    let marker = cursor.read_u8()?;
    if marker != REVERSE_MARKER {
        return Err(StorageError::Corruption(
            "unexpected reverse marker".to_string(),
        ));
    }

    let segment_id = cursor.read_u64()?;
    let tenant_id = cursor.read_u64()?;
    let signal_type = decode_signal_type(cursor.read_u8()?)?;
    let day = cursor.read_u32()?;
    let tag_key = cursor.read_str_u16()?;
    let tag_value = cursor.read_str_u16()?;
    if !cursor.eof() {
        return Err(StorageError::Corruption(
            "reverse key has trailing bytes".to_string(),
        ));
    }

    Ok(posting_key(
        tenant_id,
        signal_type,
        day,
        &tag_key,
        &tag_value,
        segment_id,
    ))
}

#[derive(Debug)]
pub struct FjallWalStore<K: FjallKv> {
    kv: SharedKv<K>,
    last_seq: IngestSeq,
}

impl<K: FjallKv> FjallWalStore<K> {
    pub fn new(kv: SharedKv<K>) -> Result<Self, StorageError> {
        let lock = lock_kv(&kv)?;
        let mut last_seq = 0;
        for (key, _) in lock.scan_prefix(&wal_prefix())? {
            if key.len() == 10 {
                let mut arr = [0u8; 8];
                arr.copy_from_slice(&key[2..10]);
                last_seq = last_seq.max(u64::from_be_bytes(arr));
            }
        }
        drop(lock);
        Ok(Self { kv, last_seq })
    }
}

impl<K: FjallKv> Wal for FjallWalStore<K> {
    fn append(&mut self, batch: &[SignalRecord]) -> Result<IngestSeq, StorageError> {
        if batch.is_empty() {
            return Ok(self.last_seq);
        }

        let mut expected_seq = self.last_seq.saturating_add(1);
        let mut kv = lock_kv(&self.kv)?;
        for record in batch {
            let seq = record.header().ingest_seq;
            if seq != expected_seq {
                return Err(StorageError::InvalidInput(format!(
                    "wal sequence is not continuous: expected {}, got {}",
                    expected_seq, seq
                )));
            }
            kv.put(wal_key(seq), encode_signal_record(record))?;
            expected_seq += 1;
        }
        self.last_seq = expected_seq.saturating_sub(1);
        Ok(self.last_seq)
    }

    fn replay_from(&self, from: IngestSeq) -> Result<Vec<SignalRecord>, StorageError> {
        let kv = lock_kv(&self.kv)?;
        let mut records = Vec::new();
        for (key, value) in kv.scan_prefix(&wal_prefix())? {
            if key.len() != 10 {
                continue;
            }
            let mut arr = [0u8; 8];
            arr.copy_from_slice(&key[2..10]);
            let seq = u64::from_be_bytes(arr);
            if seq > from {
                records.push((seq, decode_signal_record(&value)?));
            }
        }
        records.sort_by_key(|(seq, _)| *seq);
        Ok(records.into_iter().map(|(_, record)| record).collect())
    }
}

#[derive(Debug)]
pub struct FjallSegmentStore<K: FjallKv> {
    kv: SharedKv<K>,
}

impl<K: FjallKv> FjallSegmentStore<K> {
    pub fn new(kv: SharedKv<K>) -> Self {
        Self { kv }
    }
}

impl<K: FjallKv> SegmentStore for FjallSegmentStore<K> {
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

        let tenant = batch[0].header().tenant_id;
        let signal_type = batch[0].header().signal_type;
        let mut min_ts = batch[0].header().timestamp_ns;
        let mut max_ts = batch[0].header().timestamp_ns;

        let mut sorted = batch.to_vec();
        sorted.sort_by_key(|record| (record.header().timestamp_ns, record.header().ingest_seq));
        for row in &sorted {
            if row.header().tenant_id != tenant || row.header().signal_type != signal_type {
                return Err(StorageError::InvalidInput(
                    "all records in a segment must share tenant and signal type".to_string(),
                ));
            }
            min_ts = min_ts.min(row.header().timestamp_ns);
            max_ts = max_ts.max(row.header().timestamp_ns);
        }

        let meta = SegmentMeta {
            segment_id,
            tenant_id: tenant,
            signal_type,
            min_ts_ns: min_ts,
            max_ts_ns: max_ts,
            row_count: sorted.len() as u64,
        };
        let mut kv = lock_kv(&self.kv)?;
        if kv.get(&segment_meta_key(segment_id))?.is_some() {
            return Err(StorageError::InvalidInput(format!(
                "segment {} already exists",
                segment_id
            )));
        }
        for row in &sorted {
            kv.put(segment_row_key(segment_id, row), encode_signal_record(row))?;
        }
        kv.put(segment_meta_key(segment_id), encode_segment_meta(&meta))?;
        Ok(meta)
    }

    fn load_segment(&self, segment_id: SegmentId) -> Result<Vec<SignalRecord>, StorageError> {
        let kv = lock_kv(&self.kv)?;
        let rows = kv
            .scan_prefix(&segment_row_prefix(segment_id))?
            .into_iter()
            .map(|(_, value)| decode_signal_record(&value))
            .collect::<Result<Vec<_>, _>>()?;
        if rows.is_empty() {
            return Err(StorageError::NotFound(format!(
                "segment {} not found",
                segment_id
            )));
        }
        Ok(rows)
    }

    fn list_segments(
        &self,
        tenant_id: TenantId,
        signal_type: SignalType,
        range: TimeRange,
    ) -> Result<Vec<SegmentMeta>, StorageError> {
        let kv = lock_kv(&self.kv)?;
        let mut metas = Vec::new();
        for (_, value) in kv.scan_prefix(&segment_meta_prefix())? {
            let meta = decode_segment_meta(&value)?;
            if meta.tenant_id == tenant_id
                && meta.signal_type == signal_type
                && ranges_overlap(range, meta.min_ts_ns, meta.max_ts_ns)
            {
                metas.push(meta);
            }
        }
        metas.sort_by_key(|meta| (meta.min_ts_ns, meta.segment_id));
        Ok(metas)
    }

    fn delete_segment(&mut self, segment_id: SegmentId) -> Result<(), StorageError> {
        let mut kv = lock_kv(&self.kv)?;
        let row_keys = kv
            .scan_prefix(&segment_row_prefix(segment_id))?
            .into_iter()
            .map(|(key, _)| key)
            .collect::<Vec<_>>();
        if row_keys.is_empty() && kv.get(&segment_meta_key(segment_id))?.is_none() {
            return Err(StorageError::NotFound(format!(
                "segment {} not found",
                segment_id
            )));
        }
        for key in row_keys {
            kv.delete(&key)?;
        }
        kv.delete(&segment_meta_key(segment_id))?;
        Ok(())
    }
}

#[derive(Debug)]
pub struct FjallIndexStore<K: FjallKv> {
    kv: SharedKv<K>,
}

impl<K: FjallKv> FjallIndexStore<K> {
    pub fn new(kv: SharedKv<K>) -> Self {
        Self { kv }
    }
}

impl<K: FjallKv> IndexStore for FjallIndexStore<K> {
    fn upsert_segment_index(&mut self, meta: &SegmentMeta) -> Result<(), StorageError> {
        let mut kv = lock_kv(&self.kv)?;
        kv.put(segment_meta_key(meta.segment_id), encode_segment_meta(meta))?;
        Ok(())
    }

    fn index_segment_rows(
        &mut self,
        segment_id: SegmentId,
        rows: &[SignalRecord],
    ) -> Result<(), StorageError> {
        self.clear_segment_postings(segment_id)?;
        if rows.is_empty() {
            return Ok(());
        }

        let mut unique_postings = HashSet::new();
        for row in rows {
            let header = row.header();
            let bucket = day_bucket(header.timestamp_ns);
            for (tag_key, tag_value) in row.index_tags() {
                unique_postings.insert((
                    header.tenant_id,
                    header.signal_type,
                    bucket,
                    tag_key,
                    tag_value,
                ));
            }
        }

        let mut kv = lock_kv(&self.kv)?;
        for (tenant_id, signal_type, day, tag_key, tag_value) in unique_postings {
            kv.put(
                posting_key(
                    tenant_id,
                    signal_type,
                    day,
                    &tag_key,
                    &tag_value,
                    segment_id,
                ),
                Vec::new(),
            )?;
            kv.put(
                reverse_key(
                    tenant_id,
                    signal_type,
                    day,
                    &tag_key,
                    &tag_value,
                    segment_id,
                ),
                Vec::new(),
            )?;
        }
        Ok(())
    }

    fn find_candidate_segments(
        &self,
        predicate: &QueryPredicate,
    ) -> Result<Vec<SegmentId>, StorageError> {
        let metas = self.list_segment_meta()?;
        let base = metas
            .into_iter()
            .filter(|meta| {
                meta.tenant_id == predicate.tenant_id
                    && meta.signal_type == predicate.signal_type
                    && ranges_overlap(predicate.time_range, meta.min_ts_ns, meta.max_ts_ns)
            })
            .map(|meta| meta.segment_id)
            .collect::<HashSet<_>>();

        if predicate.exact_tags.is_empty() {
            let mut ids = base.into_iter().collect::<Vec<_>>();
            ids.sort_unstable();
            return Ok(ids);
        }

        let buckets = day_buckets_inclusive(predicate.time_range);
        let kv = lock_kv(&self.kv)?;
        let mut matched: Option<HashSet<SegmentId>> = None;
        for (tag_key, tag_value) in &predicate.exact_tags {
            let mut union = HashSet::new();
            for bucket in &buckets {
                let prefix = posting_prefix(
                    predicate.tenant_id,
                    predicate.signal_type,
                    *bucket,
                    tag_key,
                    tag_value,
                );
                for (key, _) in kv.scan_prefix(&prefix)? {
                    if key.len() >= 8 {
                        let mut arr = [0u8; 8];
                        arr.copy_from_slice(&key[key.len() - 8..]);
                        union.insert(u64::from_be_bytes(arr));
                    }
                }
            }
            if union.is_empty() {
                return Ok(Vec::new());
            }
            matched = Some(match matched {
                None => union,
                Some(existing) => existing.intersection(&union).copied().collect(),
            });
            if matched.as_ref().is_some_and(HashSet::is_empty) {
                return Ok(Vec::new());
            }
        }

        let mut out = base
            .intersection(&matched.unwrap_or_default())
            .copied()
            .collect::<Vec<_>>();
        out.sort_unstable();
        Ok(out)
    }

    fn list_segment_meta(&self) -> Result<Vec<SegmentMeta>, StorageError> {
        let kv = lock_kv(&self.kv)?;
        kv.scan_prefix(&segment_meta_prefix())?
            .into_iter()
            .map(|(_, value)| decode_segment_meta(&value))
            .collect()
    }

    fn delete_segment_index(&mut self, segment_id: SegmentId) -> Result<(), StorageError> {
        self.clear_segment_postings(segment_id)?;
        let mut kv = lock_kv(&self.kv)?;
        kv.delete(&segment_meta_key(segment_id))?;
        Ok(())
    }
}

impl<K: FjallKv> FjallIndexStore<K> {
    fn clear_segment_postings(&mut self, segment_id: SegmentId) -> Result<(), StorageError> {
        let mut kv = lock_kv(&self.kv)?;
        let reverse_keys = kv
            .scan_prefix(&reverse_prefix(segment_id))?
            .into_iter()
            .map(|(key, _)| key)
            .collect::<Vec<_>>();
        for reverse in reverse_keys {
            let posting = parse_reverse_to_posting_key(&reverse)?;
            kv.delete(&posting)?;
            kv.delete(&reverse)?;
        }
        Ok(())
    }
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

fn map_fjall_error(err: fjall::Error) -> StorageError {
    StorageError::Unavailable(format!("fjall error: {err}"))
}

fn lock_kv<K: FjallKv>(kv: &SharedKv<K>) -> Result<MutexGuard<'_, K>, StorageError> {
    kv.lock()
        .map_err(|_| StorageError::Unavailable("fjall kv mutex poisoned".to_string()))
}

fn put_u8(buf: &mut Vec<u8>, value: u8) {
    buf.push(value);
}

fn put_u16(buf: &mut Vec<u8>, value: u16) {
    buf.extend_from_slice(&value.to_be_bytes());
}

fn put_u32(buf: &mut Vec<u8>, value: u32) {
    buf.extend_from_slice(&value.to_be_bytes());
}

fn put_u64(buf: &mut Vec<u8>, value: u64) {
    buf.extend_from_slice(&value.to_be_bytes());
}

fn put_i64(buf: &mut Vec<u8>, value: i64) {
    buf.extend_from_slice(&value.to_be_bytes());
}

fn put_f64(buf: &mut Vec<u8>, value: f64) {
    buf.extend_from_slice(&value.to_bits().to_be_bytes());
}

fn put_str_u16(buf: &mut Vec<u8>, value: &str) {
    let bytes = value.as_bytes();
    let len = bytes.len().min(u16::MAX as usize) as u16;
    put_u16(buf, len);
    buf.extend_from_slice(&bytes[..len as usize]);
}

fn put_string(buf: &mut Vec<u8>, value: &str) {
    let bytes = value.as_bytes();
    put_u32(buf, bytes.len() as u32);
    buf.extend_from_slice(bytes);
}

fn put_bytes(buf: &mut Vec<u8>, value: &[u8]) {
    put_u32(buf, value.len() as u32);
    buf.extend_from_slice(value);
}

fn put_opt_fixed<const N: usize>(buf: &mut Vec<u8>, value: Option<[u8; N]>) {
    match value {
        Some(bytes) => {
            put_u8(buf, 1);
            buf.extend_from_slice(&bytes);
        }
        None => put_u8(buf, 0),
    }
}

fn put_map(buf: &mut Vec<u8>, map: &BTreeMap<String, String>) {
    put_u32(buf, map.len() as u32);
    for (k, v) in map {
        put_string(buf, k);
        put_string(buf, v);
    }
}

fn encode_header(buf: &mut Vec<u8>, header: &UnifiedHeader) {
    put_u64(buf, header.tenant_id);
    put_u8(buf, signal_type_code(header.signal_type));
    put_u64(buf, header.timestamp_ns);
    put_u64(buf, header.resource_fingerprint);
    put_u64(buf, header.attributes_fingerprint);
    put_u64(buf, header.ingest_seq);
}

fn encode_signal_record(record: &SignalRecord) -> Vec<u8> {
    let mut buf = Vec::new();
    match record {
        SignalRecord::Log(log) => {
            put_u8(&mut buf, 1);
            encode_header(&mut buf, &log.header);
            put_string(&mut buf, &log.service);
            put_string(&mut buf, &log.severity);
            put_bytes(&mut buf, &log.body);
            put_opt_fixed(&mut buf, log.trace_id);
            put_opt_fixed(&mut buf, log.span_id);
            put_map(&mut buf, &log.attributes);
        }
        SignalRecord::Trace(span) => {
            put_u8(&mut buf, 2);
            encode_header(&mut buf, &span.header);
            buf.extend_from_slice(&span.trace_id);
            buf.extend_from_slice(&span.span_id);
            put_opt_fixed(&mut buf, span.parent_span_id);
            put_string(&mut buf, &span.service);
            put_string(&mut buf, &span.operation);
            put_u64(&mut buf, span.duration_ns);
            put_string(&mut buf, &span.status);
            put_map(&mut buf, &span.attributes);
        }
        SignalRecord::Metric(metric) => {
            put_u8(&mut buf, 3);
            encode_header(&mut buf, &metric.header);
            put_string(&mut buf, &metric.metric_name);
            put_u8(
                &mut buf,
                match metric.metric_type {
                    MetricType::Counter => 1,
                    MetricType::Gauge => 2,
                    MetricType::Histogram => 3,
                    MetricType::Summary => 4,
                },
            );
            match metric.value {
                MetricValue::Int(v) => {
                    put_u8(&mut buf, 1);
                    put_i64(&mut buf, v);
                }
                MetricValue::Float(v) => {
                    put_u8(&mut buf, 2);
                    put_f64(&mut buf, v);
                }
            }
            put_map(&mut buf, &metric.labels);
        }
    }
    buf
}

fn decode_signal_record(input: &[u8]) -> Result<SignalRecord, StorageError> {
    let mut cursor = Cursor::new(input);
    let kind = cursor.read_u8()?;
    let header = decode_header(&mut cursor)?;
    let record = match kind {
        1 => SignalRecord::Log(LogRecord {
            header,
            service: cursor.read_string()?,
            severity: cursor.read_string()?,
            body: cursor.read_bytes()?,
            trace_id: cursor.read_opt_fixed::<16>()?,
            span_id: cursor.read_opt_fixed::<8>()?,
            attributes: cursor.read_map()?,
        }),
        2 => SignalRecord::Trace(SpanRecord {
            header,
            trace_id: cursor.read_fixed::<16>()?,
            span_id: cursor.read_fixed::<8>()?,
            parent_span_id: cursor.read_opt_fixed::<8>()?,
            service: cursor.read_string()?,
            operation: cursor.read_string()?,
            duration_ns: cursor.read_u64()?,
            status: cursor.read_string()?,
            attributes: cursor.read_map()?,
        }),
        3 => SignalRecord::Metric(MetricRecord {
            header,
            metric_name: cursor.read_string()?,
            metric_type: match cursor.read_u8()? {
                1 => MetricType::Counter,
                2 => MetricType::Gauge,
                3 => MetricType::Histogram,
                4 => MetricType::Summary,
                v => {
                    return Err(StorageError::Corruption(format!(
                        "invalid metric type code {}",
                        v
                    )));
                }
            },
            value: match cursor.read_u8()? {
                1 => MetricValue::Int(cursor.read_i64()?),
                2 => MetricValue::Float(cursor.read_f64()?),
                v => {
                    return Err(StorageError::Corruption(format!(
                        "invalid metric value code {}",
                        v
                    )));
                }
            },
            labels: cursor.read_map()?,
        }),
        other => {
            return Err(StorageError::Corruption(format!(
                "invalid signal record kind {}",
                other
            )));
        }
    };
    if !cursor.eof() {
        return Err(StorageError::Corruption(
            "trailing bytes in encoded signal record".to_string(),
        ));
    }
    Ok(record)
}

fn encode_segment_meta(meta: &SegmentMeta) -> Vec<u8> {
    let mut buf = Vec::with_capacity(8 + 8 + 1 + 8 + 8 + 8);
    put_u64(&mut buf, meta.segment_id);
    put_u64(&mut buf, meta.tenant_id);
    put_u8(&mut buf, signal_type_code(meta.signal_type));
    put_u64(&mut buf, meta.min_ts_ns);
    put_u64(&mut buf, meta.max_ts_ns);
    put_u64(&mut buf, meta.row_count);
    buf
}

fn decode_segment_meta(input: &[u8]) -> Result<SegmentMeta, StorageError> {
    let mut cursor = Cursor::new(input);
    let meta = SegmentMeta {
        segment_id: cursor.read_u64()?,
        tenant_id: cursor.read_u64()?,
        signal_type: decode_signal_type(cursor.read_u8()?)?,
        min_ts_ns: cursor.read_u64()?,
        max_ts_ns: cursor.read_u64()?,
        row_count: cursor.read_u64()?,
    };
    if !cursor.eof() {
        return Err(StorageError::Corruption(
            "trailing bytes in segment meta".to_string(),
        ));
    }
    Ok(meta)
}

fn decode_signal_type(code: u8) -> Result<SignalType, StorageError> {
    match code {
        1 => Ok(SignalType::Log),
        2 => Ok(SignalType::Trace),
        3 => Ok(SignalType::Metric),
        _ => Err(StorageError::Corruption(format!(
            "invalid signal type code {}",
            code
        ))),
    }
}

fn decode_header(cursor: &mut Cursor<'_>) -> Result<UnifiedHeader, StorageError> {
    Ok(UnifiedHeader {
        tenant_id: cursor.read_u64()?,
        signal_type: decode_signal_type(cursor.read_u8()?)?,
        timestamp_ns: cursor.read_u64()?,
        resource_fingerprint: cursor.read_u64()?,
        attributes_fingerprint: cursor.read_u64()?,
        ingest_seq: cursor.read_u64()?,
    })
}

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn eof(&self) -> bool {
        self.pos == self.bytes.len()
    }

    fn read_exact(&mut self, n: usize) -> Result<&'a [u8], StorageError> {
        let end = self.pos.saturating_add(n);
        if end > self.bytes.len() {
            return Err(StorageError::Corruption(
                "unexpected end of encoded bytes".to_string(),
            ));
        }
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn read_u8(&mut self) -> Result<u8, StorageError> {
        Ok(self.read_exact(1)?[0])
    }

    fn read_u16(&mut self) -> Result<u16, StorageError> {
        let mut arr = [0u8; 2];
        arr.copy_from_slice(self.read_exact(2)?);
        Ok(u16::from_be_bytes(arr))
    }

    fn read_u32(&mut self) -> Result<u32, StorageError> {
        let mut arr = [0u8; 4];
        arr.copy_from_slice(self.read_exact(4)?);
        Ok(u32::from_be_bytes(arr))
    }

    fn read_u64(&mut self) -> Result<u64, StorageError> {
        let mut arr = [0u8; 8];
        arr.copy_from_slice(self.read_exact(8)?);
        Ok(u64::from_be_bytes(arr))
    }

    fn read_i64(&mut self) -> Result<i64, StorageError> {
        let mut arr = [0u8; 8];
        arr.copy_from_slice(self.read_exact(8)?);
        Ok(i64::from_be_bytes(arr))
    }

    fn read_f64(&mut self) -> Result<f64, StorageError> {
        let mut arr = [0u8; 8];
        arr.copy_from_slice(self.read_exact(8)?);
        Ok(f64::from_bits(u64::from_be_bytes(arr)))
    }

    fn read_string(&mut self) -> Result<String, StorageError> {
        let len = self.read_u32()? as usize;
        let bytes = self.read_exact(len)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| StorageError::Corruption("invalid utf-8 string".to_string()))
    }

    fn read_str_u16(&mut self) -> Result<String, StorageError> {
        let len = self.read_u16()? as usize;
        let bytes = self.read_exact(len)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| StorageError::Corruption("invalid utf-8 string".to_string()))
    }

    fn read_bytes(&mut self) -> Result<Vec<u8>, StorageError> {
        let len = self.read_u32()? as usize;
        Ok(self.read_exact(len)?.to_vec())
    }

    fn read_fixed<const N: usize>(&mut self) -> Result<[u8; N], StorageError> {
        let bytes = self.read_exact(N)?;
        let mut out = [0u8; N];
        out.copy_from_slice(bytes);
        Ok(out)
    }

    fn read_opt_fixed<const N: usize>(&mut self) -> Result<Option<[u8; N]>, StorageError> {
        match self.read_u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.read_fixed::<N>()?)),
            v => Err(StorageError::Corruption(format!(
                "invalid optional fixed marker {}",
                v
            ))),
        }
    }

    fn read_map(&mut self) -> Result<BTreeMap<String, String>, StorageError> {
        let len = self.read_u32()? as usize;
        let mut map = BTreeMap::new();
        for _ in 0..len {
            let k = self.read_string()?;
            let v = self.read_string()?;
            map.insert(k, v);
        }
        Ok(map)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    use crate::architecture::{
        IndexStore, LogRecord, SegmentStore, SignalRecord, SignalType, TimeRange, UnifiedHeader,
        Wal,
    };
    use crate::storage::key_codec::signal_type_code;

    use super::{
        FjallIndexStore, FjallSegmentStore, FjallWalStore, open_disk_kv, primary_key,
        primary_prefix_for_day, wal_key,
    };

    fn temp_db_path(prefix: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let pid = std::process::id();
        std::env::temp_dir().join(format!("cabin-fjall-{prefix}-{pid}-{nanos}"))
    }

    fn mk(ts: u64, seq: u64) -> SignalRecord {
        SignalRecord::Log(LogRecord {
            header: UnifiedHeader {
                tenant_id: 1,
                signal_type: SignalType::Log,
                timestamp_ns: ts,
                resource_fingerprint: 1,
                attributes_fingerprint: 1,
                ingest_seq: seq,
            },
            service: "api".to_string(),
            severity: "INFO".to_string(),
            body: b"x".to_vec(),
            trace_id: None,
            span_id: None,
            attributes: BTreeMap::new(),
        })
    }

    #[test]
    fn wal_key_is_ordered_by_ingest_seq() {
        assert!(wal_key(1) < wal_key(2));
        assert!(wal_key(99) < wal_key(100));
    }

    #[test]
    fn primary_prefix_matches_primary_key_header_prefix() {
        let record = mk(2_000_000_000, 1);
        let code = signal_type_code(SignalType::Log);
        let prefix = primary_prefix_for_day(1, 2_000_000_000, code);
        let key = primary_key(&record);
        assert!(key.starts_with(&prefix));
    }

    #[test]
    fn fjall_stores_can_roundtrip_segment_and_index() {
        let db_path = temp_db_path("roundtrip");
        let kv = open_disk_kv(&db_path).expect("open disk kv");
        let mut segments = FjallSegmentStore::new(kv.clone());
        let mut index = FjallIndexStore::new(kv.clone());
        let mut wal = FjallWalStore::new(kv.clone()).expect("create wal");

        let rows = vec![mk(10, 1), mk(11, 2)];
        wal.append(&rows).expect("wal append");
        let meta = segments.flush_batch(7, &rows).expect("flush");
        index.upsert_segment_index(&meta).expect("upsert meta");
        index.index_segment_rows(7, &rows).expect("index rows");

        let listed = segments
            .list_segments(
                1,
                SignalType::Log,
                TimeRange {
                    start_ns: 0,
                    end_ns: 1000,
                },
            )
            .expect("list");
        assert_eq!(listed.len(), 1);

        let replayed = wal.replay_from(0).expect("replay");
        assert_eq!(replayed.len(), 2);

        index.delete_segment_index(7).expect("delete index");
        segments.delete_segment(7).expect("delete segment");
        let _ = std::fs::remove_dir_all(db_path);
    }
}
