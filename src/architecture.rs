use std::collections::BTreeMap;

pub type TenantId = u64;
pub type TimestampNs = u64;
pub type IngestSeq = u64;
pub type Fingerprint = u64;
pub type SegmentId = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SignalType {
    Log,
    Trace,
    Metric,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnifiedHeader {
    pub tenant_id: TenantId,
    pub signal_type: SignalType,
    pub timestamp_ns: TimestampNs,
    pub resource_fingerprint: Fingerprint,
    pub attributes_fingerprint: Fingerprint,
    pub ingest_seq: IngestSeq,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogRecord {
    pub header: UnifiedHeader,
    pub service: String,
    pub severity: String,
    pub body: Vec<u8>,
    pub trace_id: Option<[u8; 16]>,
    pub span_id: Option<[u8; 8]>,
    pub attributes: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpanRecord {
    pub header: UnifiedHeader,
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub parent_span_id: Option<[u8; 8]>,
    pub service: String,
    pub operation: String,
    pub duration_ns: u64,
    pub status: String,
    pub attributes: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetricRecord {
    pub header: UnifiedHeader,
    pub metric_name: String,
    pub metric_type: MetricType,
    pub value: MetricValue,
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricType {
    Counter,
    Gauge,
    Histogram,
    Summary,
}

#[derive(Debug, Clone, PartialEq)]
pub enum MetricValue {
    Int(i64),
    Float(f64),
}

#[derive(Debug, Clone, PartialEq)]
pub enum SignalRecord {
    Log(LogRecord),
    Trace(SpanRecord),
    Metric(MetricRecord),
}

impl SignalRecord {
    pub fn header(&self) -> &UnifiedHeader {
        match self {
            SignalRecord::Log(log) => &log.header,
            SignalRecord::Trace(span) => &span.header,
            SignalRecord::Metric(metric) => &metric.header,
        }
    }

    pub fn header_mut(&mut self) -> &mut UnifiedHeader {
        match self {
            SignalRecord::Log(log) => &mut log.header,
            SignalRecord::Trace(span) => &mut span.header,
            SignalRecord::Metric(metric) => &mut metric.header,
        }
    }

    pub fn tag_value(&self, key: &str) -> Option<String> {
        match self {
            SignalRecord::Log(log) => match key {
                "service" => Some(log.service.clone()),
                "severity" => Some(log.severity.clone()),
                "trace_id" => log.trace_id.map(hex_16),
                "span_id" => log.span_id.map(hex_8),
                _ => log.attributes.get(key).cloned(),
            },
            SignalRecord::Trace(span) => match key {
                "service" => Some(span.service.clone()),
                "operation" => Some(span.operation.clone()),
                "status" => Some(span.status.clone()),
                "trace_id" => Some(hex_16(span.trace_id)),
                "span_id" => Some(hex_8(span.span_id)),
                "parent_span_id" => span.parent_span_id.map(hex_8),
                _ => span.attributes.get(key).cloned(),
            },
            SignalRecord::Metric(metric) => match key {
                "metric_name" => Some(metric.metric_name.clone()),
                _ => metric.labels.get(key).cloned(),
            },
        }
    }

    pub fn index_tags(&self) -> Vec<(String, String)> {
        let mut tags = Vec::new();
        match self {
            SignalRecord::Log(log) => {
                tags.push(("service".to_string(), log.service.clone()));
                tags.push(("severity".to_string(), log.severity.clone()));
                if let Some(trace_id) = log.trace_id {
                    tags.push(("trace_id".to_string(), hex_16(trace_id)));
                }
                if let Some(span_id) = log.span_id {
                    tags.push(("span_id".to_string(), hex_8(span_id)));
                }
                for (k, v) in &log.attributes {
                    tags.push((k.clone(), v.clone()));
                }
            }
            SignalRecord::Trace(span) => {
                tags.push(("service".to_string(), span.service.clone()));
                tags.push(("operation".to_string(), span.operation.clone()));
                tags.push(("status".to_string(), span.status.clone()));
                tags.push(("trace_id".to_string(), hex_16(span.trace_id)));
                tags.push(("span_id".to_string(), hex_8(span.span_id)));
                if let Some(parent_span_id) = span.parent_span_id {
                    tags.push(("parent_span_id".to_string(), hex_8(parent_span_id)));
                }
                for (k, v) in &span.attributes {
                    tags.push((k.clone(), v.clone()));
                }
            }
            SignalRecord::Metric(metric) => {
                tags.push(("metric_name".to_string(), metric.metric_name.clone()));
                for (k, v) in &metric.labels {
                    tags.push((k.clone(), v.clone()));
                }
            }
        }
        tags
    }
}

fn hex_16(input: [u8; 16]) -> String {
    to_hex(&input)
}

fn hex_8(input: [u8; 8]) -> String {
    to_hex(&input)
}

fn to_hex(input: &[u8]) -> String {
    let mut out = String::with_capacity(input.len() * 2);
    for byte in input {
        let _ = std::fmt::Write::write_fmt(&mut out, format_args!("{:02x}", byte));
    }
    out
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StorageError {
    Unavailable(String),
    Corruption(String),
    InvalidInput(String),
    NotFound(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentMeta {
    pub segment_id: SegmentId,
    pub tenant_id: TenantId,
    pub signal_type: SignalType,
    pub min_ts_ns: TimestampNs,
    pub max_ts_ns: TimestampNs,
    pub row_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryPredicate {
    pub tenant_id: TenantId,
    pub signal_type: SignalType,
    pub time_range: TimeRange,
    pub exact_tags: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeRange {
    pub start_ns: TimestampNs,
    pub end_ns: TimestampNs,
}

pub trait Wal {
    fn append(&mut self, batch: &[SignalRecord]) -> Result<IngestSeq, StorageError>;
    fn replay_from(&self, from: IngestSeq) -> Result<Vec<SignalRecord>, StorageError>;
}

pub trait SegmentStore {
    fn flush_batch(
        &mut self,
        segment_id: SegmentId,
        batch: &[SignalRecord],
    ) -> Result<SegmentMeta, StorageError>;
    fn load_segment(&self, segment_id: SegmentId) -> Result<Vec<SignalRecord>, StorageError>;
    fn list_segments(
        &self,
        tenant_id: TenantId,
        signal_type: SignalType,
        range: TimeRange,
    ) -> Result<Vec<SegmentMeta>, StorageError>;
    fn delete_segment(&mut self, segment_id: SegmentId) -> Result<(), StorageError>;
}

pub trait IndexStore {
    fn upsert_segment_index(&mut self, meta: &SegmentMeta) -> Result<(), StorageError>;
    fn index_segment_rows(
        &mut self,
        segment_id: SegmentId,
        rows: &[SignalRecord],
    ) -> Result<(), StorageError>;
    fn find_candidate_segments(
        &self,
        predicate: &QueryPredicate,
    ) -> Result<Vec<SegmentId>, StorageError>;
    fn list_segment_meta(&self) -> Result<Vec<SegmentMeta>, StorageError>;
    fn delete_segment_index(&mut self, segment_id: SegmentId) -> Result<(), StorageError>;
}

pub trait StorageEngine {
    fn write_batch(&mut self, batch: &[SignalRecord]) -> Result<IngestSeq, StorageError>;
    fn query(&self, predicate: &QueryPredicate) -> Result<Vec<SignalRecord>, StorageError>;
    fn compact(&mut self) -> Result<(), StorageError>;
    fn enforce_ttl(&mut self, now_ns: TimestampNs) -> Result<(), StorageError>;
}

pub trait QueryExecutor {
    fn execute(
        &self,
        predicate: &QueryPredicate,
        limit: usize,
    ) -> Result<Vec<SignalRecord>, StorageError>;
}
