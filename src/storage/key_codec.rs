use crate::architecture::{SignalRecord, SignalType, TimestampNs};

const KEY_VERSION: u8 = 1;
const NS_PER_DAY: TimestampNs = 24 * 60 * 60 * 1_000_000_000;

pub fn day_bucket(timestamp_ns: TimestampNs) -> u32 {
    let days = timestamp_ns / NS_PER_DAY;
    days.min(u32::MAX as u64) as u32
}

pub fn encode_primary_key(record: &SignalRecord) -> Vec<u8> {
    let header = record.header();
    let mut key = Vec::with_capacity(1 + 8 + 1 + 4 + 8 + 8);
    key.push(KEY_VERSION);
    key.extend_from_slice(&header.tenant_id.to_be_bytes());
    key.push(signal_type_code(header.signal_type));
    key.extend_from_slice(&day_bucket(header.timestamp_ns).to_be_bytes());
    key.extend_from_slice(&header.timestamp_ns.to_be_bytes());
    key.extend_from_slice(&header.ingest_seq.to_be_bytes());
    key
}

pub fn signal_type_code(signal_type: SignalType) -> u8 {
    match signal_type {
        SignalType::Log => 1,
        SignalType::Trace => 2,
        SignalType::Metric => 3,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::architecture::{LogRecord, SignalRecord, SignalType, UnifiedHeader};

    use super::encode_primary_key;

    fn log_with(ts: u64, seq: u64) -> SignalRecord {
        SignalRecord::Log(LogRecord {
            header: UnifiedHeader {
                tenant_id: 7,
                signal_type: SignalType::Log,
                timestamp_ns: ts,
                resource_fingerprint: 1,
                attributes_fingerprint: 2,
                ingest_seq: seq,
            },
            service: "api".to_string(),
            severity: "INFO".to_string(),
            body: b"hello".to_vec(),
            trace_id: None,
            span_id: None,
            attributes: BTreeMap::new(),
        })
    }

    #[test]
    fn primary_key_is_lexicographically_ordered_by_timestamp_then_seq() {
        let a = encode_primary_key(&log_with(10, 1));
        let b = encode_primary_key(&log_with(10, 2));
        let c = encode_primary_key(&log_with(11, 1));
        assert!(a < b);
        assert!(b < c);
    }
}
