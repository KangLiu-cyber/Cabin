use crate::architecture::{QueryPredicate, SignalRecord, TimeRange, TimestampNs};

pub fn ranges_overlap(range: TimeRange, min_ts_ns: TimestampNs, max_ts_ns: TimestampNs) -> bool {
    range.start_ns <= max_ts_ns && min_ts_ns <= range.end_ns
}

pub fn matches_predicate(record: &SignalRecord, predicate: &QueryPredicate) -> bool {
    let header = record.header();
    if header.tenant_id != predicate.tenant_id {
        return false;
    }
    if header.signal_type != predicate.signal_type {
        return false;
    }
    if header.timestamp_ns < predicate.time_range.start_ns
        || header.timestamp_ns > predicate.time_range.end_ns
    {
        return false;
    }

    predicate
        .exact_tags
        .iter()
        .all(|(k, v)| record.tag_value(k).is_some_and(|actual| actual == *v))
}
