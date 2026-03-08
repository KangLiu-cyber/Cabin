#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EngineStats {
    pub write_batches_total: u64,
    pub ingested_rows_total: u64,
    pub rejected_batches_total: u64,

    pub query_requests_total: u64,
    pub query_rows_scanned_total: u64,
    pub query_rows_returned_total: u64,

    pub flush_runs_total: u64,
    pub flushed_rows_total: u64,

    pub compaction_runs_total: u64,
    pub compacted_segments_total: u64,
    pub compacted_rows_total: u64,

    pub ttl_runs_total: u64,
    pub ttl_segments_deleted_total: u64,
    pub ttl_rows_deleted_total: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricKind {
    Counter,
    Gauge,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricLine {
    pub name: &'static str,
    pub kind: MetricKind,
    pub value: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EngineStatsSnapshot {
    pub write_batches_total: u64,
    pub ingested_rows_total: u64,
    pub rejected_batches_total: u64,

    pub query_requests_total: u64,
    pub query_rows_scanned_total: u64,
    pub query_rows_returned_total: u64,

    pub flush_runs_total: u64,
    pub flushed_rows_total: u64,

    pub compaction_runs_total: u64,
    pub compacted_segments_total: u64,
    pub compacted_rows_total: u64,

    pub ttl_runs_total: u64,
    pub ttl_segments_deleted_total: u64,
    pub ttl_rows_deleted_total: u64,

    pub mutable_buffer_count: usize,
    pub mutable_rows_pending: usize,
}

impl EngineStats {
    pub fn snapshot(
        &self,
        mutable_buffer_count: usize,
        mutable_rows_pending: usize,
    ) -> EngineStatsSnapshot {
        EngineStatsSnapshot {
            write_batches_total: self.write_batches_total,
            ingested_rows_total: self.ingested_rows_total,
            rejected_batches_total: self.rejected_batches_total,
            query_requests_total: self.query_requests_total,
            query_rows_scanned_total: self.query_rows_scanned_total,
            query_rows_returned_total: self.query_rows_returned_total,
            flush_runs_total: self.flush_runs_total,
            flushed_rows_total: self.flushed_rows_total,
            compaction_runs_total: self.compaction_runs_total,
            compacted_segments_total: self.compacted_segments_total,
            compacted_rows_total: self.compacted_rows_total,
            ttl_runs_total: self.ttl_runs_total,
            ttl_segments_deleted_total: self.ttl_segments_deleted_total,
            ttl_rows_deleted_total: self.ttl_rows_deleted_total,
            mutable_buffer_count,
            mutable_rows_pending,
        }
    }
}

pub fn snapshot_metric_lines(snapshot: &EngineStatsSnapshot) -> Vec<MetricLine> {
    vec![
        MetricLine {
            name: "cabin_engine_write_batches_total",
            kind: MetricKind::Counter,
            value: snapshot.write_batches_total,
        },
        MetricLine {
            name: "cabin_engine_ingested_rows_total",
            kind: MetricKind::Counter,
            value: snapshot.ingested_rows_total,
        },
        MetricLine {
            name: "cabin_engine_rejected_batches_total",
            kind: MetricKind::Counter,
            value: snapshot.rejected_batches_total,
        },
        MetricLine {
            name: "cabin_engine_query_requests_total",
            kind: MetricKind::Counter,
            value: snapshot.query_requests_total,
        },
        MetricLine {
            name: "cabin_engine_query_rows_scanned_total",
            kind: MetricKind::Counter,
            value: snapshot.query_rows_scanned_total,
        },
        MetricLine {
            name: "cabin_engine_query_rows_returned_total",
            kind: MetricKind::Counter,
            value: snapshot.query_rows_returned_total,
        },
        MetricLine {
            name: "cabin_engine_flush_runs_total",
            kind: MetricKind::Counter,
            value: snapshot.flush_runs_total,
        },
        MetricLine {
            name: "cabin_engine_flushed_rows_total",
            kind: MetricKind::Counter,
            value: snapshot.flushed_rows_total,
        },
        MetricLine {
            name: "cabin_engine_compaction_runs_total",
            kind: MetricKind::Counter,
            value: snapshot.compaction_runs_total,
        },
        MetricLine {
            name: "cabin_engine_compacted_segments_total",
            kind: MetricKind::Counter,
            value: snapshot.compacted_segments_total,
        },
        MetricLine {
            name: "cabin_engine_compacted_rows_total",
            kind: MetricKind::Counter,
            value: snapshot.compacted_rows_total,
        },
        MetricLine {
            name: "cabin_engine_ttl_runs_total",
            kind: MetricKind::Counter,
            value: snapshot.ttl_runs_total,
        },
        MetricLine {
            name: "cabin_engine_ttl_segments_deleted_total",
            kind: MetricKind::Counter,
            value: snapshot.ttl_segments_deleted_total,
        },
        MetricLine {
            name: "cabin_engine_ttl_rows_deleted_total",
            kind: MetricKind::Counter,
            value: snapshot.ttl_rows_deleted_total,
        },
        MetricLine {
            name: "cabin_engine_mutable_buffer_count",
            kind: MetricKind::Gauge,
            value: snapshot.mutable_buffer_count as u64,
        },
        MetricLine {
            name: "cabin_engine_mutable_rows_pending",
            kind: MetricKind::Gauge,
            value: snapshot.mutable_rows_pending as u64,
        },
    ]
}

pub fn export_prometheus(snapshot: &EngineStatsSnapshot) -> String {
    let mut out = String::new();
    for line in snapshot_metric_lines(snapshot) {
        let metric_type = match line.kind {
            MetricKind::Counter => "counter",
            MetricKind::Gauge => "gauge",
        };
        out.push_str("# TYPE ");
        out.push_str(line.name);
        out.push(' ');
        out.push_str(metric_type);
        out.push('\n');
        out.push_str(line.name);
        out.push(' ');
        out.push_str(&line.value.to_string());
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{EngineStatsSnapshot, MetricKind, export_prometheus, snapshot_metric_lines};

    #[test]
    fn snapshot_metrics_are_exported_with_expected_types() {
        let snapshot = EngineStatsSnapshot {
            write_batches_total: 1,
            ingested_rows_total: 3,
            rejected_batches_total: 0,
            query_requests_total: 2,
            query_rows_scanned_total: 10,
            query_rows_returned_total: 4,
            flush_runs_total: 5,
            flushed_rows_total: 6,
            compaction_runs_total: 7,
            compacted_segments_total: 8,
            compacted_rows_total: 9,
            ttl_runs_total: 10,
            ttl_segments_deleted_total: 11,
            ttl_rows_deleted_total: 12,
            mutable_buffer_count: 2,
            mutable_rows_pending: 13,
        };

        let lines = snapshot_metric_lines(&snapshot);
        assert!(lines.iter().any(|m| {
            m.name == "cabin_engine_write_batches_total"
                && m.kind == MetricKind::Counter
                && m.value == 1
        }));
        assert!(lines.iter().any(|m| {
            m.name == "cabin_engine_mutable_rows_pending"
                && m.kind == MetricKind::Gauge
                && m.value == 13
        }));
    }

    #[test]
    fn prometheus_export_contains_metric_type_and_value_lines() {
        let snapshot = EngineStatsSnapshot {
            write_batches_total: 1,
            mutable_buffer_count: 2,
            ..EngineStatsSnapshot::default()
        };
        let text = export_prometheus(&snapshot);
        assert!(text.contains("# TYPE cabin_engine_write_batches_total counter"));
        assert!(text.contains("cabin_engine_write_batches_total 1"));
        assert!(text.contains("# TYPE cabin_engine_mutable_buffer_count gauge"));
        assert!(text.contains("cabin_engine_mutable_buffer_count 2"));
    }
}
