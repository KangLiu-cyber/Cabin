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
