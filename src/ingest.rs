use crate::architecture::{IngestSeq, SignalRecord, StorageError};
use crate::config::EngineConfig;

pub fn validate_batch(batch: &[SignalRecord], config: &EngineConfig) -> Result<(), StorageError> {
    if batch.is_empty() {
        return Err(StorageError::InvalidInput(
            "batch must contain at least one record".to_string(),
        ));
    }
    if batch.len() > config.max_batch_rows {
        return Err(StorageError::InvalidInput(format!(
            "batch size {} exceeds max_batch_rows {}",
            batch.len(),
            config.max_batch_rows
        )));
    }

    for record in batch {
        let header = record.header();
        if header.tenant_id == 0 {
            return Err(StorageError::InvalidInput(
                "tenant_id must be non-zero".to_string(),
            ));
        }
    }

    Ok(())
}

pub fn stamp_ingest_seq(
    batch: &[SignalRecord],
    next_seq: IngestSeq,
) -> (Vec<SignalRecord>, IngestSeq) {
    let mut stamped = Vec::with_capacity(batch.len());
    let mut seq = next_seq;

    for record in batch {
        let mut cloned = record.clone();
        cloned.header_mut().ingest_seq = seq;
        stamped.push(cloned);
        seq += 1;
    }

    let last_seq = seq.saturating_sub(1);
    (stamped, last_seq)
}
