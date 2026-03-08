pub mod api;
pub mod architecture;
pub mod config;
pub mod engine;
pub mod ingest;
pub mod lifecycle;
pub mod metrics;
pub mod query;
pub mod runtime;
pub mod service;
pub mod storage;

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::architecture::*;
    use super::config::EngineConfig;
    use super::engine::M0Engine;
    use super::lifecycle::{MaintenanceIntervals, MaintenanceScheduler, count_signal_segments};
    use super::runtime::RuntimeProbe;
    use super::storage::fjall_adapter::{
        FjallIndexStore, FjallSegmentStore, FjallWalStore, open_disk_kv,
    };

    fn temp_db_path(prefix: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let pid = std::process::id();
        std::env::temp_dir().join(format!("cabin-{prefix}-{pid}-{nanos}"))
    }

    #[test]
    fn unified_header_fields_are_accessible() {
        let header = UnifiedHeader {
            tenant_id: 1,
            signal_type: SignalType::Log,
            timestamp_ns: 100,
            resource_fingerprint: 10,
            attributes_fingerprint: 20,
            ingest_seq: 7,
        };

        assert_eq!(header.tenant_id, 1);
        assert_eq!(header.signal_type, SignalType::Log);
        assert_eq!(header.ingest_seq, 7);
    }

    #[test]
    fn m0_engine_supports_write_and_query() {
        let mut engine = M0Engine::default();

        let mut attrs = BTreeMap::new();
        attrs.insert("env".to_string(), "prod".to_string());

        let batch = vec![
            SignalRecord::Log(LogRecord {
                header: UnifiedHeader {
                    tenant_id: 7,
                    signal_type: SignalType::Log,
                    timestamp_ns: 100,
                    resource_fingerprint: 1,
                    attributes_fingerprint: 2,
                    ingest_seq: 0,
                },
                service: "api".to_string(),
                severity: "INFO".to_string(),
                body: b"first".to_vec(),
                trace_id: None,
                span_id: None,
                attributes: attrs.clone(),
            }),
            SignalRecord::Log(LogRecord {
                header: UnifiedHeader {
                    tenant_id: 7,
                    signal_type: SignalType::Log,
                    timestamp_ns: 200,
                    resource_fingerprint: 1,
                    attributes_fingerprint: 2,
                    ingest_seq: 0,
                },
                service: "worker".to_string(),
                severity: "ERROR".to_string(),
                body: b"second".to_vec(),
                trace_id: None,
                span_id: None,
                attributes: attrs.clone(),
            }),
        ];
        let last_seq = engine
            .write_batch(&batch)
            .expect("write batch should succeed");
        assert_eq!(last_seq, 2);

        let mut tags = BTreeMap::new();
        tags.insert("service".to_string(), "api".to_string());
        tags.insert("env".to_string(), "prod".to_string());
        let predicate = QueryPredicate {
            tenant_id: 7,
            signal_type: SignalType::Log,
            time_range: TimeRange {
                start_ns: 50,
                end_ns: 150,
            },
            exact_tags: tags,
        };

        let rows = engine.query(&predicate).expect("query should succeed");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].header().timestamp_ns, 100);
        assert_eq!(rows[0].header().ingest_seq, 1);
    }

    #[test]
    fn m0_engine_replays_wal_entries() {
        let mut engine = M0Engine::default();
        let batch = vec![SignalRecord::Metric(MetricRecord {
            header: UnifiedHeader {
                tenant_id: 9,
                signal_type: SignalType::Metric,
                timestamp_ns: 1_000,
                resource_fingerprint: 10,
                attributes_fingerprint: 11,
                ingest_seq: 0,
            },
            metric_name: "cpu_usage".to_string(),
            metric_type: MetricType::Gauge,
            value: MetricValue::Float(0.7),
            labels: BTreeMap::new(),
        })];
        engine
            .write_batch(&batch)
            .expect("write should append to wal");

        let replayed = engine
            .replay_from_wal(0)
            .expect("replay should return appended records");
        assert_eq!(replayed.len(), 1);
        assert_eq!(replayed[0].header().ingest_seq, 1);
    }

    #[test]
    fn m0_engine_flushes_previous_window_and_keeps_current_window_mutable() {
        let mut engine = M0Engine::new(EngineConfig {
            segment_window_ns: 100,
            segment_max_rows: 10,
            ..EngineConfig::default()
        });

        let first = SignalRecord::Log(LogRecord {
            header: UnifiedHeader {
                tenant_id: 1,
                signal_type: SignalType::Log,
                timestamp_ns: 10,
                resource_fingerprint: 1,
                attributes_fingerprint: 1,
                ingest_seq: 0,
            },
            service: "api".to_string(),
            severity: "INFO".to_string(),
            body: b"a".to_vec(),
            trace_id: None,
            span_id: None,
            attributes: BTreeMap::new(),
        });
        engine
            .write_batch(&[first])
            .expect("first write should succeed");
        assert_eq!(engine.mutable_buffer_count(), 1);

        let second = SignalRecord::Log(LogRecord {
            header: UnifiedHeader {
                tenant_id: 1,
                signal_type: SignalType::Log,
                timestamp_ns: 150,
                resource_fingerprint: 1,
                attributes_fingerprint: 1,
                ingest_seq: 0,
            },
            service: "api".to_string(),
            severity: "INFO".to_string(),
            body: b"b".to_vec(),
            trace_id: None,
            span_id: None,
            attributes: BTreeMap::new(),
        });
        engine
            .write_batch(&[second])
            .expect("second write should succeed");

        let persisted = engine
            .list_segments(
                1,
                SignalType::Log,
                TimeRange {
                    start_ns: 0,
                    end_ns: 1_000,
                },
            )
            .expect("listing segments should succeed");
        assert_eq!(persisted.len(), 1);
        assert_eq!(engine.mutable_buffer_count(), 1);

        let rows = engine
            .query(&QueryPredicate {
                tenant_id: 1,
                signal_type: SignalType::Log,
                time_range: TimeRange {
                    start_ns: 0,
                    end_ns: 1_000,
                },
                exact_tags: BTreeMap::new(),
            })
            .expect("query should include persisted and mutable rows");
        assert_eq!(rows.len(), 2);
    }

    #[test]
    fn m0_engine_flushes_when_buffer_reaches_segment_max_rows() {
        let mut engine = M0Engine::new(EngineConfig {
            segment_window_ns: 10_000,
            segment_max_rows: 2,
            ..EngineConfig::default()
        });

        let mk = |ts| {
            SignalRecord::Metric(MetricRecord {
                header: UnifiedHeader {
                    tenant_id: 2,
                    signal_type: SignalType::Metric,
                    timestamp_ns: ts,
                    resource_fingerprint: 1,
                    attributes_fingerprint: 1,
                    ingest_seq: 0,
                },
                metric_name: "qps".to_string(),
                metric_type: MetricType::Gauge,
                value: MetricValue::Int(1),
                labels: BTreeMap::new(),
            })
        };

        engine
            .write_batch(&[mk(10), mk(11)])
            .expect("write should reach threshold and flush");

        let persisted = engine
            .list_segments(
                2,
                SignalType::Metric,
                TimeRange {
                    start_ns: 0,
                    end_ns: 1_000,
                },
            )
            .expect("segment listing should succeed");
        assert_eq!(persisted.len(), 1);
        assert_eq!(persisted[0].row_count, 2);
        assert_eq!(engine.mutable_buffer_count(), 0);
    }

    #[test]
    fn m0_engine_compacts_small_segments() {
        let mut engine = M0Engine::new(EngineConfig {
            segment_window_ns: 100,
            segment_max_rows: 10,
            ..EngineConfig::default()
        });

        let mk = |ts| {
            SignalRecord::Trace(SpanRecord {
                header: UnifiedHeader {
                    tenant_id: 3,
                    signal_type: SignalType::Trace,
                    timestamp_ns: ts,
                    resource_fingerprint: 1,
                    attributes_fingerprint: 1,
                    ingest_seq: 0,
                },
                trace_id: [1; 16],
                span_id: [2; 8],
                parent_span_id: None,
                service: "checkout".to_string(),
                operation: "place_order".to_string(),
                duration_ns: 10,
                status: "OK".to_string(),
                attributes: BTreeMap::new(),
            })
        };

        engine
            .write_batch(&[mk(10)])
            .expect("first write should succeed");
        engine
            .write_batch(&[mk(150)])
            .expect("second write should succeed");
        engine.flush_all().expect("flush all should succeed");

        let before = engine
            .list_segments(
                3,
                SignalType::Trace,
                TimeRange {
                    start_ns: 0,
                    end_ns: 1_000,
                },
            )
            .expect("list segments before compact");
        assert_eq!(before.len(), 2);

        engine.compact().expect("compact should succeed");

        let after = engine
            .list_segments(
                3,
                SignalType::Trace,
                TimeRange {
                    start_ns: 0,
                    end_ns: 1_000,
                },
            )
            .expect("list segments after compact");
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].row_count, 2);
    }

    #[test]
    fn m0_engine_queries_trace_by_trace_id_tag() {
        let mut engine = M0Engine::new(EngineConfig {
            segment_window_ns: 100,
            segment_max_rows: 10,
            ..EngineConfig::default()
        });

        let trace_a = [0x0a_u8; 16];
        let trace_b = [0x0b_u8; 16];
        let mk = |ts, trace_id| {
            SignalRecord::Trace(SpanRecord {
                header: UnifiedHeader {
                    tenant_id: 8,
                    signal_type: SignalType::Trace,
                    timestamp_ns: ts,
                    resource_fingerprint: 1,
                    attributes_fingerprint: 1,
                    ingest_seq: 0,
                },
                trace_id,
                span_id: [1; 8],
                parent_span_id: None,
                service: "payments".to_string(),
                operation: "authorize".to_string(),
                duration_ns: 5,
                status: "OK".to_string(),
                attributes: BTreeMap::new(),
            })
        };

        engine
            .write_batch(&[mk(10, trace_a)])
            .expect("first trace write should succeed");
        engine
            .write_batch(&[mk(150, trace_b)])
            .expect("second trace write should succeed");
        engine.flush_all().expect("flush all should succeed");

        let mut tags = BTreeMap::new();
        tags.insert(
            "trace_id".to_string(),
            "0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a".to_string(),
        );

        let rows = engine
            .query(&QueryPredicate {
                tenant_id: 8,
                signal_type: SignalType::Trace,
                time_range: TimeRange {
                    start_ns: 0,
                    end_ns: 1_000,
                },
                exact_tags: tags,
            })
            .expect("query by trace_id should succeed");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].header().timestamp_ns, 10);
    }

    #[test]
    fn maintenance_scheduler_runs_on_configured_intervals() {
        let mut engine = M0Engine::default();
        let mut scheduler = MaintenanceScheduler::new(MaintenanceIntervals {
            flush_every_ns: 100,
            compact_every_ns: 100,
            ttl_every_ns: 100,
        });

        scheduler
            .tick(0, &mut engine)
            .expect("first tick should run");
        let first = scheduler.stats();
        assert_eq!(first.flush_runs, 1);
        assert_eq!(first.compact_runs, 1);
        assert_eq!(first.ttl_runs, 1);

        scheduler
            .tick(50, &mut engine)
            .expect("second tick before interval should be noop");
        let second = scheduler.stats();
        assert_eq!(second.flush_runs, 1);
        assert_eq!(second.compact_runs, 1);
        assert_eq!(second.ttl_runs, 1);

        scheduler
            .tick(100, &mut engine)
            .expect("third tick at interval should run");
        let third = scheduler.stats();
        assert_eq!(third.flush_runs, 2);
        assert_eq!(third.compact_runs, 2);
        assert_eq!(third.ttl_runs, 2);
    }

    #[test]
    fn maintenance_scheduler_ttl_removes_expired_segments() {
        let mut engine = M0Engine::new(EngineConfig {
            segment_window_ns: 100,
            segment_max_rows: 10,
            log_ttl_ns: 100,
            trace_ttl_ns: 100,
            metric_ttl_ns: 100,
            ..EngineConfig::default()
        });
        let mut scheduler = MaintenanceScheduler::new(MaintenanceIntervals {
            flush_every_ns: 1,
            compact_every_ns: 1_000_000,
            ttl_every_ns: 1,
        });

        let log = SignalRecord::Log(LogRecord {
            header: UnifiedHeader {
                tenant_id: 55,
                signal_type: SignalType::Log,
                timestamp_ns: 10,
                resource_fingerprint: 1,
                attributes_fingerprint: 1,
                ingest_seq: 0,
            },
            service: "api".to_string(),
            severity: "INFO".to_string(),
            body: b"x".to_vec(),
            trace_id: None,
            span_id: None,
            attributes: BTreeMap::new(),
        });
        engine
            .write_batch(&[log])
            .expect("write old log should succeed");
        engine.flush_all().expect("flush all should succeed");
        assert_eq!(count_signal_segments(&engine, 55, SignalType::Log), 1);

        scheduler
            .tick(200, &mut engine)
            .expect("ttl tick should remove old segment");
        assert_eq!(count_signal_segments(&engine, 55, SignalType::Log), 0);
    }

    #[test]
    fn fjall_backed_engine_bootstraps_seq_and_segment_after_restart() {
        let db_path = temp_db_path("restart");
        let kv = open_disk_kv(&db_path).expect("open real fjall kv");
        let config = EngineConfig {
            segment_window_ns: 100,
            segment_max_rows: 10,
            ..EngineConfig::default()
        };

        let mut engine = M0Engine::with_stores(
            config.clone(),
            Box::new(FjallWalStore::new(kv.clone()).expect("create wal store")),
            Box::new(FjallSegmentStore::new(kv.clone())),
            Box::new(FjallIndexStore::new(kv.clone())),
        );

        let first = SignalRecord::Log(LogRecord {
            header: UnifiedHeader {
                tenant_id: 99,
                signal_type: SignalType::Log,
                timestamp_ns: 10,
                resource_fingerprint: 1,
                attributes_fingerprint: 1,
                ingest_seq: 0,
            },
            service: "api".to_string(),
            severity: "INFO".to_string(),
            body: b"a".to_vec(),
            trace_id: None,
            span_id: None,
            attributes: BTreeMap::new(),
        });
        engine
            .write_batch(&[first])
            .expect("first write should succeed");
        engine.flush_all().expect("flush before restart");
        drop(engine);

        let mut restarted = M0Engine::with_stores(
            config,
            Box::new(FjallWalStore::new(kv.clone()).expect("reopen wal store")),
            Box::new(FjallSegmentStore::new(kv.clone())),
            Box::new(FjallIndexStore::new(kv.clone())),
        );

        let second = SignalRecord::Log(LogRecord {
            header: UnifiedHeader {
                tenant_id: 99,
                signal_type: SignalType::Log,
                timestamp_ns: 20,
                resource_fingerprint: 1,
                attributes_fingerprint: 1,
                ingest_seq: 0,
            },
            service: "api".to_string(),
            severity: "INFO".to_string(),
            body: b"b".to_vec(),
            trace_id: None,
            span_id: None,
            attributes: BTreeMap::new(),
        });
        let last_seq = restarted
            .write_batch(&[second])
            .expect("second write should continue sequence");
        assert_eq!(last_seq, 2);
        restarted.flush_all().expect("flush restarted writes");

        let rows = restarted
            .query(&QueryPredicate {
                tenant_id: 99,
                signal_type: SignalType::Log,
                time_range: TimeRange {
                    start_ns: 0,
                    end_ns: 1_000,
                },
                exact_tags: BTreeMap::new(),
            })
            .expect("query after restart should return all rows");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].header().ingest_seq, 1);
        assert_eq!(rows[1].header().ingest_seq, 2);

        let _ = std::fs::remove_dir_all(&db_path);
    }

    #[test]
    fn engine_stats_snapshot_tracks_write_query_and_maintenance() {
        let mut engine = M0Engine::new(EngineConfig {
            segment_window_ns: 100,
            segment_max_rows: 2,
            ..EngineConfig::default()
        });

        let batch = vec![
            SignalRecord::Log(LogRecord {
                header: UnifiedHeader {
                    tenant_id: 11,
                    signal_type: SignalType::Log,
                    timestamp_ns: 10,
                    resource_fingerprint: 1,
                    attributes_fingerprint: 1,
                    ingest_seq: 0,
                },
                service: "api".to_string(),
                severity: "INFO".to_string(),
                body: b"1".to_vec(),
                trace_id: None,
                span_id: None,
                attributes: BTreeMap::new(),
            }),
            SignalRecord::Log(LogRecord {
                header: UnifiedHeader {
                    tenant_id: 11,
                    signal_type: SignalType::Log,
                    timestamp_ns: 11,
                    resource_fingerprint: 1,
                    attributes_fingerprint: 1,
                    ingest_seq: 0,
                },
                service: "api".to_string(),
                severity: "INFO".to_string(),
                body: b"2".to_vec(),
                trace_id: None,
                span_id: None,
                attributes: BTreeMap::new(),
            }),
        ];
        engine.write_batch(&batch).expect("write should succeed");
        let _ = engine.query(&QueryPredicate {
            tenant_id: 11,
            signal_type: SignalType::Log,
            time_range: TimeRange {
                start_ns: 0,
                end_ns: 100,
            },
            exact_tags: BTreeMap::new(),
        });
        engine.compact().expect("compact should succeed");
        engine.enforce_ttl(0).expect("ttl should run");

        let stats = engine.stats_snapshot();
        assert_eq!(stats.write_batches_total, 1);
        assert_eq!(stats.ingested_rows_total, 2);
        assert_eq!(stats.query_requests_total, 1);
        assert!(stats.query_rows_scanned_total >= 2);
        assert!(stats.flush_runs_total >= 1);
        assert!(stats.compaction_runs_total >= 1);
        assert!(stats.ttl_runs_total >= 1);
    }

    #[test]
    fn runtime_probe_triggers_maintenance_tick() {
        let mut engine = M0Engine::default();
        let mut probe = RuntimeProbe::new(MaintenanceIntervals {
            flush_every_ns: 10,
            compact_every_ns: 10,
            ttl_every_ns: 10,
        });
        let stats = probe
            .tick_once(10, &mut engine)
            .expect("tick once should succeed");
        assert_eq!(stats.flush_runs, 1);
        assert_eq!(stats.compact_runs, 1);
        assert_eq!(stats.ttl_runs, 1);
    }
}
