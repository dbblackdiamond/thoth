//! EngineConfig: spec defaults, YAML loading, and rejection of nonsense.
use std::time::Duration;
use thoth_engine::config::{ConfigError, EngineConfig};

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;
const GIB: u64 = 1024 * MIB;
use thoth_engine::config::{BLOCK_READ_BYTES, HELD_RECORD_BYTES};

#[test]
fn defaults_match_the_spec_and_beads() {
    let c = EngineConfig::default();
    assert_eq!(c.log.seal_size_bytes, 256 * MIB);
    assert_eq!(c.log.seal_age, Duration::from_secs(5));
    assert_eq!(c.log.op_id_retention, Duration::from_secs(24 * 3600));
    assert_eq!(c.pack.block_target_min_bytes, 64 * KIB);
    assert_eq!(c.pack.block_target_max_bytes, 256 * KIB);
    assert_eq!(c.pack.block_codec, thoth_engine::config::BlockCodec::Lz4);
    assert_eq!(c.compaction.dead_fraction_trigger, 0.5);
    assert_eq!(c.compaction.small_pack_count_trigger, 8);
    assert_eq!(c.segments.merge_fan_in, 8);
    assert_eq!(c.segments.max_rowset_doc_keys, 64 * 1024 * 1024);
    assert_eq!(c.segments.max_segments_per_shard, 64);
    assert_eq!(c.projection.chunk_bytes, 16 * MIB);
    assert_eq!(c.projection.poll_interval, Duration::from_millis(100));
    assert_eq!(c.projection.backoff_interval, Duration::from_secs(1));
    assert_eq!(c.visibility.consolidate_at_runs, 8);
    assert_eq!(c.search.rrf_k, 60);
    assert_eq!(c.search.freshness_target, Duration::from_secs(30));
    assert_eq!(c.search.freshness_resume, Duration::from_secs(10));
    assert_eq!(c.memory.engine_budget_bytes, GIB + 512 * MIB);
    assert!(
        c.memory.ingest_bytes >= 64 * MIB,
        "ingest holds a maximal batch"
    );
    c.validate().unwrap();
}

#[test]
fn pools_that_read_blocks_need_one_block_read_not_a_maximal_record() {
    // Blocks over the 256 KiB target max hold one raw frame that readers stream (F11), so a
    // reading pool needs one block's stored and raw bytes. Ingest still holds a maximal batch.
    assert_eq!(BLOCK_READ_BYTES, 512 * KIB);
    let mut c = EngineConfig::default();
    c.memory.ingest_bytes = 64 * MIB;
    c.memory.block_cache_bytes = BLOCK_READ_BYTES;
    c.memory.index_build_worker_bytes = BLOCK_READ_BYTES;
    // Twice a Projection chunk must fit an index-build worker (a separate floor).
    c.projection.chunk_bytes = BLOCK_READ_BYTES / 2;
    c.memory.compaction_bytes = c.compaction_floor_bytes();
    assert!(
        c.compaction_floor_bytes() < 2 * MIB,
        "{}",
        c.compaction_floor_bytes()
    );
    // The pool as a whole holds a share beside an oversized record a build holds (ds2.70).
    assert!(c.validate().is_err());
    c.memory.index_build_workers = 1 + HELD_RECORD_BYTES.div_ceil(BLOCK_READ_BYTES) as u32;
    c.validate().unwrap();
    // At three index workers these floors were about 386 MiB (each pool >= MAX_BLOCK_BYTES).
    let floors = c.memory.ingest_bytes
        + c.memory.block_cache_bytes
        + u64::from(c.memory.index_build_workers) * c.memory.index_build_worker_bytes
        + c.memory.compaction_bytes;
    assert!(floors < 132 * MIB, "the floors need {floors} bytes");
    for codec in [
        thoth_engine::config::BlockCodec::None,
        thoth_engine::config::BlockCodec::Zstd,
    ] {
        c.pack.block_codec = codec;
        c.memory.compaction_bytes = c.compaction_floor_bytes();
        c.validate().unwrap();
    }
}

#[test]
fn an_empty_document_is_the_default_config() {
    assert_eq!(
        EngineConfig::from_yaml("{}").unwrap(),
        EngineConfig::default()
    );
    assert_eq!(
        EngineConfig::from_yaml("").unwrap(),
        EngineConfig::default()
    );
}

#[test]
fn yaml_overrides_only_the_fields_it_names() {
    let c = EngineConfig::from_yaml(
        "log:\n  seal_age: 2s\n  op_id_retention: 1h\nmemory:\n  engine_budget_bytes: 4294967296\nvector:\n  nprobe: 32\n",
    )
    .unwrap();
    assert_eq!(c.log.seal_age, Duration::from_secs(2));
    assert_eq!(c.log.op_id_retention, Duration::from_secs(3600));
    assert_eq!(c.memory.engine_budget_bytes, 4 * GIB);
    assert_eq!(c.vector.nprobe, 32);
    assert_eq!(
        c.log.seal_size_bytes,
        256 * MIB,
        "untouched fields keep their defaults"
    );
}

#[test]
fn a_config_survives_a_yaml_round_trip() {
    let yaml = EngineConfig::default().to_yaml();
    assert_eq!(
        EngineConfig::from_yaml(&yaml).unwrap(),
        EngineConfig::default()
    );
}

#[test]
fn unknown_fields_are_rejected_so_typos_cannot_silently_fall_back() {
    assert!(matches!(
        EngineConfig::from_yaml("log:\n  seal_sise_bytes: 1\n"),
        Err(ConfigError::Parse(_))
    ));
    assert!(matches!(
        EngineConfig::from_yaml("logs: {}\n"),
        Err(ConfigError::Parse(_))
    ));
}

#[test]
fn malformed_values_are_parse_errors() {
    assert!(matches!(
        EngineConfig::from_yaml("log:\n  seal_age: soon\n"),
        Err(ConfigError::Parse(_))
    ));
    assert!(matches!(
        EngineConfig::from_yaml("log:\n  seal_size_bytes: -1\n"),
        Err(ConfigError::Parse(_))
    ));
}

/// Each case breaks one rule; validation must reject it and name the offending field.
#[test]
fn validation_rejects_each_kind_of_nonsense() {
    type Breaker = fn(&mut EngineConfig);
    let cases: Vec<(&str, Breaker)> = vec![
        ("log.seal_size_bytes", |c| c.log.seal_size_bytes = 0),
        ("log.seal_size_bytes", |c| {
            c.log.seal_size_bytes = c.pack.block_target_max_bytes - 1
        }),
        ("log.seal_age", |c| c.log.seal_age = Duration::ZERO),
        ("log.seal_age", |c| {
            c.log.seal_age = c.search.freshness_target
        }),
        ("log.seal_age", |c| {
            c.log.seal_age = c.search.freshness_resume
        }),
        ("log.group_commit_max_backlog_batches", |c| {
            c.log.group_commit_max_backlog_batches = 0
        }),
        ("log.op_id_retention", |c| {
            c.log.op_id_retention = Duration::ZERO
        }),
        ("log.op_id_sweep_interval", |c| {
            c.log.op_id_sweep_interval = Duration::ZERO
        }),
        ("log.maintenance_interval", |c| {
            c.log.maintenance_interval = Duration::ZERO
        }),
        ("log.maintenance_interval", |c| {
            c.log.maintenance_interval = c.log.seal_age + Duration::from_millis(1)
        }),
        ("log.op_id_sweep_batch_entries", |c| {
            c.log.op_id_sweep_batch_entries = 0
        }),
        ("log.op_directory_catch_up_batches", |c| {
            c.log.op_directory_catch_up_batches = 0
        }),
        ("log.op_directory_worker_threads", |c| {
            c.log.op_directory_worker_threads = 0
        }),
        ("pack.zstd_level", |c| c.pack.zstd_level = 1000),
        ("pack.max_open_packs", |c| c.pack.max_open_packs = 0),
        ("pack.block_target_min_bytes", |c| {
            c.pack.block_target_min_bytes = 0
        }),
        ("pack.block_target_min_bytes", |c| {
            c.pack.block_target_min_bytes = c.pack.block_target_max_bytes + 1
        }),
        ("pack.block_target_max_bytes", |c| {
            c.pack.block_target_max_bytes = 512 * KIB
        }),
        ("pk_directory.memtable_queue_depth", |c| {
            c.pk_directory.memtable_queue_depth = 0
        }),
        ("compaction.dead_fraction_trigger", |c| {
            c.compaction.dead_fraction_trigger = 0.0
        }),
        ("compaction.dead_fraction_trigger", |c| {
            c.compaction.dead_fraction_trigger = 1.5
        }),
        ("compaction.dead_fraction_trigger", |c| {
            c.compaction.dead_fraction_trigger = f64::NAN
        }),
        ("compaction.small_pack_count_trigger", |c| {
            c.compaction.small_pack_count_trigger = 1
        }),
        ("compaction.small_pack_max_bytes", |c| {
            c.compaction.small_pack_max_bytes = 0
        }),
        ("compaction.small_pack_max_bytes", |c| {
            c.compaction.small_pack_max_bytes = c.log.seal_size_bytes + 1
        }),
        ("segments.merge_fan_in", |c| c.segments.merge_fan_in = 1),
        ("segments.max_rowset_doc_keys", |c| {
            c.segments.max_rowset_doc_keys = 0
        }),
        ("segments.max_rowset_doc_keys", |c| {
            c.segments.max_rowset_doc_keys = (1 << 32) + 1
        }),
        ("segments.max_segments_per_shard", |c| {
            c.segments.max_segments_per_shard = c.segments.merge_fan_in - 1
        }),
        ("projection.chunk_bytes", |c| c.projection.chunk_bytes = 0),
        ("projection.chunk_bytes", |c| {
            // The chunk's columns and their encoding share one index-build worker's budget.
            c.projection.chunk_bytes = c.memory.index_build_worker_bytes / 2 + 1
        }),
        ("projection.poll_interval", |c| {
            c.projection.poll_interval = Duration::ZERO
        }),
        ("projection.backoff_interval", |c| {
            c.projection.backoff_interval = Duration::ZERO
        }),
        ("visibility.consolidate_at_runs", |c| {
            c.visibility.consolidate_at_runs = 0
        }),
        ("vector.ivf_list_count", |c| c.vector.ivf_list_count = 0),
        ("vector.nprobe", |c| c.vector.nprobe = 0),
        ("vector.nprobe", |c| {
            c.vector.nprobe = c.vector.ivf_list_count + 1
        }),
        ("vector.max_nprobe", |c| c.vector.max_nprobe = 0),
        ("vector.max_nprobe", |c| {
            c.vector.max_nprobe = c.vector.nprobe - 1
        }),
        ("vector.max_nprobe", |c| c.vector.max_nprobe = (1 << 16) + 1),
        ("vector.rerank_factor", |c| c.vector.rerank_factor = 0),
        ("vector.rerank_cache_fraction", |c| {
            c.vector.rerank_cache_fraction = -0.5
        }),
        ("vector.rerank_cache_fraction", |c| {
            c.vector.rerank_cache_fraction = f64::NAN
        }),
        ("vector.ivf_list_count", |c| {
            c.vector.ivf_list_count = 1 << 17;
            c.vector.training_sample_vectors = 1 << 17
        }),
        ("vector.training_sample_vectors", |c| {
            c.vector.training_sample_vectors = c.vector.ivf_list_count - 1
        }),
        ("vector.max_ivf_lists", |c| {
            c.vector.max_ivf_lists = c.vector.ivf_list_count - 1
        }),
        ("vector.max_ivf_lists", |c| c.vector.max_ivf_lists = 1 << 17),
        ("vector.kmeans_iterations", |c| {
            c.vector.kmeans_iterations = 0
        }),
        ("segments.refresh_every_steps", |c| {
            c.segments.refresh_every_steps = 0
        }),
        ("search.rrf_k", |c| c.search.rrf_k = 0),
        ("search.freshness_target", |c| {
            c.search.freshness_target = Duration::ZERO
        }),
        ("search.freshness_resume", |c| {
            c.search.freshness_resume = Duration::ZERO
        }),
        ("search.freshness_resume", |c| {
            c.search.freshness_resume = c.search.freshness_target
        }),
        ("memory.engine_budget_bytes", |c| {
            c.memory.engine_budget_bytes = 0
        }),
        ("memory.ingest_bytes", |c| c.memory.ingest_bytes = 0),
        ("memory.ingest_bytes", |c| {
            c.memory.ingest_bytes = 64 * MIB - 1
        }),
        ("memory.block_cache_bytes", |c| {
            c.memory.block_cache_bytes = BLOCK_READ_BYTES - 1
        }),
        ("memory.index_build_worker_bytes", |c| {
            c.memory.index_build_worker_bytes = BLOCK_READ_BYTES - 1
        }),
        ("memory.compaction_bytes", |c| {
            c.memory.compaction_bytes = c.compaction_floor_bytes() - 1
        }),
        ("memory.memtable_bytes", |c| c.memory.memtable_bytes = 0),
        ("memory.op_cache_bytes", |c| c.memory.op_cache_bytes = 0),
        ("memory.block_cache_bytes", |c| {
            c.memory.block_cache_bytes = 0
        }),
        ("memory.block_dir_cache_bytes", |c| {
            c.memory.block_dir_cache_bytes = 0
        }),
        ("memory.frame_table_cache_bytes", |c| {
            c.memory.frame_table_cache_bytes = 0
        }),
        ("memory.projection_cache_bytes", |c| {
            c.memory.projection_cache_bytes = 0
        }),
        ("projection.read_granule_bytes", |c| {
            c.projection.read_granule_bytes = 0
        }),
        ("memory.lexicon_cache_bytes", |c| {
            c.memory.lexicon_cache_bytes = 0
        }),
        ("memory.filter_cache_bytes", |c| {
            c.memory.filter_cache_bytes = 0
        }),
        ("memory.ann_cache_bytes", |c| c.memory.ann_cache_bytes = 0),
        ("memory.ann_resident_bytes", |c| {
            c.memory.ann_resident_bytes = 0
        }),
        ("memory.index_build_worker_bytes", |c| {
            c.memory.index_build_worker_bytes = 0
        }),
        ("memory.index_build_workers", |c| {
            c.memory.index_build_workers = 0
        }),
        // The pool holds a share plus an oversized record (ds2.70).
        ("memory.index_build_workers", |c| {
            c.memory.index_build_workers = 1
        }),
        ("memory.delete_worker_bytes", |c| {
            c.memory.delete_worker_bytes = 0
        }),
        ("memory.query_bytes", |c| c.memory.query_bytes = 0),
        ("memory.compaction_bytes", |c| c.memory.compaction_bytes = 0),
        ("cpu.background_nice", |c| c.cpu.background_nice = 20),
        ("memory.engine_budget_bytes", |c| {
            c.memory.engine_budget_bytes = 512 * MIB
        }), // pools no longer fit
    ];
    for (field, breaker) in cases {
        let mut c = EngineConfig::default();
        breaker(&mut c);
        match c.validate() {
            Err(ConfigError::Invalid { field: got, .. }) => assert_eq!(got, field),
            other => panic!("{field}: expected rejection, got {other:?}"),
        }
    }
}

#[test]
fn from_yaml_validates() {
    let err = EngineConfig::from_yaml("search:\n  rrf_k: 0\n").unwrap_err();
    assert!(
        matches!(
            err,
            ConfigError::Invalid {
                field: "search.rrf_k",
                ..
            }
        ),
        "{err}"
    );
}

/// The throttle releases below `search.freshness_resume`, and Segments build only from sealed
/// Packs: a seal age at or past it would keep a throttled Shard throttled, and the error says so.
#[test]
fn a_seal_age_at_the_resume_point_is_refused_with_the_reason() {
    let mut c = EngineConfig::default();
    c.log.seal_age = c.search.freshness_resume;
    let err = c.validate().unwrap_err().to_string();
    assert!(err.contains("log.seal_age"), "{err}");
    assert!(err.contains("search.freshness_resume"), "{err}");
    assert!(err.contains("sealed Packs"), "{err}");
    c.log.seal_age = c.search.freshness_resume - Duration::from_millis(1);
    c.validate().unwrap();
}

/// thoth-ng-5eyq.26.12: a Delete job chunk of more keys than one maximal Batch holds is refused,
/// as a Replication group would refuse it every time and hold its job pending; the most that
/// fit pass, the memory pool raised to hold them.
#[test]
fn a_delete_job_chunk_past_one_maximal_batch_is_refused() {
    let mut c = EngineConfig::default();
    c.memory.delete_worker_bytes = 4 * 64 * MIB;
    c.memory.engine_budget_bytes *= 2;
    let fits = (64 * MIB - 64 * 1024) / (512 + 64);
    c.visibility.delete_chunk_keys = fits as u32;
    c.validate().unwrap();
    c.visibility.delete_chunk_keys += 1;
    let err = c.validate().unwrap_err().to_string();
    assert!(err.contains("visibility.delete_chunk_keys"), "{err}");
    assert!(err.contains("one batch"), "{err}");
}

#[test]
fn the_pool_sum_counts_frozen_memtables_and_every_index_worker() {
    let mut c = EngineConfig::default();
    // ingest 80 + memtable 32 x (1 active + 2 frozen + 1 flushed but kept) + op cache 8 x 2
    // (fjall cache, active + frozen + kept Operation memtables) + block cache 192 + block dir 80
    // + frame tables 16 + projection 16 + lexicon 64 + filter 16 + ann 96 + ann resident 288 +
    // index build 80 x 3 workers + delete 32 + query 64 + compaction 80
    assert_eq!(c.pool_total_bytes(), 1408 * MIB);
    c.memory.engine_budget_bytes = 1408 * MIB;
    c.validate().unwrap();
    c.pk_directory.memtable_queue_depth += 1;
    assert!(
        c.validate().is_err(),
        "one more frozen memtable must not fit an exact budget"
    );
}
