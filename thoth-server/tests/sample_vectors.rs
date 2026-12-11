//! The shard op that samples a Shard's vectors for a Codebook trained elsewhere
//! (thoth-ng-yyyx.38).
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::clock::SystemClock;
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::RealFs;
use thoth_engine::log::{Engine, ShardIdentity};
use thoth_engine::search::IndexDefinition;
use thoth_format::{encode_payload, InlineVector, Metric, PayloadEncoding, Put, RecordBody};
use thoth_server::host::ShardHost;
use thoth_server::shard_ops;

#[test]
fn a_shards_sample_is_at_most_what_one_training_draws() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = EngineConfig::default();
    config.log.seal_age = Duration::from_millis(50);
    config.log.maintenance_interval = Duration::from_millis(20);
    let v = &mut config.vector;
    (v.ivf_list_count, v.max_ivf_lists, v.nprobe, v.max_nprobe) = (4, 4, 4, 4);
    v.training_sample_vectors = 64;
    config.validate().unwrap();
    let engine = Engine::open(&dir.path().join("directories"), config.clone()).unwrap();
    let identity = ShardIdentity {
        tenant_id: 1,
        collection_id: 2,
        shard_id: 1,
    };
    let definition = IndexDefinition::vector(1, 8, Metric::L2);
    let root = dir.path().join("shard-1");
    let host = ShardHost::open(
        &engine,
        &config,
        Arc::new(RealFs),
        Arc::new(SystemClock),
        &root,
        identity,
        (&[1], vec![definition], &[]),
    )
    .unwrap();
    // One Batch: one Pack and at most one Segment, so sampled whole whatever the Deriver did.
    let puts = (0..100)
        .map(|i| {
            RecordBody::Put(Put {
                pk: format!("doc-{i}").into_bytes(),
                vectors: vec![InlineVector::f32(1, vec![i as f32; 8])],
                payload_encoding: PayloadEncoding::Cbor,
                payload: encode_payload(&[]),
            })
        })
        .collect();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let wait = Duration::from_secs(10);
    runtime
        .block_on(shard_ops::append(&host, 0, b"op-1".to_vec(), puts, wait))
        .unwrap();
    let deadline = Instant::now() + wait;
    while host.shard.packs().is_empty() {
        assert!(Instant::now() < deadline, "the active log never sealed");
        std::thread::sleep(Duration::from_millis(10));
    }
    let rows = |want| (shard_ops::sample_vectors(&host, 1, want, 7).unwrap()).rows();
    assert_eq!(rows([usize::MAX; 2]), [64, 8]);
    assert_eq!(rows([10, 2]), [10, 2]);
    assert!(shard_ops::sample_vectors(&host, 2, [10, 2], 7).is_err());
}
