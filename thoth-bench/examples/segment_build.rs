//! One Segment build's docs/s with the soak's definitions (text, filter, IVF over 1024 dims)
//! and payloads, at each `cpu.max_indexing_cores` given:
//! `cargo run --release -p thoth-bench --example segment_build -- 40000 1 2 4 6`, with
//! `NLIST=<n>` for a Codebook of `n` lists.
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_bench::dataset::Dataset;
use thoth_engine::clock::ManualClock;
use thoth_engine::config::EngineConfig;
use thoth_engine::derived::{Deriver, SegmentIndexBuilder, Step};
use thoth_engine::fs::RealFs;
use thoth_engine::log::{Engine, Shard, ShardIdentity};
use thoth_engine::search::{AnalyzerConfig, IndexDefinition, Searcher};
use thoth_engine::vector::{VectorDefinition, VectorIndex};
use thoth_format::{encode_payload, InlineVector, Metric, Put, RecordBody};

const DIMS: usize = 1024;

fn ingest(shard: &Shard, clock: &ManualClock, data: &Dataset, docs: std::ops::Range<u64>) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let ids: Vec<u64> = docs.collect();
    for batch in ids.chunks(100) {
        let records = batch
            .iter()
            .map(|&d| {
                let mut x = 42 ^ d.wrapping_mul(0xA24B_AED4_963E_E407);
                let body = data.text(&mut x, 1000);
                RecordBody::Put(Put {
                    pk: format!("doc-{d:010}").into_bytes(),
                    vectors: vec![InlineVector::f32(4, data.vector(&mut x))],
                    payload_encoding: thoth_format::PayloadEncoding::Cbor,
                    payload: encode_payload(&[
                        (1, ciborium::Value::Text(body)),
                        (2, ciborium::Value::Integer((d / 100).into())),
                    ]),
                })
            })
            .collect();
        rt.block_on(shard.append_batch(format!("b{}", batch[0]).into_bytes(), records))
            .unwrap();
    }
    // Sealed by age once all are in, so the range is one Pack.
    clock.advance(Duration::from_secs(60));
    let committed = shard.committed_seq();
    while shard.packs().last().is_none_or(|p| p.last_seq != committed) {
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn main() {
    let args: Vec<u64> = std::env::args()
        .skip(1)
        .map(|a| a.parse().unwrap())
        .collect();
    let (docs, cores) = (args[0], &args[1..]);
    let data = Dataset::new(42, 50_000, 1.0, DIMS, 16);
    for &k in cores {
        let dir = tempfile::tempdir().unwrap();
        let mut config = EngineConfig::default();
        config.cpu.max_indexing_cores = k as u32;
        // The timed range must fit one Pack below the size seal.
        config.log.seal_size_bytes = 1 << 30;
        let clock = Arc::new(ManualClock::new(0));
        config.vector.training_sample_vectors = 2048;
        // `NLIST=<n>` trains that many lists (at most the 4,096 training docs) instead of 256.
        if let Some(n) = std::env::var("NLIST").ok().map(|n| n.parse().unwrap()) {
            config.vector.ivf_list_count = n;
            config.vector.max_ivf_lists = n;
            config.vector.training_sample_vectors = n.max(2048);
        }
        let engine = Engine::open(&dir.path().join("db"), config.clone()).unwrap();
        let shard = engine
            .open_shard(
                Arc::new(RealFs),
                &dir.path().join("shard"),
                ShardIdentity {
                    tenant_id: 1,
                    collection_id: 1,
                    shard_id: 1,
                },
                clock.clone(),
            )
            .unwrap();
        let defs = vec![
            IndexDefinition::text(1, AnalyzerConfig::default()),
            IndexDefinition::filter(2),
        ];
        let searcher = Searcher::new(&shard, defs, &config).unwrap();
        let index = VectorIndex::open(
            &shard,
            VectorDefinition::new(4, DIMS as u32, Metric::L2),
            &config,
        )
        .unwrap();
        let mut builders = searcher.builders();
        builders.push(Arc::new(index.clone()) as Arc<dyn SegmentIndexBuilder>);
        let mut d = Deriver::new(&shard, shard.index_build_pool(), builders, config).unwrap();
        // A first Segment to train the Codebook on, so the timed build assigns lists.
        ingest(&shard, &clock, &data, 0..4096);
        while !matches!(d.step().unwrap(), Step::Idle) {}
        let codebook = index.train(&shard, &shard.index_build_pool()).unwrap();
        index.install(&shard, codebook).unwrap();
        while !matches!(d.step().unwrap(), Step::Idle) {}
        ingest(&shard, &clock, &data, 4096..4096 + docs);
        let started = Instant::now();
        let step = d.step().unwrap();
        let secs = started.elapsed().as_secs_f64();
        assert!(matches!(step, Step::Built { .. }), "{step:?}");
        println!(
            "cores {k}: {docs} docs in {secs:.2}s, {:.0} docs/s",
            docs as f64 / secs
        );
    }
}
