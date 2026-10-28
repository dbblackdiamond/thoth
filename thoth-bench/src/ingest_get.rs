//! The `ingest-get` gate workload: N documents (a CBOR payload and one f32 vector each) ingested
//! by concurrent writers while readers `get` random acknowledged Primary keys. Every read is
//! checked against the deterministic content of its document, and a final pass reads them all.
//! Each tick appends one CSV row of engine metrics and process RSS.
use serde::Deserialize;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::clock::SystemClock;
use thoth_engine::config::{EngineConfig, Pool};
use thoth_engine::fs::Fs;
use thoth_engine::log::{metric_names, Shard, ShardIdentity};
use thoth_engine::telemetry::{record_pool_budgets, Telemetry};
use thoth_format::{encode_payload, InlineVector, PayloadEncoding, Put, RecordBody};

const IDENTITY: ShardIdentity = ShardIdentity {
    tenant_id: 1,
    collection_id: 1,
    shard_id: 1,
};
const VECTOR_FIELD: u16 = 1;

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct IngestGetConfig {
    pub docs: u64,
    pub batch_docs: u64,
    /// Bytes of the payload's blob field; the CBOR payload is a few bytes larger.
    pub payload_bytes: usize,
    pub vector_dims: usize,
    pub ingest_threads: usize,
    pub get_threads: usize,
    pub seed: u64,
    #[serde(with = "humantime_serde")]
    pub tick_interval: Duration,
}

impl Default for IngestGetConfig {
    fn default() -> Self {
        Self {
            docs: 1_000_000,
            batch_docs: 100,
            payload_bytes: 1000,
            vector_dims: 1024,
            ingest_threads: 8,
            get_threads: 4,
            seed: 42,
            tick_interval: Duration::from_secs(1),
        }
    }
}

impl IngestGetConfig {
    pub fn from_yaml(yaml: &str) -> Result<Self, String> {
        let c: Self = if yaml.trim().is_empty() {
            Self::default()
        } else {
            serde_yaml_ng::from_str(yaml).map_err(|e| e.to_string())?
        };
        if c.docs == 0 || c.batch_docs == 0 || c.ingest_threads == 0 || c.tick_interval.is_zero() {
            return Err("docs, batch_docs, ingest_threads and tick_interval must be > 0".into());
        }
        Ok(c)
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Report {
    pub docs_acked: u64,
    /// Reads of acknowledged documents during ingest, then the final pass over all of them.
    pub gets: u64,
    /// Acknowledged documents that read as absent.
    pub misses: u64,
    /// Reads whose payload or vector differ from what was written.
    pub mismatches: u64,
    pub ingest_seconds: f64,
    pub ticks: u64,
}

fn splitmix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn pk(doc: u64) -> Vec<u8> {
    format!("doc-{doc:010}").into_bytes()
}

/// Deterministic content of document `doc`: (payload, vector).
fn content(c: &IngestGetConfig, doc: u64) -> (Vec<u8>, Vec<f32>) {
    let mut x = c.seed ^ doc.wrapping_mul(0xA24B_AED4_963E_E407);
    let mut blob = Vec::with_capacity(c.payload_bytes + 8);
    while blob.len() < c.payload_bytes {
        x = splitmix(x);
        blob.extend_from_slice(&x.to_le_bytes());
    }
    blob.truncate(c.payload_bytes);
    let payload = encode_payload(&[
        (
            1,
            ciborium::Value::Text(String::from_utf8(pk(doc)).unwrap()),
        ),
        (2, ciborium::Value::Bytes(blob)),
    ]);
    let vector = (0..c.vector_dims)
        .map(|_| {
            x = splitmix(x);
            (x >> 40) as f32 / (1u64 << 24) as f32 - 0.5
        })
        .collect();
    (payload, vector)
}

fn put(c: &IngestGetConfig, doc: u64) -> RecordBody {
    let (payload, values) = content(c, doc);
    RecordBody::Put(Put {
        pk: pk(doc),
        vectors: vec![InlineVector {
            field_id: VECTOR_FIELD,
            values,
        }],
        payload_encoding: PayloadEncoding::Cbor,
        payload,
    })
}

struct Counters {
    gets: AtomicU64,
    misses: AtomicU64,
    mismatches: AtomicU64,
}

/// Reads `doc` and checks it; `Err` is an engine failure.
fn check(shard: &Shard, c: &IngestGetConfig, doc: u64, n: &Counters) -> Result<(), String> {
    n.gets.fetch_add(1, Ordering::Relaxed);
    match shard
        .get(&pk(doc))
        .map_err(|e| format!("get doc {doc}: {e}"))?
    {
        None => {
            n.misses.fetch_add(1, Ordering::Relaxed);
        }
        Some(r) => {
            let (payload, values) = content(c, doc);
            let vector_ok =
                matches!(&r.vectors[..], [v] if v.field_id == VECTOR_FIELD && v.values == values);
            if r.payload != payload || !vector_ok || r.pk != pk(doc) {
                n.mismatches.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    Ok(())
}

/// Resident set size of this process, from `ps`; `None` if `ps` is unavailable.
pub fn rss_bytes() -> Option<u64> {
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .ok()?;
    let kib: u64 = String::from_utf8(out.stdout).ok()?.trim().parse().ok()?;
    Some(kib * 1024)
}

fn csv_header() -> String {
    let mut cols = vec![
        "tick",
        "elapsed_s",
        "docs_acked",
        "gets",
        "committed_seq",
        "pk_directory_seq",
        "pk_lag_seqs",
        "pk_stall_seconds",
        "get_p50_s",
        "get_p99_s",
        "rss_bytes",
    ]
    .into_iter()
    .map(String::from)
    .collect::<Vec<_>>();
    cols.extend(Pool::ALL.iter().map(|p| format!("pool_{}_bytes", p.name())));
    cols.join(",")
}

/// Runs the workload against a new Shard under `dir`, writing CSV rows to `csv`.
pub fn run(
    fs: Arc<dyn Fs>,
    dir: &Path,
    engine: EngineConfig,
    c: &IngestGetConfig,
    telemetry: &Telemetry,
    csv: &mut dyn Write,
) -> Result<Report, String> {
    let shard = telemetry.in_scope(|| {
        record_pool_budgets(&engine);
        Shard::open(fs, dir, IDENTITY, engine, Arc::new(SystemClock))
    });
    let shard = shard.map_err(|e| format!("open: {e}"))?;
    let batches = c.docs.div_ceil(c.batch_docs);
    let next_batch = AtomicU64::new(0);
    let acked: Vec<AtomicBool> = (0..batches).map(|_| AtomicBool::new(false)).collect();
    let docs_acked = AtomicU64::new(0);
    let done = AtomicBool::new(false);
    let n = Counters {
        gets: AtomicU64::new(0),
        misses: AtomicU64::new(0),
        mismatches: AtomicU64::new(0),
    };
    let started = Instant::now();
    writeln!(csv, "{}", csv_header()).map_err(|e| e.to_string())?;
    let mut ticks = 0;
    let mut ingest_seconds = 0.0;
    let result: Result<(), String> = std::thread::scope(|s| {
        let ingest: Vec<_> = (0..c.ingest_threads)
            .map(|_| {
                s.spawn(|| -> Result<(), String> {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .build()
                        .map_err(|e| e.to_string())?;
                    loop {
                        let b = next_batch.fetch_add(1, Ordering::Relaxed);
                        if b >= batches {
                            return Ok(());
                        }
                        let docs = b * c.batch_docs..((b + 1) * c.batch_docs).min(c.docs);
                        let count = docs.end - docs.start;
                        let batch = docs.map(|d| put(c, d)).collect();
                        rt.block_on(shard.append_batch(format!("b{b}").into_bytes(), batch))
                            .map_err(|e| format!("batch {b}: {e}"))?;
                        // Release: a reader that sees the flag reads after the ack.
                        acked[b as usize].store(true, Ordering::Release);
                        docs_acked.fetch_add(count, Ordering::Relaxed);
                    }
                })
            })
            .collect();
        let readers: Vec<_> = (0..c.get_threads)
            .map(|t| {
                let (shard, n, acked, done, next_batch) = (&shard, &n, &acked, &done, &next_batch);
                s.spawn(move || -> Result<(), String> {
                    let mut x = c.seed ^ (t as u64 + 1) << 32;
                    while !done.load(Ordering::Relaxed) {
                        x = splitmix(x);
                        let handed_out = next_batch.load(Ordering::Relaxed).clamp(1, batches);
                        let b = x % handed_out;
                        // Acquire: pairs with the writer's Release after the ack.
                        if !acked[b as usize].load(Ordering::Acquire) {
                            std::thread::yield_now();
                            continue;
                        }
                        let first = b * c.batch_docs;
                        let len = c.batch_docs.min(c.docs - first);
                        check(shard, c, first + splitmix(x) % len, n)?;
                    }
                    Ok(())
                })
            })
            .collect();
        let mut sample = |ticks: &mut u64| -> Result<(), String> {
            *ticks += 1;
            let snap = telemetry.snapshot();
            let gauge = |name: &str| snap.gauge(name, &[]).unwrap_or(0.0);
            let get = snap.histogram(metric_names::GET_SECONDS, &[]);
            let mut row = vec![
                ticks.to_string(),
                format!("{:.3}", started.elapsed().as_secs_f64()),
                docs_acked.load(Ordering::Relaxed).to_string(),
                n.gets.load(Ordering::Relaxed).to_string(),
                shard.committed_seq().to_string(),
                shard.pk_directory_seq().to_string(),
                gauge(metric_names::PK_DIRECTORY_LAG).to_string(),
                gauge(metric_names::PK_STALL_SECONDS).to_string(),
                get.map_or(0.0, |h| h.p50).to_string(),
                get.map_or(0.0, |h| h.p99).to_string(),
                rss_bytes().unwrap_or(0).to_string(),
            ];
            row.extend(
                Pool::ALL
                    .iter()
                    .map(|p| snap.pool_bytes(*p).unwrap_or(0).to_string()),
            );
            writeln!(csv, "{}", row.join(",")).map_err(|e| e.to_string())
        };
        let mut last = Instant::now();
        while !ingest.iter().all(|h| h.is_finished()) {
            std::thread::sleep(Duration::from_millis(5).min(c.tick_interval));
            if last.elapsed() >= c.tick_interval {
                last = Instant::now();
                sample(&mut ticks)?;
            }
        }
        ingest_seconds = started.elapsed().as_secs_f64();
        let ingest_result = ingest.into_iter().try_for_each(|h| h.join().unwrap());
        done.store(true, Ordering::Relaxed);
        let read_result = readers.into_iter().try_for_each(|h| h.join().unwrap());
        sample(&mut ticks)?;
        ingest_result.and(read_result)
    });
    result?;
    // Final pass: every document reads back exactly as written.
    let next = AtomicU64::new(0);
    std::thread::scope(|s| {
        let workers: Vec<_> = (0..c.get_threads.max(1))
            .map(|_| {
                s.spawn(|| -> Result<(), String> {
                    loop {
                        let d = next.fetch_add(1, Ordering::Relaxed);
                        if d >= c.docs {
                            return Ok(());
                        }
                        check(&shard, c, d, &n)?;
                    }
                })
            })
            .collect();
        workers.into_iter().try_for_each(|h| h.join().unwrap())
    })?;
    Ok(Report {
        docs_acked: docs_acked.load(Ordering::Relaxed),
        gets: n.gets.load(Ordering::Relaxed),
        misses: n.misses.load(Ordering::Relaxed),
        mismatches: n.mismatches.load(Ordering::Relaxed),
        ingest_seconds,
        ticks,
    })
}
