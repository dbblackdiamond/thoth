//! The `ingest-get` gate workload: N documents (a CBOR payload and one f32 vector each) ingested
//! by concurrent writers, which also rewrite their own earlier documents (new versions, deletes,
//! revivals), while readers `get` random acknowledged Primary keys. Every read is checked against
//! the latest acknowledged version of its document, and a final pass reads them all. Each tick
//! appends one CSV row of engine metrics, budgets and process RSS; tick 0 is taken before the
//! Shard opens, as the RSS baseline.
use crate::dataset::splitmix;
use serde::Deserialize;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::clock::SystemClock;
use thoth_engine::config::{EngineConfig, Pool};
use thoth_engine::fs::Fs;
use thoth_engine::log::{metric_names, Revision, Shard, ShardIdentity};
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
    #[serde(deserialize_with = "thoth_engine::config::byte_size::deserialize")]
    pub payload_bytes: usize,
    pub vector_dims: usize,
    pub ingest_threads: usize,
    pub get_threads: usize,
    /// After every this many new Batches, a writer rewrites one of its earlier Batches: each
    /// document gets a new version, is deleted, or, if deleted, revived. 0 = insert only.
    pub rewrite_every: u64,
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
            rewrite_every: 4,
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
        // payload_bytes may be 0: the payload still holds the document's pk and version.
        if [c.docs, c.batch_docs].contains(&0)
            || [c.vector_dims, c.ingest_threads].contains(&0)
            || c.tick_interval.is_zero()
        {
            return Err(
                "docs, batch_docs, vector_dims, ingest_threads and tick_interval must be > 0"
                    .into(),
            );
        }
        Ok(c)
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Report {
    pub docs_acked: u64,
    /// Acknowledged rewrite Batches (new versions, deletes, revivals).
    pub rewrites_acked: u64,
    /// Reads checked during ingest, then the final pass over every document.
    pub gets: u64,
    /// A live document read as absent.
    pub misses: u64,
    /// An older version of a document came back.
    pub stale: u64,
    /// A deleted document came back.
    pub resurrected: u64,
    /// Bytes that match no version of the document.
    pub mismatches: u64,
    pub ingest_seconds: f64,
    pub ticks: u64,
    /// Most `pk_directory_stall_seconds` seen at any tick.
    pub max_stall_seconds: f64,
    /// Pools seen above their budget at some tick, with the most bytes seen.
    pub over_budget: Vec<(String, u64, u64)>,
}

impl Report {
    /// Why the gate fails; empty when it passes.
    pub fn gate_failures(&self) -> Vec<String> {
        let mut out = Vec::new();
        for (what, n) in [
            ("misses", self.misses),
            ("stale reads", self.stale),
            ("resurrected reads", self.resurrected),
            ("mismatches", self.mismatches),
        ] {
            if n > 0 {
                out.push(format!("{n} {what}"));
            }
        }
        if self.max_stall_seconds > 0.0 {
            out.push(format!(
                "PK directory write stall of {:.3} s",
                self.max_stall_seconds
            ));
        }
        for (pool, bytes, budget) in &self.over_budget {
            out.push(format!(
                "pool {pool} at {bytes} bytes over its {budget} budget"
            ));
        }
        out
    }
}

pub(crate) fn pk(doc: u64) -> Vec<u8> {
    format!("doc-{doc:010}").into_bytes()
}

/// Deterministic content of `version` of document `doc`: (payload, vector).
fn content(c: &IngestGetConfig, doc: u64, version: u64) -> (Vec<u8>, Vec<f32>) {
    let mut x = c.seed ^ doc.wrapping_mul(0xA24B_AED4_963E_E407) ^ version << 48;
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
        (3, ciborium::Value::Integer(version.into())),
    ]);
    let vector = (0..c.vector_dims)
        .map(|_| {
            x = splitmix(x);
            (x >> 40) as f32 / (1u64 << 24) as f32 - 0.5
        })
        .collect();
    (payload, vector)
}

pub(crate) fn put(c: &IngestGetConfig, doc: u64, version: u64) -> RecordBody {
    let (payload, values) = content(c, doc, version);
    RecordBody::Put(Put {
        pk: pk(doc),
        vectors: vec![InlineVector::f32(VECTOR_FIELD, values)],
        payload_encoding: PayloadEncoding::Cbor,
        payload,
    })
}

/// Per-document model state: `version << 2 | deleted << 1 | in_flight`; 0 = never acknowledged.
/// Only the writer that inserted a document mutates it. It sets `in_flight` before appending and
/// stores the new state after the ack (Release), so a reader that sees the same settled state
/// before and after its `get` (Acquire) knows exactly what the read must return.
struct Doc(AtomicU64);

const IN_FLIGHT: u64 = 1;
const DELETED: u64 = 2;

fn version(state: u64) -> u64 {
    state >> 2
}

struct Counters {
    gets: AtomicU64,
    misses: AtomicU64,
    stale: AtomicU64,
    resurrected: AtomicU64,
    mismatches: AtomicU64,
}

fn matches(c: &IngestGetConfig, doc: u64, version: u64, r: &Revision) -> bool {
    let (payload, values) = content(c, doc, version);
    r.pk == pk(doc)
        && r.payload == payload
        && r.vectors == [InlineVector::f32(VECTOR_FIELD, values)]
}

fn get(shard: &Shard, doc: u64) -> Result<Option<Revision>, String> {
    shard
        .get(&pk(doc))
        .map_err(|e| format!("get doc {doc}: {e}"))
}

/// Checks a read of `doc` against its settled `state`, counting what is wrong.
fn verify(c: &IngestGetConfig, doc: u64, state: u64, got: Option<Revision>, n: &Counters) {
    n.gets.fetch_add(1, Ordering::Relaxed);
    let v = version(state);
    let counter = match (got, state & DELETED != 0) {
        (None, true) => return,
        (None, false) => &n.misses,
        (Some(_), true) => &n.resurrected,
        (Some(r), false) if matches(c, doc, v, &r) => return,
        (Some(r), false) if (1..v).any(|old| matches(c, doc, old, &r)) => &n.stale,
        (Some(_), false) => &n.mismatches,
    };
    counter.fetch_add(1, Ordering::Relaxed);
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
    let mut cols = [
        "tick",
        "elapsed_s",
        "docs_acked",
        "rewrites_acked",
        "gets",
        "committed_seq",
        "pk_directory_seq",
        "pk_lag_seqs",
        "pk_stall_seconds",
        "get_p50_s",
        "get_p99_s",
        "rss_bytes",
    ]
    .map(String::from)
    .to_vec();
    for p in Pool::ALL {
        cols.push(format!("pool_{}_bytes", p.name()));
        cols.push(format!("pool_{}_budget_bytes", p.name()));
    }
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
    let started = Instant::now();
    writeln!(csv, "{}", csv_header()).map_err(|e| e.to_string())?;
    // The model is written through before the baseline, so the baseline holds it whole.
    let state: Vec<Doc> = (0..c.docs).map(|_| Doc(AtomicU64::new(0))).collect();
    // Tick 0: the RSS baseline before the Shard opens.
    let baseline = [
        "0".to_string(),
        "0.000".into(),
        "0".into(),
        "0".into(),
        "0".into(),
        "0".into(),
        "0".into(),
        "0".into(),
        "0".into(),
        "0".into(),
        "0".into(),
        rss_bytes().unwrap_or(0).to_string(),
    ];
    let budgets: Vec<u64> = Pool::ALL.iter().map(|p| p.budget_bytes(&engine)).collect();
    let mut row0 = baseline.to_vec();
    for b in &budgets {
        row0.push("0".into());
        row0.push(b.to_string());
    }
    writeln!(csv, "{}", row0.join(",")).map_err(|e| e.to_string())?;

    let shard = telemetry.in_scope(|| {
        record_pool_budgets(&engine);
        Shard::open(fs, dir, IDENTITY, engine, Arc::new(SystemClock))
    });
    let shard = shard.map_err(|e| format!("open: {e}"))?;
    let batches = c.docs.div_ceil(c.batch_docs);
    let docs_of = |b: u64| b * c.batch_docs..((b + 1) * c.batch_docs).min(c.docs);
    let next_batch = AtomicU64::new(0);
    let docs_acked = AtomicU64::new(0);
    let rewrites_acked = AtomicU64::new(0);
    let done = std::sync::atomic::AtomicBool::new(false);
    let n = Counters {
        gets: AtomicU64::new(0),
        misses: AtomicU64::new(0),
        stale: AtomicU64::new(0),
        resurrected: AtomicU64::new(0),
        mismatches: AtomicU64::new(0),
    };
    let mut report = Report::default();
    let mut ingest_seconds = 0.0;
    let result: Result<(), String> = std::thread::scope(|s| {
        let ingest: Vec<_> = (0..c.ingest_threads)
            .map(|t| {
                let (shard, state, next_batch) = (&shard, &state, &next_batch);
                let (docs_acked, rewrites_acked) = (&docs_acked, &rewrites_acked);
                s.spawn(move || -> Result<(), String> {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .build()
                        .map_err(|e| e.to_string())?;
                    let append = |op: String, batch: Vec<RecordBody>| {
                        rt.block_on(shard.append_batch(op.clone().into_bytes(), batch))
                            .map_err(|e| format!("{op}: {e}"))
                    };
                    let mut x = c.seed ^ (t as u64 + 1) << 40;
                    let mut own = Vec::new();
                    loop {
                        let b = next_batch.fetch_add(1, Ordering::Relaxed);
                        if b >= batches {
                            return Ok(());
                        }
                        append(format!("b{b}"), docs_of(b).map(|d| put(c, d, 1)).collect())?;
                        for d in docs_of(b) {
                            // Release: a reader that sees the state reads after the ack.
                            state[d as usize].0.store(1 << 2, Ordering::Release);
                        }
                        docs_acked.fetch_add(docs_of(b).count() as u64, Ordering::Relaxed);
                        own.push(b);
                        if c.rewrite_every == 0
                            || !(own.len() as u64).is_multiple_of(c.rewrite_every)
                        {
                            continue;
                        }
                        x = splitmix(x);
                        let target = own[(x % own.len() as u64) as usize];
                        let mut next = Vec::new();
                        let mut batch = Vec::new();
                        for d in docs_of(target) {
                            let s = state[d as usize].0.load(Ordering::Relaxed);
                            x = splitmix(x);
                            let ns = if s & DELETED == 0 && x.is_multiple_of(3) {
                                batch.push(RecordBody::DeleteById { pk: pk(d) });
                                s | DELETED
                            } else {
                                let v = version(s) + 1;
                                batch.push(put(c, d, v));
                                v << 2
                            };
                            state[d as usize].0.store(s | IN_FLIGHT, Ordering::Release);
                            next.push((d, ns));
                        }
                        append(format!("r{b}"), batch)?;
                        for (d, ns) in next {
                            state[d as usize].0.store(ns, Ordering::Release);
                        }
                        rewrites_acked.fetch_add(1, Ordering::Relaxed);
                    }
                })
            })
            .collect();
        let readers: Vec<_> = (0..c.get_threads)
            .map(|t| {
                let (shard, n, state, done) = (&shard, &n, &state, &done);
                s.spawn(move || -> Result<(), String> {
                    let mut x = c.seed ^ (t as u64 + 1) << 32;
                    while !done.load(Ordering::Relaxed) {
                        x = splitmix(x);
                        let doc = x % c.docs;
                        // Acquire: pairs with the writer's Release after each ack.
                        let before = state[doc as usize].0.load(Ordering::Acquire);
                        if before == 0 || before & IN_FLIGHT != 0 {
                            std::thread::yield_now();
                            continue;
                        }
                        let got = get(shard, doc)?;
                        if state[doc as usize].0.load(Ordering::Acquire) != before {
                            continue; // rewritten during the read: either answer is allowed
                        }
                        verify(c, doc, before, got, n);
                    }
                    Ok(())
                })
            })
            .collect();
        let mut sample = |report: &mut Report| -> Result<(), String> {
            report.ticks += 1;
            let snap = telemetry.snapshot();
            let gauge = |name: &str| snap.gauge(name, &[]).unwrap_or(0.0);
            let get = snap.histogram(metric_names::GET_SECONDS, &[]);
            let stall = gauge(metric_names::PK_STALL_SECONDS);
            report.max_stall_seconds = report.max_stall_seconds.max(stall);
            let mut row = vec![
                report.ticks.to_string(),
                format!("{:.3}", started.elapsed().as_secs_f64()),
                docs_acked.load(Ordering::Relaxed).to_string(),
                rewrites_acked.load(Ordering::Relaxed).to_string(),
                n.gets.load(Ordering::Relaxed).to_string(),
                shard.committed_seq().to_string(),
                shard.pk_directory_seq().to_string(),
                snap.gauge(
                    metric_names::PK_DIRECTORY_LAG,
                    &[("shard", &IDENTITY.label())],
                )
                .unwrap_or(0.0)
                .to_string(),
                stall.to_string(),
                get.map_or(0.0, |h| h.p50).to_string(),
                get.map_or(0.0, |h| h.p99).to_string(),
                rss_bytes().unwrap_or(0).to_string(),
            ];
            for (p, &budget) in Pool::ALL.iter().zip(&budgets) {
                let bytes = snap.pool_bytes(*p).unwrap_or(0);
                if bytes > budget {
                    let name = p.name().to_string();
                    match report.over_budget.iter_mut().find(|o| o.0 == name) {
                        Some(o) => o.1 = o.1.max(bytes),
                        None => report.over_budget.push((name, bytes, budget)),
                    }
                }
                row.push(bytes.to_string());
                row.push(budget.to_string());
            }
            writeln!(csv, "{}", row.join(",")).map_err(|e| e.to_string())
        };
        let mut last = Instant::now();
        while !ingest.iter().all(|h| h.is_finished()) {
            std::thread::sleep(Duration::from_millis(5).min(c.tick_interval));
            if last.elapsed() >= c.tick_interval {
                last = Instant::now();
                sample(&mut report)?;
            }
        }
        ingest_seconds = started.elapsed().as_secs_f64();
        let ingest_result = ingest.into_iter().try_for_each(|h| h.join().unwrap());
        done.store(true, Ordering::Relaxed);
        let read_result = readers.into_iter().try_for_each(|h| h.join().unwrap());
        sample(&mut report)?;
        ingest_result.and(read_result)
    });
    result?;
    // Final pass: every document reads back as its last acknowledged version, or as deleted.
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
                        let st = state[d as usize].0.load(Ordering::Acquire);
                        verify(c, d, st, get(&shard, d)?, &n);
                    }
                })
            })
            .collect();
        workers.into_iter().try_for_each(|h| h.join().unwrap())
    })?;
    Ok(Report {
        docs_acked: docs_acked.load(Ordering::Relaxed),
        rewrites_acked: rewrites_acked.load(Ordering::Relaxed),
        gets: n.gets.load(Ordering::Relaxed),
        misses: n.misses.load(Ordering::Relaxed),
        stale: n.stale.load(Ordering::Relaxed),
        resurrected: n.resurrected.load(Ordering::Relaxed),
        mismatches: n.mismatches.load(Ordering::Relaxed),
        ingest_seconds,
        ..report
    })
}
