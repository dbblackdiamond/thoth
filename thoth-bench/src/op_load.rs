//! One kind of request, writes, exact gets or searches, against a running Server's Collection
//! (thoth-ng-5eyq.15): `users` clients each sending its next request when its last is answered
//! (at most one per `cycle`, none for a zero cycle), or requests due at `rate` a second whatever
//! the answers (open loop, at most `max_in_flight` in flight, the rest dropped and counted), for
//! `duration`, until `requests` were sent, or until `stop_file` exists. Requests go to the URLs
//! in turn. Nothing is resent:
//! every answer, 429 and 503 among them, is counted by its status, so a run across a failure
//! shows when each kind stopped and came back. With `timeline`, each request is one JSON line
//! when answered: its kind, when it was sent and answered (Unix seconds), its status, and for a
//! write the Seqs it was given, for a search what each Shard's part covered and the age of the
//! Confirmation it was answered under (`analyze.py` in `scripts/repl-measures` reads them).
//!
//! - A write stores `batch_docs` new documents under a new Op id: Primary keys `w<run>-<n>`, the
//!   set's rows from `first_row` on, modulo its rows, so a write never replaces a document; with
//!   `pk_prefix`, `<prefix><first_row + n>`, as the api workload names rows (`doc-`), for gets.
//! - A get reads `doc-<x>`, `x` drawn at random below `docs`: the documents the api workload
//!   stored.
//! - A search is a `mode` query of the set (as `search-load`'s), with `allow_stale` if asked.
use crate::api::{f16_base64, json, nearest_rank, runtime, Http, Job, Next, OpenLoop, Tally};
use crate::dataset::splitmix;
use crate::search_load::{Mode, TIMEOUT};
use crate::soak::{RealConfig, RealSet};
use hyper::body::Bytes;
use hyper::Method;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Write,
    Get,
    Search,
}

impl std::str::FromStr for Kind {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "write" => Ok(Self::Write),
            "get" => Ok(Self::Get),
            "search" => Ok(Self::Search),
            _ => Err(format!("--kind: {s} is not write, get or search")),
        }
    }
}

/// How requests are paced.
#[derive(Debug, Clone, PartialEq)]
pub enum Pace {
    /// Closed loop: each user sends its next request when its last is answered, at most one per
    /// cycle (zero: at once).
    Users { users: usize, cycle: Duration },
    /// Open loop: request `n` due at `n / rate` seconds.
    Rate { rate: f64, max_in_flight: usize },
}

#[derive(Debug, Clone)]
pub struct Params {
    /// The Servers' API listeners, sent to in turn.
    pub urls: Vec<String>,
    pub key_file: PathBuf,
    pub tenant: String,
    pub collection: String,
    pub set: PathBuf,
    pub kind: Kind,
    pub pace: Pace,
    pub duration: Duration,
    /// Most requests sent; `None`: as many as `duration` allows.
    pub requests: Option<u64>,
    /// Write: documents a request.
    pub batch_docs: u64,
    /// Write: the set's row of the first document.
    pub first_row: u64,
    /// Write: Primary keys `<pk_prefix><first_row + n>`, not `w<run>-<n>`.
    pub pk_prefix: Option<String>,
    /// Get: Primary keys `doc-0` to `doc-<docs - 1>`.
    pub docs: u64,
    /// Search.
    pub mode: Mode,
    pub allow_stale: bool,
    pub top_k: usize,
    pub seed: u64,
    /// One JSON line per request, appended.
    pub timeline: Option<PathBuf>,
    /// No request is sent once this file exists: how a script ends a run it started in the
    /// background, its summary and timeline written.
    pub stop_file: Option<PathBuf>,
}

/// A run, with its parameters.
#[derive(Debug, Serialize)]
pub struct Summary {
    pub kind: Kind,
    pub urls: Vec<String>,
    pub collection: String,
    /// `users N, cycle S s` or `rate R/s, max_in_flight M`.
    pub pace: String,
    pub duration_s: f64,
    /// From the first send until the last answer.
    pub seconds: f64,
    pub requests: u64,
    pub successful: u64,
    pub successful_per_s: f64,
    /// Every answer by status (`200`, `429`, `503`, ...), `transport error` or `timeout`.
    pub status: BTreeMap<String, u64>,
    /// Open loop: requests due while `max_in_flight` were in flight, not sent.
    pub dropped: u64,
    /// Of the successful requests, from the send.
    pub latency_ms: Latency,
    /// Write: documents stored, and the bytes of the request bodies answered 200.
    pub documents: u64,
    pub documents_per_s: f64,
    pub body_bytes: u64,
    /// Search: the Shard parts of the successful searches answered within the Freshness bound,
    /// those answered stale (`failover`), and the age of the Confirmation each fresh part of a
    /// replicated Shard was answered under, when its Replica selected its view.
    pub fresh_parts: u64,
    pub stale_parts: u64,
    pub confirmation_age_ms: Latency,
}

/// Milliseconds, nearest rank; all 0 without a sample.
#[derive(Debug, Default, PartialEq, Serialize)]
pub struct Latency {
    pub samples: u64,
    pub mean: f64,
    pub p50: f64,
    pub p90: f64,
    pub p99: f64,
    pub p999: f64,
    pub max: f64,
}

impl Latency {
    fn of(mut ms: Vec<f64>) -> Self {
        if ms.is_empty() {
            return Self::default();
        }
        ms.sort_unstable_by(f64::total_cmp);
        let at = |q| nearest_rank(&ms, q);
        Self {
            samples: ms.len() as u64,
            mean: ms.iter().sum::<f64>() / ms.len() as f64,
            p50: at(0.5),
            p90: at(0.9),
            p99: at(0.99),
            p999: at(0.999),
            max: at(1.0),
        }
    }
}

/// What the requests counted, as they were answered.
#[derive(Default)]
struct Counts {
    latencies_ms: Vec<f64>,
    status: BTreeMap<String, u64>,
    documents: u64,
    body_bytes: u64,
    fresh_parts: u64,
    stale_parts: u64,
    ages_ms: Vec<f64>,
}

/// What a write's answer says of each Shard's part.
#[derive(Deserialize)]
struct Committed {
    shards: Vec<CommittedShard>,
}

#[derive(Deserialize)]
struct CommittedShard {
    shard: u32,
    first_seq: u64,
    last_seq: u64,
}

/// What a search's answer says of each Shard's part.
#[derive(Deserialize)]
struct Searched {
    freshness: Vec<Part>,
    #[serde(default)]
    failover: Option<Vec<Stale>>,
}

#[derive(Deserialize)]
struct Part {
    shard: u32,
    indexed_seq: u64,
    committed_seq: u64,
    visibility_seq: u64,
    #[serde(default)]
    replica: Option<String>,
    #[serde(default)]
    confirmation_age_ms: Option<u64>,
}

#[derive(Deserialize)]
struct Stale {
    shard: u32,
    #[serde(default)]
    replica: Option<String>,
    confirmation_age_ms: Option<u64>,
    applied_seq: u64,
    indexed_seq: u64,
    visibility_seq: u64,
}

/// Unix seconds, to the microsecond.
fn epoch() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

/// A Node's id as a timeline names it: its last 8 hex digits, enough among a few Nodes (its first
/// ones are the time it was made, alike for Nodes made together).
fn short(id: &Option<String>) -> Option<String> {
    id.as_ref()
        .map(|id| id[id.len().saturating_sub(8)..].to_owned())
}

/// The fields of a timeline line `answer` adds, for `kind`; counts what it says in `counts`.
fn read_answer(kind: Kind, body: &[u8], counts: &mut Counts) -> serde_json::Value {
    match kind {
        Kind::Write => match serde_json::from_slice::<Committed>(body) {
            Ok(c) => {
                let seqs: Vec<_> = (c.shards.iter())
                    .map(|s| [s.shard as u64, s.first_seq, s.last_seq])
                    .collect();
                serde_json::json!({ "seq": seqs })
            }
            Err(_) => serde_json::json!({}),
        },
        Kind::Get => serde_json::json!({}),
        Kind::Search => match serde_json::from_slice::<Searched>(body) {
            Ok(s) => {
                let stale = s.failover.unwrap_or_default();
                counts.stale_parts += stale.len() as u64;
                let is_stale = |shard| stale.iter().any(|f| f.shard == shard);
                let mut parts = Vec::with_capacity(s.freshness.len());
                for p in &s.freshness {
                    if !is_stale(p.shard) {
                        counts.fresh_parts += 1;
                        if let Some(age) = p.confirmation_age_ms {
                            counts.ages_ms.push(age as f64);
                        }
                    }
                    parts.push(serde_json::json!([
                        p.shard,
                        short(&p.replica),
                        p.committed_seq,
                        p.indexed_seq,
                        p.visibility_seq,
                        p.confirmation_age_ms
                    ]));
                }
                // What each stale part covered, as `f` says of a fresh one.
                let flagged: Vec<_> = (stale.iter())
                    .map(|f| {
                        let (age, seqs) = (f.confirmation_age_ms, [f.applied_seq, f.indexed_seq]);
                        let id = short(&f.replica);
                        serde_json::json!([f.shard, id, age, seqs[0], seqs[1], f.visibility_seq])
                    })
                    .collect();
                serde_json::json!({ "f": parts, "fo": flagged })
            }
            Err(_) => serde_json::json!({}),
        },
    }
}

struct Run {
    p: Params,
    set: RealSet,
    http: Http,
    key_urls: Vec<String>,
    /// In every write's Primary keys and Op ids, so none repeats an earlier run's.
    run: u64,
    rows: u64,
    counts: Mutex<Counts>,
    timeline: Option<Mutex<std::io::BufWriter<std::fs::File>>>,
}

impl Run {
    /// Request `n`'s method, URL, Op id and body.
    fn request(&self, n: u64) -> Result<(Method, String, Option<String>, Bytes), String> {
        let base = &self.key_urls[n as usize % self.key_urls.len()];
        let p = &self.p;
        let mut r = splitmix(p.seed ^ n.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        Ok(match p.kind {
            Kind::Write => {
                let mut documents = Vec::with_capacity(p.batch_docs as usize);
                for j in 0..p.batch_docs {
                    let row = (p.first_row + n * p.batch_docs + j) % self.rows;
                    let text = match self.set.text(row) {
                        Some(text) => text?,
                        None => format!("document {row}"),
                    };
                    let pk = match &p.pk_prefix {
                        Some(prefix) => format!("{prefix}{}", p.first_row + n * p.batch_docs + j),
                        None => format!("w{:x}-{}", self.run, n * p.batch_docs + j),
                    };
                    documents.push(serde_json::json!({
                        "pk": pk,
                        "fields": { "text": text, "cohort": row % 10 },
                        "vectors": { "embedding": f16_base64(self.set.vector(row)) },
                    }));
                }
                let body = json(&serde_json::json!({ "documents": documents }));
                let op_id = format!("op-{:x}-{n}", self.run);
                (Method::POST, format!("{base}/documents"), Some(op_id), body)
            }
            Kind::Get => {
                r %= p.docs;
                let url = format!("{base}/documents/doc-{r}");
                (Method::GET, url, None, Bytes::new())
            }
            Kind::Search => {
                let x = r % self.set.vectors.queries.rows() as u64;
                let text = (p.mode != Mode::Vector).then(|| {
                    let title = self.set.query_text(x).expect("opened with text");
                    serde_json::json!({ "query": title })
                });
                let vector = (p.mode != Mode::Bm25).then(|| {
                    serde_json::json!({ "field": "embedding", "values": f16_base64(self.set.query(x)) })
                });
                let mut search = serde_json::json!({ "top_k": p.top_k });
                if let Some(text) = text {
                    search["text"] = text;
                }
                if let Some(vector) = vector {
                    search["vector"] = vector;
                }
                if p.allow_stale {
                    search["allow_stale"] = true.into();
                }
                (Method::POST, format!("{base}/search"), None, json(&search))
            }
        })
    }

    /// Sends request `n` once and counts its answer: whether it was answered 200.
    async fn send(self: Arc<Self>, n: u64) -> bool {
        let (method, url, op_id, body) = match self.request(n) {
            Ok(request) => request,
            Err(e) => {
                eprintln!("op-load: request {n}: {e}");
                return false;
            }
        };
        let bytes = body.len() as u64;
        let (t0, sent) = (epoch(), Instant::now());
        let send = self.http.send(method, &url, op_id.as_deref(), body);
        let answer = tokio::time::timeout(TIMEOUT, send).await;
        let ms = sent.elapsed().as_secs_f64() * 1e3;
        let mut counts = self.counts.lock().unwrap();
        let (status, fields) = match &answer {
            Ok(Ok(a)) if a.status == 200 => {
                counts.latencies_ms.push(ms);
                if self.p.kind == Kind::Write {
                    counts.documents += self.p.batch_docs;
                    counts.body_bytes += bytes;
                }
                (
                    "200".to_owned(),
                    read_answer(self.p.kind, &a.body, &mut counts),
                )
            }
            Ok(Ok(a)) => (a.status.to_string(), serde_json::json!({})),
            Ok(Err(_)) => ("transport error".to_owned(), serde_json::json!({})),
            Err(_) => ("timeout".to_owned(), serde_json::json!({})),
        };
        *counts.status.entry(status.clone()).or_default() += 1;
        drop(counts);
        if let Some(timeline) = &self.timeline {
            let mut line = serde_json::json!({
                "k": self.p.kind,
                "t0": (t0 * 1e6).round() / 1e6,
                "t1": ((t0 + ms / 1e3) * 1e6).round() / 1e6,
                "st": status,
                "u": n as usize % self.key_urls.len(),
            });
            if let (Some(line), Some(fields)) = (line.as_object_mut(), fields.as_object()) {
                line.extend(fields.clone());
            }
            if self.p.kind == Kind::Search && self.p.allow_stale {
                line["as"] = true.into();
            }
            let mut out = timeline.lock().unwrap();
            if let Err(e) = writeln!(out, "{line}") {
                eprintln!("op-load: the timeline: {e}");
            }
        }
        status == "200"
    }
}

/// Runs the load `p` describes.
pub fn run(p: &Params) -> Result<Summary, String> {
    let fbin = |f: &str| {
        let path = p.set.join(f);
        crate::vectors::Fbin::open(&path).map_err(|e| format!("{}: {e}", path.display()))
    };
    let (base, queries) = (fbin("base.fbin")?, fbin("queries.fbin")?);
    let rows = base.rows() as u64;
    // Writes need the text of every row they may take; searches only the queries' titles.
    let text = match p.kind {
        Kind::Write => p.set.join("corpus.jsonl").exists() && p.set.join("queries.jsonl").exists(),
        Kind::Get => false,
        Kind::Search => p.mode != Mode::Vector,
    };
    let docs = if p.kind == Kind::Write && text {
        rows
    } else {
        0
    };
    let real = RealConfig {
        dir: p.set.clone(),
        text,
    };
    let set = RealSet::open(&real, docs, queries.dims())?;
    let keys = std::fs::read_to_string(&p.key_file)
        .map_err(|e| format!("{}: {e}", p.key_file.display()))?;
    let key = keys.lines().next().unwrap_or_default().trim();
    // Every send names its whole URL, so one client serves every Server.
    let http = Http::new("", &p.tenant, key);
    let key_urls = (p.urls.iter())
        .map(|base| {
            let base = base.trim_end_matches('/');
            format!("{base}{}/{}", http.collections, p.collection)
        })
        .collect();
    let timeline = match &p.timeline {
        Some(path) => {
            let file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path);
            let file = file.map_err(|e| format!("{}: {e}", path.display()))?;
            Some(Mutex::new(std::io::BufWriter::new(file)))
        }
        None => None,
    };
    let run = Arc::new(Run {
        p: p.clone(),
        set,
        http,
        key_urls,
        run: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64),
        rows,
        counts: Mutex::default(),
        timeline,
    });
    let client = runtime("client")?;
    let sent = Arc::new(AtomicU64::new(0));
    let deadline = Instant::now() + p.duration;
    let next: Next = {
        let (run, sent, cap) = (Arc::clone(&run), Arc::clone(&sent), p.requests);
        let stop = p.stop_file.clone();
        Arc::new(move || {
            let n = sent.fetch_add(1, Ordering::Relaxed);
            let stopped = stop.as_ref().is_some_and(|f| f.exists());
            if cap.is_some_and(|cap| n >= cap) || Instant::now() >= deadline || stopped {
                return None;
            }
            Some(Box::pin(Arc::clone(&run).send(n)) as Job)
        })
    };
    let since = Instant::now();
    let tally: Arc<Mutex<Tally>> = Arc::default();
    let pace = match &p.pace {
        Pace::Users { users, cycle } => {
            client.block_on(crate::search_load::users_loop(
                *users, *cycle, deadline, next,
            ));
            format!("users {users}, cycle {} s", cycle.as_secs_f64())
        }
        Pace::Rate {
            rate,
            max_in_flight,
        } => {
            let o = OpenLoop {
                rate: *rate,
                duration: p.duration,
                max_in_flight: *max_in_flight,
            };
            client.block_on(crate::api::open_loop(&o, &tally, next));
            format!("rate {rate}/s, max_in_flight {max_in_flight}")
        }
    };
    let seconds = since.elapsed().as_secs_f64();
    if let Some(timeline) = &run.timeline {
        timeline
            .lock()
            .unwrap()
            .flush()
            .map_err(|e| e.to_string())?;
    }
    let c = std::mem::take(&mut *run.counts.lock().unwrap());
    let successful = c.latencies_ms.len() as u64;
    let dropped = tally.lock().unwrap().dropped;
    Ok(Summary {
        kind: p.kind,
        urls: p.urls.clone(),
        collection: p.collection.clone(),
        pace,
        duration_s: p.duration.as_secs_f64(),
        seconds,
        requests: c.status.values().sum(),
        successful,
        successful_per_s: successful as f64 / seconds.max(1e-9),
        status: c.status,
        dropped,
        latency_ms: Latency::of(c.latencies_ms),
        documents: c.documents,
        documents_per_s: c.documents as f64 / seconds.max(1e-9),
        body_bytes: c.body_bytes,
        fresh_parts: c.fresh_parts,
        stale_parts: c.stale_parts,
        confirmation_age_ms: Latency::of(c.ages_ms),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_search_answer_counts_fresh_and_stale_parts_and_the_ages_of_the_fresh() {
        let mut counts = Counts::default();
        let body = br#"{"hits":[],"incomplete":false,"freshness":[
            {"shard":1,"indexed_seq":7,"committed_seq":9,"visibility_seq":6,
             "replica":"01a29e87-6c29-7503-b1c3-f84cb3b303ca","confirmation_age_ms":120},
            {"shard":2,"indexed_seq":3,"committed_seq":3,"visibility_seq":3,
             "replica":"01a29e87-6c1c-744d-8a74-706e2a314a97"}],
            "failover":[{"shard":2,"replica":"01a29e87-6c1c-744d-8a74-706e2a314a97",
             "confirmation_age_ms":null,"applied_seq":4,"indexed_seq":3,"visibility_seq":2}]}"#;
        let line = read_answer(Kind::Search, body, &mut counts);
        assert_eq!((counts.fresh_parts, counts.stale_parts), (1, 1));
        assert_eq!(counts.ages_ms, [120.0]);
        // Named by their ids' last 8 hex digits: their first are alike.
        let fresh = serde_json::json!([1, "b3b303ca", 9, 7, 6, 120]);
        assert_eq!(line["f"][0], fresh);
        let stale = serde_json::json!([2, "2a314a97", null, 4, 3, 2]);
        assert_eq!(line["fo"][0], stale);

        // A Collection of one copy: no Replica, no age, no failover member.
        let mut counts = Counts::default();
        let body = br#"{"hits":[],"incomplete":false,"freshness":[
            {"shard":1,"indexed_seq":5,"committed_seq":5,"visibility_seq":5}]}"#;
        let line = read_answer(Kind::Search, body, &mut counts);
        assert_eq!((counts.fresh_parts, counts.stale_parts), (1, 0));
        assert!(counts.ages_ms.is_empty());
        assert_eq!(line["f"][0], serde_json::json!([1, null, 5, 5, 5, null]));

        let body = br#"{"shards":[{"shard":1,"documents":2,"first_seq":4,"last_seq":7}]}"#;
        let line = read_answer(Kind::Write, body, &mut counts);
        assert_eq!(line["seq"], serde_json::json!([[1, 4, 7]]));
    }
}
