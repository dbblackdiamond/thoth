//! The `api` workload (thoth-ng-mzk2.18): a thoth Server driven over HTTP, as a client sees it.
//! It creates a Collection, ingests a real set's rows ([`RealSet`]) through the batch endpoint,
//! waits until every Shard's Segments index what it committed, then searches. Ingest and search
//! each run closed loop (N clients, each sending when its last request is answered: the peak
//! throughput), then open loop (requests due at a fixed rate, each timed from when it was due,
//! so the time a request queues behind slow answers is counted, not hidden). The Server is
//! in-process on its own runtime, for smoke runs and the test, or the one at `server.url`.
use crate::dataset::{splitmix, Dataset};
use crate::soak::{exact_nearest_by, recall, RealConfig, RealSet, RECALL_QUERIES};
use crate::vectors::{read_ibin, truth_file};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::{Method, Request};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::RealFs;
use thoth_engine::telemetry::Telemetry;
use thoth_format::Metric;
use thoth_server::{Server, ServerError};
use tokio::runtime::Runtime;
use tokio::task::{JoinHandle, JoinSet};

/// The Collection the workload creates and fills.
const COLLECTION: &str = "bench";
/// The in-process Server's management key.
const LOCAL_KEY: &str = "bench-management-key";
/// Bytes of a generated document's text and the words it draws from: the soak's defaults.
const TEXT_BYTES: usize = 1000;
const VOCAB: usize = 50_000;
/// Most documents the recall's truth is computed over when no ground-truth file fits: one pass
/// over their rows for [`RECALL_QUERIES`] queries, a few seconds.
const EXACT_TRUTH_MAX_DOCS: u64 = 100_000;

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ApiConfig {
    /// Holds `base.fbin` and `queries.fbin`. With `corpus.jsonl` and `queries.jsonl` too, the
    /// documents' text and the text queries are theirs; else both are generated. Required.
    pub dataset_dir: PathBuf,
    /// Documents to ingest, closed loop then open loop. Document `i` is `base.fbin` row `i`.
    pub docs: u64,
    pub dims: usize,
    pub shards: u32,
    /// Document `i`'s `cohort` is `i % cohorts`: a filtered search matches one in `cohorts`.
    pub cohorts: u64,
    pub batch_docs: u64,
    /// How documents' and queries' vectors are written.
    pub vector_form: VectorForm,
    pub top_k: usize,
    pub seed: u64,
    pub server: Target,
    pub ingest: IngestConfig,
    pub search: SearchConfig,
    /// How long the Shards may take to index what they committed, after ingest.
    #[serde(with = "humantime_serde")]
    pub searchable_timeout: Duration,
    /// Least vector recall@10, judged when it is measured.
    pub min_recall_at_10: f64,
    /// When a truth applies, the recall pass also runs at each of these `vector.nprobe` values
    /// (1 to 512), after the default-width pass (thoth-ng-aywd.1). Empty: only that pass.
    pub recall_nprobes: Vec<u32>,
    /// The Collection exists at `server.url` and holds rows `0..docs`, stored by an earlier run:
    /// no create and no ingest, only the wait until searchable, the searches and the recall
    /// (spread-bar measures one ingest before and after Moves, thoth-ng-yyyx.66.1).
    pub existing: bool,
    /// The `bench` Collection's `data_replicas`: above 1, each Shard runs a Replication group of
    /// that many Data Replicas, each on its own Node (thoth-ng-5eyq.15). Sent only above 1, so a
    /// Server without replication is sent the declaration it always was.
    pub data_replicas: u32,
    /// Its `search_replicas`: the Replicas of each Shard, Data Replicas included; above
    /// `data_replicas`, Search-only Replicas. Sent only when set.
    pub search_replicas: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VectorForm {
    /// Base64 of little-endian 16-bit floats.
    Base64,
    /// A JSON array of numbers.
    Array,
}

/// The Server to drive: the one at `url`, or without it one started in-process.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Target {
    /// `http://host:port`, the Server's API listener.
    pub url: Option<String>,
    /// Holds a management key of the Server at `url` on its first line.
    pub key_file: PathBuf,
    pub tenant: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngestConfig {
    pub closed: ClosedIngest,
    /// Ingests the documents the closed loop left, until none is left or `duration` is over.
    pub open: OpenLoop,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClosedIngest {
    pub clients: usize,
    /// Documents the closed loop ingests; the open loop has the rest of `docs`.
    pub docs: u64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchConfig {
    pub mix: Mix,
    pub closed: ClosedSearch,
    pub open: OpenLoop,
}

/// The weight of each kind of search.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mix {
    pub text: u32,
    pub vector: u32,
    pub hybrid: u32,
    /// A vector search under `cohort == x`.
    pub filtered: u32,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClosedSearch {
    pub clients: usize,
    #[serde(with = "humantime_serde")]
    pub duration: Duration,
}

/// Requests due every `1 / rate` seconds for `duration`. One due while `max_in_flight` are in
/// flight is dropped and counted.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenLoop {
    pub rate: f64,
    #[serde(with = "humantime_serde")]
    pub duration: Duration,
    pub max_in_flight: usize,
}

impl Default for Target {
    fn default() -> Self {
        Self {
            url: None,
            key_file: PathBuf::new(),
            tenant: "default".into(),
        }
    }
}

impl Default for ApiConfig {
    fn default() -> Self {
        let open = |rate, seconds| OpenLoop {
            rate,
            duration: Duration::from_secs(seconds),
            max_in_flight: 64,
        };
        Self {
            dataset_dir: PathBuf::new(),
            docs: 1_000_000,
            dims: 1024,
            shards: 1,
            cohorts: 10,
            batch_docs: 100,
            vector_form: VectorForm::Base64,
            top_k: 10,
            seed: 42,
            server: Target::default(),
            ingest: IngestConfig {
                closed: ClosedIngest {
                    clients: 8,
                    docs: 500_000,
                },
                // 1,000 documents a second: the other 500,000 in 500 s.
                open: open(10.0, 600),
            },
            search: SearchConfig {
                mix: Mix {
                    text: 1,
                    vector: 1,
                    hybrid: 1,
                    filtered: 1,
                },
                closed: ClosedSearch {
                    clients: 8,
                    duration: Duration::from_secs(60),
                },
                open: open(50.0, 60),
            },
            searchable_timeout: Duration::from_secs(600),
            min_recall_at_10: 0.9,
            recall_nprobes: Vec::new(),
            existing: false,
            data_replicas: 1,
            search_replicas: None,
        }
    }
}

impl ApiConfig {
    pub fn from_yaml(yaml: &str) -> Result<Self, String> {
        let c: Self = if yaml.trim().is_empty() {
            Self::default()
        } else {
            serde_yaml_ng::from_str(yaml).map_err(|e| e.to_string())?
        };
        let (i, s) = (&c.ingest, &c.search);
        // A loop of 0 s never sends: its rate and cap do not matter.
        let open = |o: &OpenLoop| {
            o.duration.is_zero() || (o.rate.is_finite() && o.rate > 0.0 && o.max_in_flight > 0)
        };
        let m = &s.mix;
        let checks = [
            (
                !c.dataset_dir.as_os_str().is_empty(),
                "dataset_dir is required",
            ),
            (
                ![c.docs, c.cohorts, c.batch_docs, c.shards.into()].contains(&0)
                    && ![c.dims, c.top_k, i.closed.clients, s.closed.clients].contains(&0),
                "docs, dims, shards, cohorts, batch_docs, top_k and both closed.clients must be > 0",
            ),
            (
                i.closed.docs > 0 && i.closed.docs <= c.docs,
                "ingest.closed.docs must be above 0 and at most docs: the open loop ingests the rest",
            ),
            (
                open(&i.open) && open(&s.open),
                "an open loop's rate and max_in_flight must be > 0, unless its duration is 0s",
            ),
            (
                u64::from(m.text) + u64::from(m.vector) + u64::from(m.hybrid) + u64::from(m.filtered)
                    > 0,
                "search.mix needs a weight above 0",
            ),
            (
                c.server.url.is_none() || !c.server.key_file.as_os_str().is_empty(),
                "server.url needs server.key_file",
            ),
            (
                // The Server's default vector.max_nprobe: catch a typo before a long ingest.
                c.recall_nprobes.iter().all(|n| (1..=512).contains(n)),
                "recall_nprobes must each be 1 to 512",
            ),
            (
                !c.existing || c.server.url.is_some(),
                "existing needs server.url",
            ),
            (
                c.data_replicas > 0 && c.search_replicas.is_none_or(|s| s >= c.data_replicas),
                "data_replicas must be above 0, and search_replicas at least data_replicas",
            ),
        ];
        match checks.iter().find(|(holds, _)| !holds) {
            Some((_, why)) => Err((*why).into()),
            None => Ok(c),
        }
    }
}

/// What a run measured.
#[derive(Debug, Default, Serialize)]
pub struct Report {
    /// `in-process`, or the Server's URL.
    pub server: String,
    /// Documents stored: `base.fbin` rows `0..docs`.
    pub docs: u64,
    /// Documents the workload asked for (its `docs`). More than `docs` when the open loop's
    /// duration ended first.
    pub docs_requested: u64,
    pub ingest: Phase,
    /// How long the Shards took, after ingest, to index what they had committed; `None` when
    /// the run ended before they had (thoth-ng-2pd7).
    pub searchable_seconds: Option<f64>,
    pub search: Phase,
    /// Vector recall@10 over `recall_queries` queries after the search loops; `None` when no
    /// truth fits `docs`.
    pub recall_at_10: Option<f64>,
    pub recall_queries: usize,
    /// `ground truth file`, `exact` (computed over the ingested rows) or `none`.
    pub recall_truth: &'static str,
    /// Recall@10 over the same queries at each of `recall_nprobes` (thoth-ng-aywd.1); omitted
    /// when it is empty or no truth applies.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub recall_at_10_by_nprobe: BTreeMap<u32, f64>,
    /// Why the run failed; empty when it passed.
    pub failures: Vec<String>,
}

#[derive(Debug, Default, Serialize)]
pub struct Phase {
    pub closed: Loop,
    pub open: Loop,
}

#[derive(Debug, Default, Serialize)]
pub struct Loop {
    pub seconds: f64,
    /// Requests answered 200: the throughput and the latencies are theirs.
    pub requests: u64,
    /// Documents stored (ingest).
    pub documents: u64,
    pub requests_per_s: f64,
    pub documents_per_s: f64,
    pub latency_s: Latency,
    /// Every answer by status code; a 429 and the answer to its retry each count.
    pub status: BTreeMap<u16, u64>,
    pub retries_429: u64,
    /// Open loop: requests not sent, `max_in_flight` being in flight when they were due.
    pub dropped: u64,
    pub transport_errors: u64,
    /// Searches answered `incomplete`.
    pub incomplete: u64,
}

/// Seconds, over the requests answered 200. Closed loop: from the send. Open loop: from when
/// the request was due. Both include building the request and reading the answer.
#[derive(Debug, Default, Serialize)]
pub struct Latency {
    pub p50: f64,
    pub p90: f64,
    pub p99: f64,
    pub p999: f64,
    pub max: f64,
}

impl Loop {
    fn of(tally: &Mutex<Tally>, since: Instant) -> Self {
        let seconds = since.elapsed().as_secs_f64();
        let mut t = std::mem::take(&mut *tally.lock().unwrap());
        t.latencies.sort_unstable_by(f64::total_cmp);
        let l = &t.latencies;
        let at = |q: f64| nearest_rank(l, q);
        Self {
            seconds,
            requests: l.len() as u64,
            documents: t.documents,
            requests_per_s: l.len() as f64 / seconds.max(1e-9),
            documents_per_s: t.documents as f64 / seconds.max(1e-9),
            latency_s: Latency {
                p50: at(0.5),
                p90: at(0.9),
                p99: at(0.99),
                p999: at(0.999),
                max: at(1.0),
            },
            status: t.status,
            retries_429: t.retries_429,
            dropped: t.dropped,
            transport_errors: t.transport_errors,
            incomplete: t.incomplete,
        }
    }

    fn line(&self, what: &str) -> String {
        let l = &self.latency_s;
        let status: Vec<String> = (self.status.iter())
            .map(|(status, n)| format!("{status}: {n}"))
            .collect();
        format!(
            "api: {what}: {} requests in {:.1} s ({:.1}/s), {} docs ({:.0}/s); latency ms p50 \
             {:.2} p90 {:.2} p99 {:.2} p999 {:.2} max {:.2}; answers {{{}}}, {} retries after \
             429, {} dropped, {} transport errors, {} incomplete",
            self.requests,
            self.seconds,
            self.requests_per_s,
            self.documents,
            self.documents_per_s,
            l.p50 * 1e3,
            l.p90 * 1e3,
            l.p99 * 1e3,
            l.p999 * 1e3,
            l.max * 1e3,
            status.join(", "),
            self.retries_429,
            self.dropped,
            self.transport_errors,
            self.incomplete,
        )
    }
}

impl Report {
    /// The run in a few lines, for the log.
    pub fn summary(&self) -> Vec<String> {
        let recall = match self.recall_at_10 {
            Some(r) => format!(
                "recall@10 {r:.4} over {} queries ({})",
                self.recall_queries, self.recall_truth
            ),
            None => "recall@10 not measured: no ground-truth file fits the documents stored, \
                     and they are too many for an exact pass"
                .into(),
        };
        let searchable = match self.searchable_seconds {
            Some(s) => format!("searchable {s:.1} s after ingest"),
            None => "searchable: not measured".into(),
        };
        let lines = vec![
            format!(
                "api: Server {}, {} docs stored, {searchable}; {recall}",
                self.server, self.docs
            ),
            self.ingest.closed.line("ingest, closed loop"),
            self.ingest.open.line("ingest, open loop"),
            self.search.closed.line("search, closed loop"),
            self.search.open.line("search, open loop"),
        ];
        let by_nprobe = self.recall_at_10_by_nprobe.iter().map(|(n, r)| {
            format!(
                "api: recall@10 {r:.4} at nprobe {n} over {} queries ({})",
                self.recall_queries, self.recall_truth
            )
        });
        (lines.into_iter().chain(by_nprobe))
            .chain(self.short_ingest())
            .collect()
    }

    /// A warning when the run passed with fewer documents than asked for.
    pub fn short_ingest(&self) -> Option<String> {
        (self.failures.is_empty() && self.docs < self.docs_requested).then(|| {
            format!(
                "api: warning: stored {} of {} documents: the open loop's duration ended first; \
                 recall is judged on the stored documents, or not measured",
                self.docs, self.docs_requested
            )
        })
    }
}

/// What a loop counts while it runs.
#[derive(Default)]
pub(crate) struct Tally {
    /// Of the requests answered 200, seconds.
    pub(crate) latencies: Vec<f64>,
    pub(crate) documents: u64,
    pub(crate) status: BTreeMap<u16, u64>,
    pub(crate) retries_429: u64,
    pub(crate) dropped: u64,
    pub(crate) transport_errors: u64,
    pub(crate) incomplete: u64,
    /// search-load: requests not answered 200, by why (a status, `timeout`, ...).
    pub(crate) failures: BTreeMap<String, u64>,
}

pub(crate) struct Answer {
    pub(crate) status: u16,
    pub(crate) retry_after: Option<u64>,
    pub(crate) body: Bytes,
}

impl Answer {
    pub(crate) fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

/// The HTTP client, and why the run failed.
pub(crate) struct Http {
    client: Client<HttpConnector, Full<Bytes>>,
    /// `http://host:port/v1/tenants/{tenant}/collections`.
    pub(crate) collections: String,
    authorization: String,
    /// The first answer that fails the run. Once set, the loops send nothing more.
    failure: Mutex<Option<String>>,
}

impl Http {
    pub(crate) fn new(base: &str, tenant: &str, key: &str) -> Self {
        let mut connector = HttpConnector::new();
        // Else a request can wait on Nagle's algorithm for the ACK of the one before.
        connector.set_nodelay(true);
        Self {
            // shortcut: no client-side timeout, the Server's request deadline (504) bounds a
            // call; add one if a run ever hangs on a dead peer.
            client: Client::builder(TokioExecutor::new()).build(connector),
            collections: format!("{base}/v1/tenants/{tenant}/collections"),
            authorization: format!("Bearer {key}"),
            failure: Mutex::new(None),
        }
    }

    fn fail(&self, why: String) {
        self.failure.lock().unwrap().get_or_insert(why);
    }

    fn failed(&self) -> bool {
        self.failure.lock().unwrap().is_some()
    }

    pub(crate) async fn send(
        &self,
        method: Method,
        url: &str,
        op_id: Option<&str>,
        body: Bytes,
    ) -> Result<Answer, String> {
        fn cause(e: impl std::error::Error) -> String {
            match e.source() {
                Some(source) => format!("{e}: {source}"),
                None => e.to_string(),
            }
        }
        let mut request = Request::builder()
            .method(method)
            .uri(url)
            .header("authorization", &self.authorization)
            .header("content-type", "application/json");
        if let Some(op_id) = op_id {
            request = request.header("op-id", op_id);
        }
        let request = request.body(Full::new(body)).map_err(cause)?;
        let response = self.client.request(request).await.map_err(cause)?;
        let retry_after =
            (response.headers().get("retry-after")).and_then(|v| v.to_str().ok()?.parse().ok());
        Ok(Answer {
            status: response.status().as_u16(),
            retry_after,
            body: (response.into_body().collect().await)
                .map_err(cause)?
                .to_bytes(),
        })
    }

    /// One request of a loop, counted in `tally`. A transport error fails the run: `None`.
    async fn call(
        &self,
        tally: &Mutex<Tally>,
        url: &str,
        op_id: Option<&str>,
        body: Bytes,
    ) -> Option<Answer> {
        match self.send(Method::POST, url, op_id, body).await {
            Ok(answer) => {
                *(tally.lock().unwrap().status)
                    .entry(answer.status)
                    .or_default() += 1;
                Some(answer)
            }
            Err(e) => {
                tally.lock().unwrap().transport_errors += 1;
                self.fail(format!("transport error: {e}"));
                None
            }
        }
    }

    /// One request outside the loops, which must answer `status`: else the run fails, `None`.
    /// A 429 (a cap of the Server's, as when a search load shares it) is resent after its
    /// `Retry-After` until `deadline` (thoth-ng-2pd7).
    async fn must(
        &self,
        what: &str,
        status: u16,
        url: &str,
        body: Bytes,
        deadline: Instant,
    ) -> Option<Answer> {
        loop {
            match self.send(Method::POST, url, None, body.clone()).await {
                Ok(answer) if answer.status == status => return Some(answer),
                Ok(answer) if answer.status == 429 && Instant::now() < deadline => {
                    let wait = Duration::from_secs(answer.retry_after.unwrap_or(1));
                    tokio::time::sleep(
                        wait.min(deadline.saturating_duration_since(Instant::now())),
                    )
                    .await;
                    continue;
                }
                Ok(answer) => self.fail(format!(
                    "{what} answered {}: {}",
                    answer.status,
                    answer.text()
                )),
                Err(e) => self.fail(format!("{what}: transport error: {e}")),
            }
            return None;
        }
    }

    /// Stores one batch under `op_id`: whether it was stored. A 429 is retried with the same
    /// Op id after its `Retry-After`, so a part that did commit is not appended twice; any
    /// other refusal fails the run, since the documents stored would no longer be `0..n`.
    async fn store(&self, tally: &Mutex<Tally>, op_id: &str, body: Bytes) -> bool {
        let url = format!("{}/{COLLECTION}/documents", self.collections);
        loop {
            let Some(answer) = self.call(tally, &url, Some(op_id), body.clone()).await else {
                return false;
            };
            match answer.status {
                200 => return true,
                429 => {
                    tally.lock().unwrap().retries_429 += 1;
                    let seconds = answer.retry_after.unwrap_or(1);
                    tokio::time::sleep(Duration::from_secs(seconds)).await;
                }
                status => {
                    self.fail(format!("a batch was answered {status}: {}", answer.text()));
                    return false;
                }
            }
        }
    }
}

/// A vector on the wire.
#[derive(Serialize)]
#[serde(untagged)]
pub(crate) enum Wire<'a> {
    Array(&'a [f32]),
    Base64(String),
}

#[derive(Serialize)]
struct Batch<'a> {
    documents: Vec<Document<'a>>,
}

#[derive(Serialize)]
struct Document<'a> {
    pk: String,
    fields: Fields,
    vectors: Vectors<'a>,
}

#[derive(Serialize)]
struct Fields {
    text: String,
    cohort: u64,
}

#[derive(Serialize)]
struct Vectors<'a> {
    embedding: Wire<'a>,
}

#[derive(Default, Serialize)]
pub(crate) struct SearchRequest<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) text: Option<TextClause>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) vector: Option<VectorClause<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) filter: Option<serde_json::Value>,
    pub(crate) top_k: usize,
    /// `[]`: hits without their payload. Omitted, a hit carries its fields, as a client's does.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) return_fields: Option<[&'a str; 0]>,
}

#[derive(Serialize)]
pub(crate) struct TextClause {
    pub(crate) query: String,
}

#[derive(Serialize)]
pub(crate) struct VectorClause<'a> {
    pub(crate) field: &'a str,
    pub(crate) values: Wire<'a>,
    /// IVF lists each Shard probes; omitted, the Server's default width (thoth-ng-aywd.1).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) nprobe: Option<u32>,
}

/// What the workload reads of a search's answer.
#[derive(Debug, Deserialize)]
pub(crate) struct Found {
    hits: Vec<Hit>,
    pub(crate) incomplete: bool,
    freshness: Vec<Freshness>,
}

#[derive(Debug, Deserialize)]
struct Hit {
    pk: String,
}

#[derive(Debug, Deserialize)]
struct Freshness {
    indexed_seq: u64,
    committed_seq: u64,
}

pub(crate) fn json(value: &impl Serialize) -> Bytes {
    serde_json::to_vec(value)
        .expect("a request serializes")
        .into()
}

/// Standard base64, padded.
fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let n = chunk.iter().fold(0u32, |n, b| n << 8 | u32::from(*b)) << (8 * (3 - chunk.len()));
        for i in 0..=chunk.len() {
            out.push(ALPHABET[(n >> (18 - 6 * i)) as usize & 63] as char);
        }
        out.push_str(&"=".repeat(3 - chunk.len()));
    }
    out
}

/// `vector` as base64 of little-endian 16-bit floats.
pub(crate) fn f16_base64(vector: &[f32]) -> String {
    let halves = vector.iter().map(|x| half::f16::from_f32(*x));
    let bytes: Vec<u8> = halves.flat_map(half::f16::to_le_bytes).collect();
    base64(&bytes)
}

/// The value at quantile `q` of `sorted`, by nearest rank; 0 when empty.
pub(crate) fn nearest_rank(sorted: &[f64], q: f64) -> f64 {
    let rank = (sorted.len() as f64 * q).ceil() as usize;
    sorted.get(rank.saturating_sub(1)).copied().unwrap_or(0.0)
}

/// Each recall query's nearest documents, nearest first, and where they come from.
type Truth = (Vec<Vec<u64>>, &'static str);
/// A request of a loop: whether it was answered 200.
pub(crate) type Job = Pin<Box<dyn Future<Output = bool> + Send>>;
/// A loop's next request, `None` once it has no more to send.
pub(crate) type Next = Arc<dyn Fn() -> Option<Job> + Send + Sync>;

/// `clients` clients, each sending its next request when its last is answered, until `next`
/// has none.
pub(crate) async fn closed_loop(clients: usize, tally: &Arc<Mutex<Tally>>, next: Next) {
    let mut tasks = JoinSet::new();
    for _ in 0..clients {
        let (tally, next) = (Arc::clone(tally), Arc::clone(&next));
        tasks.spawn(async move {
            while let Some(job) = next() {
                let sent = Instant::now();
                if job.await {
                    let latency = sent.elapsed().as_secs_f64();
                    tally.lock().unwrap().latencies.push(latency);
                }
            }
        });
    }
    while let Some(client) = tasks.join_next().await {
        client.expect("a client panicked");
    }
}

/// Request `n` is due at `n / rate` seconds, for `duration` or until `next` has none, and is
/// timed from when it was due: when answers slow down, the requests behind them count the
/// wait (no coordinated omission). One due while `max_in_flight` are in flight is dropped
/// and takes nothing from `next`.
pub(crate) async fn open_loop(o: &OpenLoop, tally: &Arc<Mutex<Tally>>, next: Next) {
    // Its rate may then be 0, and `0 / rate` not a number.
    if o.duration.is_zero() {
        return;
    }
    let start = tokio::time::Instant::now();
    let in_flight = Arc::new(tokio::sync::Semaphore::new(o.max_in_flight));
    let mut tasks = JoinSet::new();
    for n in 0u64.. {
        let after = Duration::from_secs_f64(n as f64 / o.rate);
        if after >= o.duration {
            break;
        }
        let due = start + after;
        // The timer alone wakes late (2 to 3 ms on macOS), which the request would count as
        // its own latency: sleep until shortly before, then spin. This is the task `block_on`
        // runs, so the spin holds the calling thread, not one of the runtime's.
        if let Some(early) = due.checked_sub(Duration::from_millis(5)) {
            tokio::time::sleep_until(early).await;
        }
        while tokio::time::Instant::now() < due {
            std::hint::spin_loop();
        }
        while let Some(request) = tasks.try_join_next() {
            request.expect("a request panicked");
        }
        let Ok(permit) = Arc::clone(&in_flight).try_acquire_owned() else {
            tally.lock().unwrap().dropped += 1;
            continue;
        };
        let Some(job) = next() else { break };
        let tally = Arc::clone(tally);
        tasks.spawn(async move {
            if job.await {
                let latency = due.elapsed().as_secs_f64();
                tally.lock().unwrap().latencies.push(latency);
            }
            drop(permit);
        });
    }
    while let Some(request) = tasks.join_next().await {
        request.expect("a request panicked");
    }
}

/// The in-process Server, on its own runtime so its tasks do not run on the client's threads.
/// It stops when this is dropped.
struct Local {
    _runtime: Runtime,
    serving: JoinHandle<Result<(), ServerError>>,
    api: SocketAddr,
    admin: SocketAddr,
}

pub(crate) fn runtime(name: &str) -> Result<Runtime, String> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name(name)
        .build()
        .map_err(|e| e.to_string())
}

impl Local {
    /// Starts a Server over `dir` on free loopback ports, with a key file it writes there.
    fn start(
        dir: &Path,
        engine: EngineConfig,
        shards: u32,
        telemetry: &Telemetry,
    ) -> Result<Self, String> {
        let mut config = thoth_server::config::Config {
            engine,
            ..Default::default()
        };
        let s = &mut config.server;
        s.data_dir = dir.to_owned();
        s.management_key_file = dir.join("management.keys");
        s.document_key_file = dir.join("document.keys");
        s.api_bind.set_port(0);
        s.admin_bind.set_port(0);
        s.max_shards_per_collection = shards;
        let write = |path: &Path, keys: &str| {
            std::fs::write(path, keys).map_err(|e| format!("{}: {e}", path.display()))
        };
        std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        write(&s.management_key_file, LOCAL_KEY)?;
        write(&s.document_key_file, "")?;
        config.validate().map_err(|e| e.to_string())?;
        let runtime = runtime("server")?;
        let server = runtime
            .block_on(Server::bind(config, Arc::new(RealFs), telemetry.clone()))
            .map_err(|e| e.to_string())?;
        let (api, admin) = (server.api_addr(), server.admin_addr());
        Ok(Self {
            api: api.map_err(|e| e.to_string())?,
            admin: admin.map_err(|e| e.to_string())?,
            serving: runtime.spawn(server.serve()),
            _runtime: runtime,
        })
    }

    /// Waits until the Server is ready, or has stopped instead.
    async fn ready(&mut self, http: &Http) -> Result<(), String> {
        let url = format!("http://{}/readyz", self.admin);
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if self.serving.is_finished() {
                return Err(match (&mut self.serving).await {
                    Ok(Err(e)) => format!("the in-process Server did not start: {e}"),
                    stopped => format!("the in-process Server stopped: {stopped:?}"),
                });
            }
            let probe = http.send(Method::GET, &url, None, Bytes::new()).await;
            if probe.is_ok_and(|answer| answer.status == 200) {
                return Ok(());
            }
            if Instant::now() > deadline {
                return Err("the in-process Server was not ready within 60 s".into());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

struct Bench {
    c: ApiConfig,
    set: RealSet,
    /// The generated text's words.
    words: Dataset,
    http: Http,
    /// In every Op id, so no Op id repeats one of an earlier run. (A run never shares its
    /// Collection with an earlier one: it must create `bench`.)
    run: u128,
}

impl Bench {
    fn wire<'a>(&self, vector: &'a [f32]) -> Wire<'a> {
        match self.c.vector_form {
            VectorForm::Array => Wire::Array(vector),
            VectorForm::Base64 => Wire::Base64(f16_base64(vector)),
        }
    }

    /// The batch of documents `from..to`.
    fn batch(&self, from: u64, to: u64) -> Result<Bytes, String> {
        let document = |doc: u64| {
            let text = match self.set.text(doc) {
                Some(text) => text?,
                None => {
                    let mut x = splitmix(self.c.seed ^ doc.wrapping_mul(0xA24B_AED4_963E_E407));
                    self.words.text(&mut x, TEXT_BYTES)
                }
            };
            Ok(Document {
                pk: format!("doc-{doc}"),
                fields: Fields {
                    text,
                    cohort: doc % self.c.cohorts,
                },
                vectors: Vectors {
                    embedding: self.wire(self.set.vector(doc)),
                },
            })
        };
        let documents = (from..to).map(document).collect::<Result<_, String>>()?;
        Ok(json(&Batch { documents }))
    }

    /// Search `x` of the mix. A real query's title and vector are of the same query.
    fn query(&self, x: u64) -> Bytes {
        let m = &self.c.search.mix;
        let mut r = splitmix(self.c.seed ^ x);
        let weights = [m.text, m.vector, m.hybrid, m.filtered].map(u64::from);
        let mut pick = r % weights.iter().sum::<u64>();
        let kind = (weights.iter())
            .position(|w| {
                let here = pick < *w;
                pick = pick.saturating_sub(*w);
                here
            })
            .expect("the weights sum above the pick");
        let text = || TextClause {
            query: match self.set.query_text(x) {
                Some(title) => title.to_owned(),
                None => {
                    let words: Vec<&str> =
                        (0..1 + r % 3).map(|_| self.words.word(&mut r)).collect();
                    words.join(" ")
                }
            },
        };
        json(&SearchRequest {
            text: matches!(kind, 0 | 2).then(text),
            vector: (kind != 0).then(|| self.clause(x)),
            filter: (kind == 3).then(
                || serde_json::json!({ "eq": { "field": "cohort", "value": x % self.c.cohorts } }),
            ),
            top_k: self.c.top_k,
            return_fields: None,
        })
    }

    /// The vector clause of query `x` modulo the queries, at the Server's default width.
    fn clause(&self, x: u64) -> VectorClause<'_> {
        VectorClause {
            field: "embedding",
            values: self.wire(self.set.query(x)),
            nprobe: None,
        }
    }

    fn search_url(&self) -> String {
        format!("{}/{COLLECTION}/search", self.http.collections)
    }

    /// Stores documents `from..to` in one batch: whether they were stored.
    // The rows are read from the map here, on a runtime thread: a page not in the page cache
    // blocks it for a disk read, which ingest in file order keeps short.
    async fn ingest(self: Arc<Self>, tally: Arc<Mutex<Tally>>, from: u64, to: u64) -> bool {
        let body = match self.batch(from, to) {
            Ok(body) => body,
            Err(e) => {
                self.http.fail(e);
                return false;
            }
        };
        let op_id = format!("bench-{}-{from}", self.run);
        let stored = self.http.store(&tally, &op_id, body).await;
        if stored {
            tally.lock().unwrap().documents += to - from;
        }
        stored
    }

    /// Search `x` of the mix: whether it was answered 200. A 429 (too many searches in
    /// flight) is counted and not retried; any other refusal fails the run.
    async fn search(self: Arc<Self>, tally: Arc<Mutex<Tally>>, x: u64) -> bool {
        let (url, body) = (self.search_url(), self.query(x));
        let Some(answer) = self.http.call(&tally, &url, None, body).await else {
            return false;
        };
        match (answer.status, serde_json::from_slice::<Found>(&answer.body)) {
            (200, Ok(found)) => {
                tally.lock().unwrap().incomplete += u64::from(found.incomplete);
                true
            }
            (429, _) => false,
            (status, _) => {
                let why = format!("a search was answered {status}: {}", answer.text());
                self.http.fail(why);
                false
            }
        }
    }

    /// One search outside the loops, which must answer 200; a 429 is resent until `deadline`.
    async fn find(
        &self,
        what: &str,
        request: &SearchRequest<'_>,
        deadline: Instant,
    ) -> Option<Found> {
        let url = self.search_url();
        let answer = self
            .http
            .must(what, 200, &url, json(request), deadline)
            .await?;
        match serde_json::from_slice(&answer.body) {
            Ok(found) => Some(found),
            Err(e) => {
                self.http.fail(format!("{what}: {e}: {}", answer.text()));
                None
            }
        }
    }

    /// A loop's batches of documents from `cursor` to `end`.
    fn batches(self: &Arc<Self>, cursor: u64, end: u64, tally: &Arc<Mutex<Tally>>) -> Next {
        let (b, tally, cursor) = (Arc::clone(self), Arc::clone(tally), AtomicU64::new(cursor));
        Arc::new(move || {
            if b.http.failed() {
                return None;
            }
            let from = cursor.fetch_add(b.c.batch_docs, Ordering::Relaxed);
            let to = (from + b.c.batch_docs).min(end);
            (from < end)
                .then(|| Box::pin(Arc::clone(&b).ingest(Arc::clone(&tally), from, to)) as Job)
        })
    }

    /// A loop's searches, numbered by `counter`, until `until` if any.
    fn searches(
        self: &Arc<Self>,
        counter: &Arc<AtomicU64>,
        until: Option<Instant>,
        tally: &Arc<Mutex<Tally>>,
    ) -> Next {
        let (b, tally, counter) = (Arc::clone(self), Arc::clone(tally), Arc::clone(counter));
        Arc::new(move || {
            if b.http.failed() || until.is_some_and(|until| Instant::now() >= until) {
                return None;
            }
            let x = counter.fetch_add(1, Ordering::Relaxed);
            Some(Box::pin(Arc::clone(&b).search(Arc::clone(&tally), x)) as Job)
        })
    }

    /// The `bench` Collection's declaration: its replication only when asked for.
    fn declaration(&self) -> serde_json::Value {
        let c = &self.c;
        let mut declaration = serde_json::json!({
            "name": COLLECTION,
            "shards": c.shards,
            "fields": {
                "text": { "text": {} },
                "cohort": { "filter": true },
                "embedding": { "vector": { "dims": c.dims, "metric": "inner_product" } },
            },
        });
        if c.data_replicas > 1 {
            declaration["data_replicas"] = c.data_replicas.into();
        }
        if let Some(search_replicas) = c.search_replicas {
            declaration["search_replicas"] = search_replicas.into();
        }
        declaration
    }

    /// Creates the Collection and ingests rows `0..docs`: whether the run goes on.
    async fn fill(self: &Arc<Self>, tally: &Arc<Mutex<Tally>>, report: &mut Report) -> bool {
        let c = &self.c;
        // A replicated create answers 503 until each Shard's group has a Primary Replica: the
        // same create, sent again, answers 200 with the Collection once each has. A 200 to the
        // first is a Collection an earlier run left, which fails the run as a 409 would.
        let (until, mut resent) = (Instant::now() + Duration::from_secs(120), false);
        let created = loop {
            let body = json(&self.declaration());
            let answer = self
                .http
                .send(Method::POST, &self.http.collections, None, body);
            match answer.await {
                Ok(a) if a.status == 503 && Instant::now() < until => {
                    resent = true;
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Ok(a) if a.status == 201 || (a.status == 200 && resent) => break Some(a),
                Ok(a) => {
                    self.http
                        .fail(format!("create answered {}: {}", a.status, a.text()));
                    break None;
                }
                Err(e) => {
                    self.http.fail(format!("create: transport error: {e}"));
                    break None;
                }
            }
        };
        if created.is_none() {
            return false;
        }

        let closed = c.ingest.closed.docs;
        let since = Instant::now();
        closed_loop(
            c.ingest.closed.clients,
            tally,
            self.batches(0, closed, tally),
        )
        .await;
        report.ingest.closed = Loop::of(tally, since);
        let since = Instant::now();
        open_loop(&c.ingest.open, tally, self.batches(closed, c.docs, tally)).await;
        report.ingest.open = Loop::of(tally, since);
        // Every batch a loop took was stored, or the run failed: rows `0..docs`.
        report.docs = report.ingest.closed.documents + report.ingest.open.documents;
        if self.http.failed() {
            return false;
        }
        // Now, as well as in the summary: the searches may run for a while yet.
        if let Some(warning) = report.short_ingest() {
            eprintln!("{warning}");
        }
        true
    }

    /// Create, ingest, wait, search; with `existing`, wait and search. A failure is left in
    /// `http.failure` and ends the run.
    async fn phases(self: &Arc<Self>, report: &mut Report) {
        let c = &self.c;
        let tally = Arc::default();
        if c.existing {
            report.docs = c.docs;
        } else if !self.fill(&tally, report).await {
            return;
        }

        let since = Instant::now();
        let any = SearchRequest {
            top_k: 1,
            return_fields: Some([]),
            ..Default::default()
        };
        loop {
            let deadline = since + c.searchable_timeout;
            let Some(found) = self.find("the wait until searchable", &any, deadline).await else {
                return;
            };
            let indexed = |f: &Freshness| f.indexed_seq >= f.committed_seq;
            if found.freshness.iter().all(indexed) {
                break;
            }
            if since.elapsed() > c.searchable_timeout {
                self.http.fail(format!(
                    "not searchable within {:?} of ingest: {:?}",
                    c.searchable_timeout, found.freshness
                ));
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        report.searchable_seconds = Some(since.elapsed().as_secs_f64());

        let counter = Arc::new(AtomicU64::new(0));
        let since = Instant::now();
        let until = Some(since + c.search.closed.duration);
        closed_loop(
            c.search.closed.clients,
            &tally,
            self.searches(&counter, until, &tally),
        )
        .await;
        report.search.closed = Loop::of(&tally, since);
        let since = Instant::now();
        open_loop(
            &c.search.open,
            &tally,
            self.searches(&counter, None, &tally),
        )
        .await;
        report.search.open = Loop::of(&tally, since);
    }

    /// Each recall query's 10 nearest documents of rows `0..docs` by inner product, and where
    /// they come from: one exact pass over the rows while they are few enough, else the set's
    /// ground-truth file for exactly that many rows (`truth_file`: any count, so the full
    /// 9,966,682-passage set is judged too, thoth-ng-aywd.2). `None` otherwise.
    fn truth(&self, docs: u64) -> Result<Option<Truth>, String> {
        if docs == 0 {
            return Ok(None);
        }
        if docs <= EXACT_TRUTH_MAX_DOCS {
            let queries: Vec<Vec<f32>> = (0..RECALL_QUERIES as u64)
                .map(|q| self.set.query(q).to_vec())
                .collect();
            let row = |doc: u64| Some(self.set.vector(doc).to_vec());
            let nearest = exact_nearest_by(Metric::InnerProduct, &queries, docs, 10, row);
            return Ok(Some((nearest, "exact")));
        }
        let file = self.c.dataset_dir.join(truth_file(docs));
        if file.exists() {
            let rows = read_ibin(&file).map_err(|e| format!("{}: {e}", file.display()))?;
            let queries = self.set.vectors.queries.rows();
            if rows.len() > queries || rows.iter().any(|row| row.len() < 10) {
                return Err(format!(
                    "{}: not 10 neighbours for each of at most {queries} queries",
                    file.display()
                ));
            }
            let nearest = |row: &Vec<u32>| row[..10].iter().map(|doc| u64::from(*doc)).collect();
            return Ok(Some((
                rows.iter().map(nearest).collect(),
                "ground truth file",
            )));
        }
        Ok(None)
    }

    /// The 10 documents the Server finds nearest to each of the first `queries` queries,
    /// probing `nprobe` lists (`None`: the Server's default).
    async fn nearest(&self, queries: usize, nprobe: Option<u32>) -> Option<Vec<Vec<u64>>> {
        let mut nearest = Vec::with_capacity(queries);
        for q in 0..queries as u64 {
            let request = SearchRequest {
                vector: Some(VectorClause {
                    nprobe,
                    ..self.clause(q)
                }),
                top_k: 10,
                return_fields: Some([]),
                ..Default::default()
            };
            let deadline = Instant::now() + self.c.searchable_timeout;
            let found = self.find("a recall search", &request, deadline).await?;
            let doc = |hit: &Hit| hit.pk.strip_prefix("doc-")?.parse().ok();
            nearest.push(found.hits.iter().filter_map(doc).collect());
        }
        Some(nearest)
    }
}

/// Runs the workload against the Server `c.server` names: the one at its `url`, or one started
/// in-process over `dir` with `engine`, its metrics in `telemetry`. A run that fails its own
/// checks still returns its report, with `failures`.
pub fn run(
    dir: Option<&Path>,
    engine: EngineConfig,
    c: &ApiConfig,
    telemetry: &Telemetry,
) -> Result<Report, String> {
    let has = |file: &str| c.dataset_dir.join(file).exists();
    let real = RealConfig {
        dir: c.dataset_dir.clone(),
        text: has("corpus.jsonl") && has("queries.jsonl"),
    };
    // RealSet's errors name the soak's field.
    let set = RealSet::open(&real, c.docs, c.dims).map_err(|e| e.replace("vector_dims", "dims"))?;
    let client = runtime("client")?;
    let (base, key, mut local) = match &c.server.url {
        Some(url) => {
            let file = &c.server.key_file;
            let keys =
                std::fs::read_to_string(file).map_err(|e| format!("{}: {e}", file.display()))?;
            let key = keys.lines().next().unwrap_or_default().trim().to_owned();
            (url.trim_end_matches('/').to_owned(), key, None)
        }
        None => {
            let dir = dir.ok_or("the in-process Server needs --data-dir (or set server.url)")?;
            let local = Local::start(dir, engine, c.shards, telemetry)?;
            (
                format!("http://{}", local.api),
                LOCAL_KEY.to_owned(),
                Some(local),
            )
        }
    };
    let run = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let bench = Arc::new(Bench {
        c: c.clone(),
        set,
        words: Dataset::new(c.seed, VOCAB, 1.0, 1, 1),
        http: Http::new(&base, &c.server.tenant, &key),
        run,
    });
    let mut report = Report {
        server: c.server.url.clone().unwrap_or("in-process".into()),
        docs_requested: c.docs,
        recall_truth: "none",
        ..Default::default()
    };
    client.block_on(async {
        if let Some(local) = &mut local {
            local.ready(&bench.http).await?;
        }
        bench.phases(&mut report).await;
        Ok::<_, String>(())
    })?;
    // The truth is a pass on every core: off the runtime.
    if !bench.http.failed() {
        if let Some((truth, from)) = bench.truth(report.docs)? {
            if let Some(nearest) = client.block_on(bench.nearest(truth.len(), None)) {
                report.recall_at_10 = Some(recall(&nearest, &truth));
                report.recall_queries = truth.len();
                report.recall_truth = from;
                // Recall against probe width (thoth-ng-aywd.1). A refused width fails the run.
                for &n in &c.recall_nprobes {
                    let Some(nearest) = client.block_on(bench.nearest(truth.len(), Some(n))) else {
                        break;
                    };
                    report
                        .recall_at_10_by_nprobe
                        .insert(n, recall(&nearest, &truth));
                }
            }
        }
    }
    report
        .failures
        .extend(bench.http.failure.lock().unwrap().take());
    if let Some(recall) = report.recall_at_10.filter(|r| *r < c.min_recall_at_10) {
        report.failures.push(format!(
            "recall@10 {recall:.4} is under min_recall_at_10 {}",
            c.min_recall_at_10
        ));
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::IntoResponse;

    fn open(rate: f64, millis: u64, max_in_flight: usize) -> OpenLoop {
        OpenLoop {
            rate,
            duration: Duration::from_millis(millis),
            max_in_flight,
        }
    }

    #[test]
    fn an_open_loop_times_a_request_from_when_it_was_due_and_drops_at_the_cap() {
        runtime("test").unwrap().block_on(async {
            // Five requests due 10 ms apart, answered at once; taking the first one's job
            // holds the schedule for 100 ms. The four behind it were due meanwhile: sent
            // late, they count that wait, which timing from the send would hide.
            let (tally, first) = (Arc::default(), AtomicU64::new(0));
            let next: Next = Arc::new(move || {
                if first.fetch_add(1, Ordering::Relaxed) == 0 {
                    std::thread::sleep(Duration::from_millis(100));
                }
                Some(Box::pin(async { true }) as Job)
            });
            let since = Instant::now();
            open_loop(&open(100.0, 50, 8), &tally, next).await;
            let l = Loop::of(&tally, since);
            assert_eq!((l.requests, l.dropped), (5, 0));
            assert!(l.latency_s.p50 >= 0.05, "{:?}", l.latency_s);
            assert!(l.latency_s.max >= 0.09, "{:?}", l.latency_s);

            // One in flight at most, each taking 50 ms of the 200 ms: most of the twenty
            // requests due are dropped, and a dropped one takes nothing from `next`.
            let (tally, taken) = (Arc::default(), Arc::new(AtomicU64::new(0)));
            let count = Arc::clone(&taken);
            let next: Next = Arc::new(move || {
                count.fetch_add(1, Ordering::Relaxed);
                Some(Box::pin(async {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    true
                }) as Job)
            });
            let since = Instant::now();
            open_loop(&open(100.0, 200, 1), &tally, next).await;
            let l = Loop::of(&tally, since);
            assert_eq!(l.requests + l.dropped, 20);
            assert_eq!(l.requests, taken.load(Ordering::Relaxed));
            assert!((2..=5).contains(&l.requests), "{} sent", l.requests);
        });
    }

    #[test]
    fn the_summary_prints_no_searchable_time_the_run_did_not_measure() {
        let mut report = Report::default();
        assert!(report.summary()[0].contains("searchable: not measured"));
        report.searchable_seconds = Some(4.25);
        assert!(report.summary()[0].contains("searchable 4.2 s after ingest"));
    }

    #[test]
    fn replication_is_declared_only_when_asked_for_and_checked() {
        // thoth-ng-5eyq.15: a Collection of one copy is declared as it always was.
        let dir = tempfile::tempdir().unwrap();
        let fbin = |name: &str, rows: usize| {
            let mut b = [rows as u32, 2].map(u32::to_le_bytes).concat();
            b.extend((0..rows * 2).flat_map(|i| (i as f32).to_le_bytes()));
            std::fs::write(dir.path().join(name), b).unwrap();
        };
        fbin("base.fbin", 1);
        fbin("queries.fbin", RECALL_QUERIES);
        let real = RealConfig {
            dir: dir.path().into(),
            text: false,
        };
        let declared = |yaml: &str| {
            let bench = Bench {
                c: ApiConfig::from_yaml(&format!("dataset_dir: /set\ndims: 2\n{yaml}")).unwrap(),
                set: RealSet::open(&real, 0, 2).unwrap(),
                words: Dataset::new(1, 10, 1.0, 1, 1),
                http: Http::new("http://127.0.0.1:1", "default", "key"),
                run: 0,
            };
            bench.declaration()
        };
        let one = declared("");
        assert!(one.get("data_replicas").is_none() && one.get("search_replicas").is_none());
        let three = declared("data_replicas: 3\nsearch_replicas: 4");
        let replicas = (
            three["data_replicas"].as_u64(),
            three["search_replicas"].as_u64(),
        );
        assert_eq!(replicas, (Some(3), Some(4)));
        for bad in ["data_replicas: 0", "data_replicas: 3\nsearch_replicas: 2"] {
            let yaml = format!("dataset_dir: /set\n{bad}");
            assert!(ApiConfig::from_yaml(&yaml).is_err(), "{bad}");
        }
    }

    #[test]
    fn existing_needs_a_server_url() {
        // thoth-ng-yyyx.66.1: the in-process Server starts empty, so there is nothing to reuse.
        let c = ApiConfig::from_yaml("dataset_dir: /set").unwrap();
        assert!(!c.existing);
        let why = ApiConfig::from_yaml("dataset_dir: /set\nexisting: true").unwrap_err();
        assert_eq!(why, "existing needs server.url");
        let yaml = "dataset_dir: /set\nexisting: true\nserver: { url: http://h:1, key_file: k }";
        assert!(ApiConfig::from_yaml(yaml).unwrap().existing);
    }

    #[test]
    fn recall_nprobes_is_optional_validated_and_printed_one_line_each() {
        // thoth-ng-aywd.1: absent or empty, the config, Report and summary are as before.
        let c = ApiConfig::from_yaml("dataset_dir: /set").unwrap();
        assert!(c.recall_nprobes.is_empty());
        let c = ApiConfig::from_yaml("dataset_dir: /set\nrecall_nprobes: [32, 512]").unwrap();
        assert_eq!(c.recall_nprobes, [32, 512]);
        for bad in ["[0]", "[64, 513]", "[-1]"] {
            let yaml = format!("dataset_dir: /set\nrecall_nprobes: {bad}");
            assert!(ApiConfig::from_yaml(&yaml).is_err(), "{bad}");
        }

        let mut report = Report {
            recall_at_10: Some(0.97),
            recall_queries: 3903,
            recall_truth: "ground truth file",
            ..Default::default()
        };
        let value = serde_json::to_value(&report).unwrap();
        assert!(value.get("recall_at_10_by_nprobe").is_none());
        assert_eq!(report.summary().len(), 5);
        report.recall_at_10_by_nprobe = BTreeMap::from([(32, 0.9), (256, 0.98765)]);
        let summary = report.summary();
        assert_eq!(
            summary[5..],
            [
                "api: recall@10 0.9000 at nprobe 32 over 3903 queries (ground truth file)",
                "api: recall@10 0.9877 at nprobe 256 over 3903 queries (ground truth file)",
            ]
        );
        let value = serde_json::to_value(&report).unwrap();
        assert_eq!(value["recall_at_10_by_nprobe"]["256"], 0.98765);
        assert_eq!(value["recall_at_10"], 0.97);

        // The clause carries nprobe only when set.
        let clause = |nprobe| VectorClause {
            field: "embedding",
            values: Wire::Array(&[]),
            nprobe,
        };
        assert!(!String::from_utf8(json(&clause(None)).to_vec())
            .unwrap()
            .contains("nprobe"));
        assert!(String::from_utf8(json(&clause(Some(64))).to_vec())
            .unwrap()
            .contains(r#""nprobe":64"#));
    }

    #[test]
    fn a_truth_file_is_found_for_the_exact_count_stored() {
        use crate::vectors::write_ibin;
        // thoth-ng-aywd.2: a set of 1 row and RECALL_QUERIES queries of 2 dims; the truth is
        // read by name only, so `docs` may exceed the rows.
        let dir = tempfile::tempdir().unwrap();
        let fbin = |name: &str, rows: usize| {
            let mut b = [rows as u32, 2].map(u32::to_le_bytes).concat();
            b.extend((0..rows * 2).flat_map(|i| (i as f32).to_le_bytes()));
            std::fs::write(dir.path().join(name), b).unwrap();
        };
        fbin("base.fbin", 1);
        fbin("queries.fbin", RECALL_QUERIES);
        let c = ApiConfig {
            dataset_dir: dir.path().into(),
            dims: 2,
            ..Default::default()
        };
        let real = RealConfig {
            dir: c.dataset_dir.clone(),
            text: false,
        };
        let bench = Bench {
            set: RealSet::open(&real, 0, 2).unwrap(),
            c,
            words: Dataset::new(1, 10, 1.0, 1, 1),
            http: Http::new("http://127.0.0.1:1", "default", "key"),
            run: 0,
        };
        let ids = vec![(0..10).collect::<Vec<u32>>(); RECALL_QUERIES];
        let write = |n: u64| write_ibin(&dir.path().join(truth_file(n)), &ids).unwrap();
        let found = |docs| bench.truth(docs).unwrap().map(|(t, from)| (t.len(), from));

        assert_eq!(found(9_966_682), None);
        write(9_966_682);
        assert_eq!(
            found(9_966_682),
            Some((RECALL_QUERIES, "ground truth file"))
        );
        // One document fewer or more is another set: not judged by this file.
        assert_eq!((found(9_966_681), found(9_966_683)), (None, None));
        // Whole millions keep their `<N>M` name, which no exact count can take.
        write(4_000_000);
        assert!(dir.path().join("gt-ip-k10-4M.ibin").exists());
        assert_eq!(
            found(4_000_000),
            Some((RECALL_QUERIES, "ground truth file"))
        );
        assert_eq!(truth_file(9_966_682), "gt-ip-k10-9966682.ibin");
        assert_eq!(truth_file(100_000), "gt-ip-k10-100000.ibin");
        assert_eq!(found(0), None);
    }

    #[test]
    fn a_429_is_retried_with_the_same_op_id_after_its_retry_after_and_counted() {
        runtime("test").unwrap().block_on(async {
            let seen: Arc<Mutex<Vec<String>>> = Arc::default();
            let op_ids = Arc::clone(&seen);
            let refuse_once = move |headers: HeaderMap| async move {
                let mut seen = op_ids.lock().unwrap();
                let op_id = headers.get("op-id").map_or("", |v| v.to_str().unwrap());
                seen.push(op_id.to_owned());
                match seen.len() {
                    1 => (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "1")]).into_response(),
                    _ => StatusCode::OK.into_response(),
                }
            };
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let http = Http::new(&base, "default", "key");
            tokio::spawn(async {
                let app = axum::Router::new().fallback(refuse_once);
                axum::serve(listener, app).await.unwrap();
            });
            let (tally, since) = (Mutex::default(), Instant::now());
            assert!(http.store(&tally, "op-1", Bytes::from("{}")).await);
            assert!(
                since.elapsed() >= Duration::from_secs(1),
                "waited Retry-After"
            );
            assert_eq!(*seen.lock().unwrap(), ["op-1", "op-1"]);
            let l = Loop::of(&tally, since);
            assert_eq!(l.retries_429, 1);
            assert_eq!(l.status, BTreeMap::from([(200, 1), (429, 1)]));
            assert!(!http.failed());

            // A request outside the loops resends a 429 until its deadline, then fails.
            seen.lock().unwrap().clear();
            let deadline = Instant::now() + Duration::from_secs(5);
            let since = Instant::now();
            let answer = http.must("probe", 200, &base, Bytes::new(), deadline).await;
            assert_eq!(answer.map(|a| a.status), Some(200));
            assert!(
                since.elapsed() >= Duration::from_secs(1),
                "waited Retry-After"
            );
            assert!(!http.failed());
            seen.lock().unwrap().clear();
            assert!(http
                .must("probe", 200, &base, Bytes::new(), Instant::now())
                .await
                .is_none());
            assert!(http.failed());

            // A transport error fails the run: the documents stored would have a gap.
            let http = Http::new("http://127.0.0.1:1", "default", "key");
            assert!(!http.store(&tally, "op-2", Bytes::new()).await);
            assert!(http.failed());
            assert_eq!(Loop::of(&tally, since).transport_errors, 1);
        });
    }
}
