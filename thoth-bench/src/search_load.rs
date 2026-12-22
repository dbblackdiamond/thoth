//! Retrieval under load (thoth-ng-j1d9): `users` users search a running Server's Collection for
//! `duration`, to see how latency evolves with concurrent users (one level per run; a sweep is
//! a shell loop). Each user picks a query uniformly at random (seeded) from the MS MARCO set the
//! ingest benchmark used, sends it and waits for the answer, then sends the next at most one
//! `cycle` after the last send: at 1 s, answered in 200 ms, the next goes 800 ms later;
//! answered in over 1 s, the next goes at once. A zero cycle never pauses (a stress test).
//! Users start spread evenly over the first cycle, so the searches arrive at a steady `users`
//! per cycle from the start, not in one burst each cycle. A `warmup` before the timed period
//! runs the same load uncounted. `url` may name several Servers, comma-separated, such as the
//! Nodes of a cluster: the searches go to them in turn (thoth-ng-yyyx.25).
//!
//! The rules a request is counted by:
//! - Only searches first sent in the timed period count: one sent during the warmup counts
//!   nowhere, even if answered after it.
//! - A 429 is waited out (its `Retry-After`, 1 s if absent) and the same search resent, until it
//!   is answered otherwise. The request counts once, timed from its first send, waits included.
//! - Any other status, a transport error, or one send unanswered within [`TIMEOUT`] is an
//!   unsuccessful request, counted by why and not resent; the run goes on.
//! - At the deadline no request starts. Those in flight finish and count; one whose
//!   `Retry-After` wait would end past the deadline stops at the deadline, unsuccessful
//!   (`deadline`).
use crate::api::{
    f16_base64, json, nearest_rank, runtime, Found, Http, Job, Next, SearchRequest, Tally,
    TextClause, VectorClause, Wire,
};
use crate::dataset::splitmix;
use crate::soak::{commas, RealConfig, RealSet};
use crate::vectors::Fbin;
use hyper::body::Bytes;
use hyper::Method;
use serde::Serialize;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::task::JoinSet;

/// Longest one send waits for its answer: above the Server's default request deadline (30 s,
/// answered 504), so it only catches a dead or stuck peer.
pub const TIMEOUT: Duration = Duration::from_secs(60);

/// What a search holds: the `bench` Collection's `text` field, its `embedding` field, or both
/// in one request, fused by the Server.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    Bm25,
    Vector,
    Hybrid,
}

impl std::str::FromStr for Mode {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "bm25" => Ok(Self::Bm25),
            "vector" => Ok(Self::Vector),
            "hybrid" => Ok(Self::Hybrid),
            _ => Err(format!("--mode: {s} is not bm25, vector or hybrid")),
        }
    }
}

#[derive(Clone)]
pub struct Params {
    /// `http://host:port`, the Server's API listener; several, comma-separated, are searched in
    /// turn.
    pub url: String,
    /// Holds a management key on its first line.
    pub key_file: PathBuf,
    pub tenant: String,
    pub collection: String,
    /// `queries.fbin`, `base.fbin`, and for text searches `queries.jsonl` and `corpus.jsonl`.
    pub set: PathBuf,
    pub mode: Mode,
    pub users: usize,
    pub duration: Duration,
    /// A user sends at most one search per cycle, timed from each search's first send; zero:
    /// the next as soon as the last is answered.
    pub cycle: Duration,
    /// Before the timed period: the same load, its searches not counted (zero: none).
    pub warmup: Duration,
    pub top_k: usize,
    /// `vector.nprobe` of every request with a vector clause; `None`: the Server's default
    /// width (thoth-ng-aywd.1).
    pub nprobe: Option<u32>,
    pub seed: u64,
}

/// A run, with its parameters.
#[derive(Debug, Serialize)]
pub struct Summary {
    pub server: String,
    pub tenant: String,
    pub collection: String,
    pub mode: Mode,
    pub users: usize,
    pub duration_s: f64,
    pub cycle_s: f64,
    pub warmup_s: f64,
    pub top_k: usize,
    /// The vector clause's `nprobe`; `None` when not set, or in `bm25` mode (no vector clause).
    pub nprobe: Option<u32>,
    pub seed: u64,
    /// Queries a user picks from.
    pub queries: usize,
    /// From the start of the timed period until the deadline, or until the last request in
    /// flight at the deadline finished: the duration plus that drain.
    pub seconds: f64,
    /// Requests sent, each once whatever its 429 resends.
    pub requests: u64,
    pub successful: u64,
    pub successful_pct: f64,
    /// `requests / seconds`.
    pub requests_per_s: f64,
    /// Of the successful requests.
    pub latency_ms: Latency,
    /// 429 answers received, each followed by a resend.
    pub answers_429: u64,
    /// Unsuccessful requests by why: the status they were answered, `timeout`, `transport
    /// error`, `deadline` or `200 unreadable`.
    pub failures: BTreeMap<String, u64>,
    /// Successful searches answered `incomplete`.
    pub incomplete: u64,
}

/// Milliseconds, nearest rank; all 0 without a successful request.
#[derive(Debug, Default, PartialEq, Serialize)]
pub struct Latency {
    pub min: f64,
    pub max: f64,
    pub avg: f64,
    pub p50: f64,
    pub p80: f64,
    pub p90: f64,
    pub p99: f64,
}

impl Latency {
    fn of(mut seconds: Vec<f64>) -> Self {
        seconds.sort_unstable_by(f64::total_cmp);
        let at = |q| nearest_rank(&seconds, q) * 1e3;
        Self {
            min: seconds.first().map_or(0.0, |s| s * 1e3),
            max: at(1.0),
            avg: seconds.iter().sum::<f64>() * 1e3 / seconds.len().max(1) as f64,
            p50: at(0.5),
            p80: at(0.8),
            p90: at(0.9),
            p99: at(0.99),
        }
    }
}

impl std::fmt::Display for Summary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let l = &self.latency_ms;
        let mode = format!("{:?}", self.mode).to_lowercase();
        let unsuccessful: u64 = self.failures.values().sum();
        let why: Vec<String> = (self.failures.iter())
            .map(|(why, n)| format!("{why}: {n}"))
            .collect();
        let count = |n: u64| commas(n as i64);
        let nprobe = self
            .nprobe
            .map_or(String::new(), |n| format!(", nprobe {n}"));
        let lines = [
            format!(
                "search-load   {mode}, {} users for {} s, cycle {} s, warmup {} s, top_k {}{nprobe}",
                self.users, self.duration_s, self.cycle_s, self.warmup_s, self.top_k
            ),
            format!(
                "Server        {}, tenant {}, Collection {}",
                self.server, self.tenant, self.collection
            ),
            format!(
                "Queries       {}, seed {}",
                count(self.queries as u64),
                self.seed
            ),
            String::new(),
            format!(
                "Requests      over {:.2} s: the duration, plus answers after the deadline",
                self.seconds
            ),
            row("sent", &count(self.requests), ""),
            row(
                "successful",
                &count(self.successful),
                &format!("{:.2} %", self.successful_pct),
            ),
            row("per second", &format!("{:.1}", self.requests_per_s), ""),
            row(
                "429 answers",
                &count(self.answers_429),
                "each waited out, the same search resent",
            ),
            row("unsuccessful", &count(unsuccessful), &why.join(", ")),
            row("incomplete", &count(self.incomplete), ""),
            String::new(),
            "Latency, ms   successful searches, from the first send, 429 waits included".into(),
            row("min", &ms(l.min), ""),
            row("avg", &ms(l.avg), ""),
            row("p50 (median)", &ms(l.p50), ""),
            row("p80", &ms(l.p80), ""),
            row("p90", &ms(l.p90), ""),
            row("p99", &ms(l.p99), ""),
            row("max", &ms(l.max), ""),
        ];
        f.write_str(&lines.join("\n"))
    }
}

/// One line of a block: its label, its value aligned right, and a note.
fn row(label: &str, value: &str, note: &str) -> String {
    format!("  {label:<14}{value:>10}  {note}")
        .trim_end()
        .into()
}

/// Milliseconds to 2 decimals, with a comma every three digits.
fn ms(x: f64) -> String {
    let s = format!("{x:.2}");
    let (whole, decimals) = s.split_once('.').expect("{:.2} has a point");
    format!("{}.{decimals}", commas(whole.parse().expect("digits")))
}

/// Search `x`'s body in `p.mode`: query `x`'s title and embedding, of the same query.
fn body(set: &RealSet, p: &Params, x: u64) -> Bytes {
    let mode = p.mode;
    json(&SearchRequest {
        text: (mode != Mode::Vector).then(|| TextClause {
            query: set.query_text(x).expect("loaded with text").to_owned(),
        }),
        vector: (mode != Mode::Bm25).then(|| VectorClause {
            field: "embedding",
            values: Wire::Base64(f16_base64(set.query(x))),
            nprobe: p.nprobe,
        }),
        top_k: p.top_k,
        ..Default::default()
    })
}

/// One request: sends `body` until it is answered other than 429 (see the module's rules), and
/// whether it was answered 200. Counts it in `tally`, a success with its latency from the first
/// send.
async fn search(
    http: Arc<Http>,
    url: Arc<str>,
    body: Bytes,
    deadline: Instant,
    tally: Arc<Mutex<Tally>>,
) -> bool {
    let first = Instant::now();
    let fail = |why: String| {
        *tally.lock().unwrap().failures.entry(why).or_default() += 1;
        false
    };
    loop {
        let send = http.send(Method::POST, &url, None, body.clone());
        let answer = match tokio::time::timeout(TIMEOUT, send).await {
            Ok(Ok(answer)) => answer,
            Ok(Err(_)) => return fail("transport error".into()),
            Err(_) => return fail("timeout".into()),
        };
        match answer.status {
            200 => {
                let Ok(found) = serde_json::from_slice::<Found>(&answer.body) else {
                    return fail("200 unreadable".into());
                };
                let mut t = tally.lock().unwrap();
                t.latencies.push(first.elapsed().as_secs_f64());
                t.incomplete += u64::from(found.incomplete);
                return true;
            }
            429 => {
                tally.lock().unwrap().retries_429 += 1;
                let resend = Instant::now() + Duration::from_secs(answer.retry_after.unwrap_or(1));
                tokio::time::sleep_until(resend.min(deadline).into()).await;
                if resend > deadline {
                    return fail("deadline".into());
                }
            }
            status => return fail(status.to_string()),
        }
    }
}

/// Runs the load the parameters describe against the Server at `p.url`.
pub fn run(p: &Params) -> Result<Summary, String> {
    let file = p.set.join("queries.fbin");
    let queries = Fbin::open(&file).map_err(|e| format!("{}: {e}", file.display()))?;
    let text = RealConfig {
        dir: p.set.clone(),
        text: p.mode != Mode::Vector,
    };
    let set = Arc::new(RealSet::open(&text, 0, queries.dims())?);
    let rows = queries.rows() as u64;
    let keys = std::fs::read_to_string(&p.key_file)
        .map_err(|e| format!("{}: {e}", p.key_file.display()))?;
    let key = keys.lines().next().unwrap_or_default().trim();
    // Every send names its whole URL, so one client serves every Server.
    let http = Arc::new(Http::new("", &p.tenant, key));
    let urls: Vec<Arc<str>> = (p.url.split(','))
        .map(|base| {
            let base = base.trim_end_matches('/');
            format!("{base}{}/{}/search", http.collections, p.collection).into()
        })
        .collect();
    let client = runtime("client")?;

    // Before the timed period, on each Server: a wrong key, Collection or dims fails here, with
    // the Server's message.
    for url in &urls {
        let first = http.send(Method::POST, url, None, body(&set, p, 0));
        match client.block_on(async { tokio::time::timeout(TIMEOUT, first).await }) {
            Err(_) => {
                return Err(format!(
                    "{url}: the first search: no answer within {TIMEOUT:?}"
                ))
            }
            Ok(Err(e)) => return Err(format!("{url}: the first search: transport error: {e}")),
            Ok(Ok(a)) if a.status != 200 => {
                return Err(format!(
                    "{url}: the first search was answered {}: {}",
                    a.status,
                    a.text()
                ))
            }
            Ok(Ok(a)) => {
                serde_json::from_slice::<Found>(&a.body)
                    .map_err(|e| format!("{url}: the first search's answer: {e}: {}", a.text()))?;
            }
        }
    }

    let (tally, warm): (Arc<Mutex<Tally>>, Arc<Mutex<Tally>>) = Default::default();
    let since = Instant::now() + p.warmup;
    let deadline = since + p.duration;
    let picks = AtomicU64::new(0);
    let next: Next = {
        let (http, tally, seed) = (Arc::clone(&http), Arc::clone(&tally), p.seed);
        let p = p.clone();
        Arc::new(move || {
            // A search first sent in the warmup counts in `warm`, which nothing reads.
            let tally = if Instant::now() < since {
                &warm
            } else {
                &tally
            };
            let n = picks.fetch_add(1, Ordering::Relaxed);
            let x = splitmix(seed ^ n) % rows;
            let request = body(&set, &p, x);
            let job = search(
                Arc::clone(&http),
                Arc::clone(&urls[n as usize % urls.len()]),
                request,
                deadline,
                Arc::clone(tally),
            );
            Some(Box::pin(job) as Job)
        })
    };
    client.block_on(users_loop(p.users, p.cycle, deadline, next));
    let seconds = since.elapsed().as_secs_f64();
    let t = std::mem::take(&mut *tally.lock().unwrap());
    Ok(summary(p, rows as usize, seconds, t))
}

/// `users` users, each sending `next`'s search and waiting for its answer, then for the rest of
/// `cycle` from the send if any, until `deadline`: no search starts at or past it. User `i`
/// starts `i / users` of a cycle in, so the searches arrive at a steady `users` per cycle
/// rather than all at once each cycle.
pub(crate) async fn users_loop(users: usize, cycle: Duration, deadline: Instant, next: Next) {
    let start = Instant::now();
    let mut tasks = JoinSet::new();
    for i in 0..users {
        let next = Arc::clone(&next);
        let first = start + cycle.mul_f64(i as f64 / users as f64);
        tasks.spawn(async move {
            tokio::time::sleep_until(first.min(deadline).into()).await;
            while Instant::now() < deadline {
                let Some(job) = next() else { break };
                let sent = Instant::now();
                job.await;
                tokio::time::sleep_until((sent + cycle).min(deadline).into()).await;
            }
        });
    }
    while let Some(user) = tasks.join_next().await {
        user.expect("a user panicked");
    }
}

fn summary(p: &Params, queries: usize, seconds: f64, t: Tally) -> Summary {
    let successful = t.latencies.len() as u64;
    let requests = successful + t.failures.values().sum::<u64>();
    Summary {
        server: p.url.clone(),
        tenant: p.tenant.clone(),
        collection: p.collection.clone(),
        mode: p.mode,
        users: p.users,
        duration_s: p.duration.as_secs_f64(),
        cycle_s: p.cycle.as_secs_f64(),
        warmup_s: p.warmup.as_secs_f64(),
        top_k: p.top_k,
        nprobe: p.nprobe.filter(|_| p.mode != Mode::Bm25),
        seed: p.seed,
        queries,
        seconds,
        requests,
        successful,
        successful_pct: 100.0 * successful as f64 / requests.max(1) as f64,
        requests_per_s: requests as f64 / seconds.max(1e-9),
        latency_ms: Latency::of(t.latencies),
        answers_429: t.retries_429,
        failures: t.failures,
        incomplete: t.incomplete,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use std::sync::atomic::AtomicBool;

    fn params() -> Params {
        Params {
            url: "http://127.0.0.1:1".into(),
            key_file: PathBuf::new(),
            tenant: "default".into(),
            collection: "bench".into(),
            set: PathBuf::new(),
            mode: Mode::Hybrid,
            users: 1,
            duration: Duration::from_secs(1),
            cycle: Duration::from_secs(1),
            warmup: Duration::ZERO,
            top_k: 10,
            nprobe: None,
            seed: 42,
        }
    }

    #[test]
    fn several_servers_are_searched_in_turn() {
        // thoth-ng-yyyx.25: the Nodes of a cluster. Two stub Servers, each counting the searches
        // it is sent at the search path, and answering 404 at any other.
        let dir = tempfile::tempdir().unwrap();
        let fbin = |rows: u32| {
            let mut b = [rows, 4].map(u32::to_le_bytes).concat();
            b.extend((0..rows * 4).flat_map(|i| (i as f32).to_le_bytes()));
            b
        };
        std::fs::write(dir.path().join("base.fbin"), fbin(1)).unwrap();
        std::fs::write(dir.path().join("queries.fbin"), fbin(100)).unwrap();
        std::fs::write(dir.path().join("keys"), "key\n").unwrap();
        let stubs = runtime("stubs").unwrap();
        let servers: Vec<(String, Arc<AtomicU64>)> = (0..2)
            .map(|_| {
                let seen = Arc::new(AtomicU64::new(0));
                let count = Arc::clone(&seen);
                let stub = move |uri: axum::http::Uri| {
                    let ok = uri.path() == "/v1/tenants/default/collections/bench/search";
                    count.fetch_add(u64::from(ok), Ordering::Relaxed);
                    async move {
                        match ok {
                            true => {
                                r#"{"hits":[],"incomplete":false,"freshness":[]}"#.into_response()
                            }
                            false => StatusCode::NOT_FOUND.into_response(),
                        }
                    }
                };
                let bound = stubs.block_on(tokio::net::TcpListener::bind("127.0.0.1:0"));
                let listener = bound.unwrap();
                let base = format!("http://{}", listener.local_addr().unwrap());
                stubs.spawn(async move {
                    let app = axum::Router::new().fallback(stub);
                    axum::serve(listener, app).await.unwrap();
                });
                (base, seen)
            })
            .collect();
        let p = Params {
            url: format!("{},{}/", servers[0].0, servers[1].0),
            key_file: dir.path().join("keys"),
            set: dir.path().to_owned(),
            mode: Mode::Vector,
            users: 4,
            duration: Duration::from_millis(500),
            cycle: Duration::from_millis(100),
            ..params()
        };
        let s = run(&p).unwrap();
        let seen: Vec<u64> = (servers.iter())
            .map(|(_, n)| n.load(Ordering::Relaxed))
            .collect();
        // A first search on each, then the timed searches alternate between them.
        assert_eq!(seen[0] + seen[1], s.requests + 2, "{seen:?}");
        assert!(seen[0].abs_diff(seen[1]) <= 1, "{seen:?}");
        assert!(s.requests >= 4 && s.successful == s.requests, "{s:?}");
        assert_eq!(s.server, p.url);
    }

    #[test]
    fn a_429_is_waited_out_and_the_same_search_resent_counting_one_request() {
        runtime("test").unwrap().block_on(async {
            // Answers 429 (Retry-After 1), 200, then 429 (Retry-After 5) to the rest.
            let seen: Arc<Mutex<Vec<Bytes>>> = Arc::default();
            let bodies = Arc::clone(&seen);
            let stub = move |body: Bytes| async move {
                let mut seen = bodies.lock().unwrap();
                seen.push(body);
                match seen.len() {
                    1 => (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "1")]).into_response(),
                    2 => r#"{"hits":[],"incomplete":true,"freshness":[]}"#.into_response(),
                    _ => (StatusCode::TOO_MANY_REQUESTS, [("retry-after", "5")]).into_response(),
                }
            };
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            tokio::spawn(async {
                let app = axum::Router::new().fallback(stub);
                axum::serve(listener, app).await.unwrap();
            });
            let http = Arc::new(Http::new(&base, "default", "key"));
            let url: Arc<str> = format!("{}/bench/search", http.collections).into();
            let tally: Arc<Mutex<Tally>> = Arc::default();
            // One user sending one search.
            let one = |deadline| {
                let once = AtomicBool::new(true);
                let (http, url, tally) = (Arc::clone(&http), Arc::clone(&url), Arc::clone(&tally));
                Arc::new(move || {
                    once.swap(false, Ordering::Relaxed).then(|| {
                        let body = Bytes::from(r#"{"top_k":10}"#);
                        let tally = Arc::clone(&tally);
                        let search =
                            search(Arc::clone(&http), Arc::clone(&url), body, deadline, tally);
                        Box::pin(search) as Job
                    })
                }) as Next
            };

            let since = Instant::now();
            let deadline = since + Duration::from_secs(10);
            users_loop(1, Duration::from_secs(1), deadline, one(deadline)).await;
            let t = std::mem::take(&mut *tally.lock().unwrap());
            let s = summary(&params(), 1, since.elapsed().as_secs_f64(), t);
            assert_eq!((s.requests, s.successful, s.answers_429), (1, 1, 1));
            assert_eq!((s.incomplete, s.failures.len()), (1, 0));
            // Timed from the first send: the Retry-After wait is in it.
            assert!(s.latency_ms.min >= 1000.0, "{:?}", s.latency_ms);
            let seen_bodies = seen.lock().unwrap().clone();
            assert_eq!(seen_bodies, [r#"{"top_k":10}"#; 2]);

            // A Retry-After past the deadline: the request stops at the deadline, unsuccessful.
            let since = Instant::now();
            let deadline = since + Duration::from_millis(100);
            users_loop(1, Duration::from_secs(1), deadline, one(deadline)).await;
            assert!(since.elapsed() < Duration::from_secs(1));
            let t = std::mem::take(&mut *tally.lock().unwrap());
            let s = summary(&params(), 1, since.elapsed().as_secs_f64(), t);
            assert_eq!((s.requests, s.successful, s.answers_429), (1, 0, 1));
            assert_eq!(s.failures, BTreeMap::from([("deadline".into(), 1)]));
            assert_eq!(s.latency_ms, Latency::default());
        });
    }

    #[test]
    fn users_start_spread_over_the_first_cycle_then_send_one_search_per_cycle_or_at_once_if_slower()
    {
        runtime("test").unwrap().block_on(async {
            // A Server answering 200 after `delay`; requests `users` users send over `run`, and
            // when each reached the Server.
            let sent = |users: usize, delay: u64, run: u64| async move {
                let arrivals: Arc<Mutex<Vec<Instant>>> = Arc::default();
                let seen = Arc::clone(&arrivals);
                let stub = move || {
                    seen.lock().unwrap().push(Instant::now());
                    async move {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                        r#"{"hits":[],"incomplete":false,"freshness":[]}"#
                    }
                };
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let base = format!("http://{}", listener.local_addr().unwrap());
                tokio::spawn(async move {
                    let app = axum::Router::new().fallback(stub);
                    axum::serve(listener, app).await.unwrap();
                });
                let http = Arc::new(Http::new(&base, "default", "key"));
                let url: Arc<str> = format!("{}/bench/search", http.collections).into();
                let tally: Arc<Mutex<Tally>> = Arc::default();
                let since = Instant::now();
                let deadline = since + Duration::from_millis(run);
                let t = Arc::clone(&tally);
                let next: Next = Arc::new(move || {
                    let body = Bytes::from(r#"{"top_k":10}"#);
                    let search = search(
                        Arc::clone(&http),
                        Arc::clone(&url),
                        body,
                        deadline,
                        Arc::clone(&t),
                    );
                    Some(Box::pin(search) as Job)
                });
                users_loop(users, Duration::from_millis(200), deadline, next).await;
                let elapsed = since.elapsed();
                let t = std::mem::take(&mut *tally.lock().unwrap());
                assert_eq!(t.failures, BTreeMap::new());
                let at = arrivals.lock().unwrap().clone();
                (t.latencies.len(), elapsed, at)
            };
            // Answered at once: sent at 0, 200 and 400 ms, then waits out the deadline.
            let (n, elapsed, _) = sent(1, 0, 500).await;
            assert_eq!(n, 3);
            assert!(elapsed >= Duration::from_millis(500), "{elapsed:?}");
            // Answered in 300 ms, over the 200 ms cycle: sent at 0, 300 and 600 ms, no pause.
            assert_eq!(sent(1, 300, 800).await.0, 3);
            // 2 users start 100 ms apart over the first 200 ms cycle, not at once (without the
            // spread they arrive within microseconds; the 10 ms floor leaves room for late
            // timers on a busy machine).
            let (n, _, at) = sent(2, 0, 200).await;
            assert_eq!(n, 2);
            assert!(at[1] - at[0] >= Duration::from_millis(10), "{at:?}");
        });
    }

    #[test]
    fn the_summary_counts_requests_once_and_ranks_latencies_by_nearest_rank() {
        // 1 to 10 ms, out of order.
        let latencies = [7, 3, 10, 1, 9, 2, 8, 4, 6, 5].map(|ms| f64::from(ms) / 1e3);
        let t = Tally {
            latencies: latencies.to_vec(),
            retries_429: 4,
            failures: BTreeMap::from([("503".into(), 3), ("timeout".into(), 2)]),
            ..Default::default()
        };
        let s = summary(&params(), 3903, 2.5, t);
        assert_eq!((s.requests, s.successful, s.answers_429), (15, 10, 4));
        assert!(
            (s.successful_pct - 66.666).abs() < 0.01,
            "{}",
            s.successful_pct
        );
        assert_eq!(s.requests_per_s, 6.0);
        let l = &s.latency_ms;
        let ms = [l.min, l.p50, l.p80, l.p90, l.p99, l.max].map(|x| (x * 1e3).round() / 1e3);
        assert_eq!(ms, [1.0, 5.0, 8.0, 9.0, 10.0, 10.0]);
        assert!((l.avg - 5.5).abs() < 1e-9, "{}", l.avg);
        // Aligned blocks: the run, the requests, the latencies.
        let text = [
            "search-load   hybrid, 1 users for 1 s, cycle 1 s, warmup 0 s, top_k 10",
            "Server        http://127.0.0.1:1, tenant default, Collection bench",
            "Queries       3,903, seed 42",
            "",
            "Requests      over 2.50 s: the duration, plus answers after the deadline",
            "  sent                  15",
            "  successful            10  66.67 %",
            "  per second           6.0",
            "  429 answers            4  each waited out, the same search resent",
            "  unsuccessful           5  503: 3, timeout: 2",
            "  incomplete             0",
            "",
            "Latency, ms   successful searches, from the first send, 429 waits included",
            "  min                 1.00",
            "  avg                 5.50",
            "  p50 (median)        5.00",
            "  p80                 8.00",
            "  p90                 9.00",
            "  p99                10.00",
            "  max                10.00",
        ]
        .join("\n");
        assert_eq!(s.to_string(), text);
        assert_eq!([super::ms(5_437.186), super::ms(0.0)], ["5,437.19", "0.00"]);

        let json = serde_json::to_value(&s).unwrap();
        assert_eq!(json["mode"], "hybrid");
        assert_eq!(json["latency_ms"]["p80"], 8.0);
        assert_eq!(json["failures"]["503"], 3);

        // thoth-ng-aywd.1: `--nprobe` is recorded when a vector clause carries it.
        assert!(json["nprobe"].is_null());
        let at = |mode, nprobe| {
            let p = Params {
                mode,
                nprobe,
                ..params()
            };
            summary(&p, 1, 1.0, Tally::default())
        };
        let s = at(Mode::Vector, Some(64));
        let first =
            "search-load   vector, 1 users for 1 s, cycle 1 s, warmup 0 s, top_k 10, nprobe 64";
        assert_eq!(s.to_string().lines().next(), Some(first));
        assert_eq!(serde_json::to_value(&s).unwrap()["nprobe"], 64);
        assert_eq!(at(Mode::Bm25, Some(64)).nprobe, None);
    }
}
