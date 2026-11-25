//! The api workload at small N: an in-process Server and a set the test writes, through every
//! phase and both loops.
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use thoth_bench::api::{self, ApiConfig, Loop};
use thoth_bench::dataset::{splitmix, Dataset};
use thoth_engine::config::EngineConfig;
use thoth_engine::fs::RealFs;
use thoth_engine::telemetry::Telemetry;

const DIMS: usize = 16;

/// Writes `rows` vectors as an `.fbin` file. Their values are 16-bit floats, as the Server
/// stores them, so the exact neighbours of the file's rows are those of what is stored.
fn write_fbin(path: &Path, rows: usize, seed: u64) {
    let data = Dataset::new(seed, 16, 1.0, DIMS, 4);
    let mut out = Vec::new();
    out.extend((rows as u32).to_le_bytes());
    out.extend((DIMS as u32).to_le_bytes());
    for row in 0..rows as u64 {
        for x in data.vector(&mut splitmix(seed ^ row)) {
            out.extend(half::f16::from_f32(x).to_f32().to_le_bytes());
        }
    }
    std::fs::write(path, out).unwrap();
}

fn workload(set: &Path) -> String {
    format!(
        "dataset_dir: {}\ndocs: 300\ndims: {DIMS}\nshards: 2\ncohorts: 3\nbatch_docs: 10\n\
         ingest:\n  closed: {{ clients: 2, docs: 150 }}\n  \
         open: {{ rate: 30, duration: 5s, max_in_flight: 8 }}\n\
         search:\n  mix: {{ text: 1, vector: 1, hybrid: 1, filtered: 1 }}\n  \
         closed: {{ clients: 2, duration: 1s }}\n  \
         open: {{ rate: 50, duration: 1s, max_in_flight: 4 }}\n\
         searchable_timeout: 60s\nmin_recall_at_10: 1.0\n",
        set.display()
    )
}

/// A loop answered 200 only, with latencies in order.
fn answered(l: &Loop, what: &str) {
    assert!(l.requests > 0 && l.requests_per_s > 0.0, "{what}: {l:?}");
    assert_eq!(l.status.keys().collect::<Vec<_>>(), [&200], "{what}: {l:?}");
    assert_eq!(l.status[&200], l.requests, "{what}");
    assert_eq!((l.retries_429, l.transport_errors), (0, 0), "{what}");
    let t = &l.latency_s;
    assert!(
        0.0 < t.p50 && t.p50 <= t.p90 && t.p90 <= t.p99 && t.p99 <= t.p999 && t.p999 <= t.max,
        "{what}: {t:?}"
    );
}

/// A directory holding the set: 300 documents and 100 queries.
fn set(dir: &Path) -> std::path::PathBuf {
    let set = dir.join("set");
    std::fs::create_dir(&set).unwrap();
    write_fbin(&set.join("base.fbin"), 300, 7);
    write_fbin(&set.join("queries.fbin"), 100, 8);
    set
}

#[test]
fn the_api_workload_ingests_and_searches_through_an_in_process_server() {
    let dir = tempfile::tempdir().unwrap();
    let c = ApiConfig::from_yaml(&workload(&set(dir.path()))).unwrap();
    // Seals soon, so the documents are searchable soon after ingest.
    let mut engine = EngineConfig::default();
    engine.log.seal_age = Duration::from_millis(200);
    engine.log.maintenance_interval = Duration::from_millis(5);
    let data = dir.path().join("data");
    let r = api::run(Some(&data), engine, &c, &Telemetry::new()).unwrap();
    // Shown when the test fails.
    eprintln!("{}", r.summary().join("\n"));
    assert_eq!(r.failures, [""; 0]);
    assert_eq!(r.server, "in-process");

    // The closed loop stored its share and the open loop the rest, in batches of 10.
    answered(&r.ingest.closed, "ingest closed");
    answered(&r.ingest.open, "ingest open");
    assert_eq!(
        (r.ingest.closed.requests, r.ingest.closed.documents),
        (15, 150)
    );
    assert_eq!((r.ingest.open.requests, r.ingest.open.documents), (15, 150));
    assert_eq!(r.docs, 300);

    answered(&r.search.closed, "search closed");
    answered(&r.search.open, "search open");
    assert_eq!(r.search.closed.documents, 0);
    // Every request due was sent or dropped at the cap.
    assert_eq!(r.search.open.requests + r.search.open.dropped, 50);

    // A Shard this small is searched exactly, so the Server finds the exact neighbours.
    assert_eq!(
        (r.recall_at_10, r.recall_queries, r.recall_truth),
        (Some(1.0), 100, "exact")
    );
    assert_eq!(r.summary().len(), 5);
}

/// Both search durations at 0 s: an ingest-only run (e.g. to watch `/stats`). The wait until
/// searchable and the recall still run.
#[test]
fn a_workload_with_no_search_time_only_ingests() {
    let dir = tempfile::tempdir().unwrap();
    let workload = workload(&set(dir.path()))
        .replace("clients: 2, duration: 1s", "clients: 2, duration: 0s")
        .replace("rate: 50, duration: 1s", "rate: 50, duration: 0s");
    let c = ApiConfig::from_yaml(&workload).unwrap();
    let mut engine = EngineConfig::default();
    engine.log.seal_age = Duration::from_millis(200);
    engine.log.maintenance_interval = Duration::from_millis(5);
    let r = api::run(
        Some(&dir.path().join("data")),
        engine,
        &c,
        &Telemetry::new(),
    )
    .unwrap();
    eprintln!("{}", r.summary().join("\n"));
    assert_eq!(r.failures, [""; 0]);
    assert_eq!(r.docs, 300);
    let (closed, open) = (&r.search.closed, &r.search.open);
    assert_eq!((closed.requests, open.requests, open.dropped), (0, 0, 0));
    assert_eq!(r.recall_at_10, Some(1.0));
}

/// The binary, with vectors as JSON arrays: the report it writes and its summary.
#[test]
fn the_bench_binary_runs_the_api_workload_and_writes_its_report() {
    let dir = tempfile::tempdir().unwrap();
    let at = |file: &str| dir.path().join(file).to_str().unwrap().to_owned();
    let workload = format!("{}vector_form: array\n", workload(&set(dir.path())));
    std::fs::write(at("workload.yaml"), workload).unwrap();
    let engine = "log:\n  seal_age: 200ms\n  maintenance_interval: 5ms\n";
    std::fs::write(at("engine.yaml"), engine).unwrap();
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_thoth-bench"))
        .args(["--config", &at("engine.yaml"), "--workload", "api"])
        .args(["--workload-config", &at("workload.yaml")])
        .args(["--data-dir", &at("data"), "--report", &at("report.json")])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert!(
        stderr.contains("300 docs stored") && stderr.contains("recall@10 1.0000 over 100"),
        "{stderr}"
    );
    assert!(!stderr.contains("request served"), "{stderr}");

    let report = std::fs::read_to_string(at("report.json")).unwrap();
    let json: serde_json::Value = serde_json::from_str(&report).unwrap();
    assert_eq!(
        (&json["docs"], &json["recall_at_10"], &json["recall_truth"]),
        (&300.into(), &1.0.into(), &"exact".into()),
        "{report}"
    );
    assert_eq!(json["failures"], serde_json::json!([]), "{report}");
    for phase in ["ingest", "search"] {
        for lp in ["closed", "open"] {
            let l = &json[phase][lp];
            let numbers = ["seconds", "requests", "documents", "requests_per_s"];
            let counts = ["retries_429", "dropped", "transport_errors", "incomplete"];
            for number in numbers.iter().chain(&counts) {
                assert!(l[number].is_number(), "{phase}.{lp}.{number}: {l}");
            }
            for quantile in ["p50", "p90", "p99", "p999", "max"] {
                assert!(l["latency_s"][quantile].is_number(), "{phase}.{lp}: {l}");
            }
            assert_eq!(l["status"]["200"], l["requests"], "{phase}.{lp}: {l}");
        }
    }
    assert!(json["searchable_seconds"].is_number(), "{report}");
}

/// A Server the bench did not start, at `server.url`, with its key read from `server.key_file`.
#[test]
fn the_api_workload_drives_the_server_at_a_url() {
    let dir = tempfile::tempdir().unwrap();
    let at = |file: &str| dir.path().join(file);
    let mut config = thoth_server::config::Config::default();
    config.engine.log.seal_age = Duration::from_millis(200);
    config.engine.log.maintenance_interval = Duration::from_millis(5);
    let s = &mut config.server;
    (s.data_dir, s.max_shards_per_collection) = (at("data"), 2);
    (s.management_key_file, s.document_key_file) = (at("management.keys"), at("document.keys"));
    s.api_bind.set_port(0);
    s.admin_bind.set_port(0);
    std::fs::write(&s.management_key_file, "a-management-key\nanother\n").unwrap();
    std::fs::write(&s.document_key_file, "").unwrap();
    std::fs::write(at("wrong.key"), "not-a-key\n").unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let server = thoth_server::Server::bind(config, Arc::new(RealFs), Telemetry::new());
    let server = runtime.block_on(server).unwrap();
    let url = format!("http://{}", server.api_addr().unwrap());
    let serving = runtime.spawn(server.serve());

    let workload = workload(&set(dir.path())).replace("duration: 1s", "duration: 200ms");
    let run = |key_file: &str| {
        let key_file = at(key_file);
        let target = format!(
            "server:\n  url: {url}/\n  key_file: {}\n",
            key_file.display()
        );
        let c = ApiConfig::from_yaml(&format!("{workload}{target}")).unwrap();
        api::run(None, EngineConfig::default(), &c, &Telemetry::new()).unwrap()
    };
    // A key the Server does not know fails the run at its first call.
    let refused = run("wrong.key");
    assert!(
        refused.failures[0].contains("create answered 401"),
        "{refused:?}"
    );
    assert_eq!(refused.docs, 0);

    let r = run("management.keys");
    eprintln!("{}", r.summary().join("\n"));
    assert_eq!(r.failures, [""; 0]);
    assert_eq!(r.server, format!("{url}/"));
    assert_eq!((r.docs, r.recall_at_10), (300, Some(1.0)));
    answered(&r.search.open, "search open");
    assert!(!serving.is_finished());
}

/// The search-load binary against a Server whose `bench` Collection the api workload filled:
/// its usage errors, a first search refused, and a short hybrid run with its JSON summary.
#[test]
fn the_search_load_binary_searches_the_bench_collection_of_a_server() {
    let dir = tempfile::tempdir().unwrap();
    let at = |file: &str| dir.path().join(file);
    let mut config = thoth_server::config::Config::default();
    config.engine.log.seal_age = Duration::from_millis(200);
    config.engine.log.maintenance_interval = Duration::from_millis(5);
    let s = &mut config.server;
    (s.data_dir, s.max_shards_per_collection) = (at("data"), 2);
    (s.management_key_file, s.document_key_file) = (at("management.keys"), at("document.keys"));
    s.api_bind.set_port(0);
    s.admin_bind.set_port(0);
    std::fs::write(&s.management_key_file, "a-management-key\n").unwrap();
    std::fs::write(&s.document_key_file, "").unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let server = thoth_server::Server::bind(config, Arc::new(RealFs), Telemetry::new());
    let server = runtime.block_on(server).unwrap();
    let url = format!("http://{}", server.api_addr().unwrap());
    let _serving = runtime.spawn(server.serve());

    // The set with text: document i's words and query i's title share `word{i % 7}`.
    let set = set(dir.path());
    let lines = |n: usize, line: &dyn Fn(usize) -> String| {
        (0..n).map(|i| line(i) + "\n").collect::<String>()
    };
    let corpus = lines(300, &|i| {
        format!(r#"{{"title":"doc {i}","text":"word{} common"}}"#, i % 7)
    });
    std::fs::write(set.join("corpus.jsonl"), corpus).unwrap();
    let queries = lines(100, &|i| {
        format!(r#"{{"title":"word{}","text":""}}"#, i % 7)
    });
    std::fs::write(set.join("queries.jsonl"), queries).unwrap();
    let key_file = at("management.keys");
    let workload = workload(&set).replace("duration: 1s", "duration: 200ms");
    let target = format!(
        "server:\n  url: {url}\n  key_file: {}\n",
        key_file.display()
    );
    let c = ApiConfig::from_yaml(&format!("{workload}{target}")).unwrap();
    let filled = api::run(None, EngineConfig::default(), &c, &Telemetry::new()).unwrap();
    assert_eq!(filled.failures, [""; 0]);

    let load = |extra: &[&str]| {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_search-load"))
            .args(["--url", &url, "--key-file", key_file.to_str().unwrap()])
            .args(["--set", set.to_str().unwrap(), "--users", "4"])
            .args(extra)
            .output()
            .unwrap();
        let text = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
        (out.status.code(), text(&out.stdout), text(&out.stderr))
    };
    let (code, _, stderr) = load(&["--mode", "fuzzy", "--duration", "1s"]);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("not bm25, vector or hybrid"), "{stderr}");
    let (code, _, stderr) = load(&["--mode", "bm25"]);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("--duration is required"), "{stderr}");
    let (code, _, stderr) = load(&[
        "--mode",
        "vector",
        "--duration",
        "1s",
        "--collection",
        "nope",
    ]);
    assert_eq!(code, Some(1), "{stderr}");
    assert!(
        stderr.contains("the first search was answered 404"),
        "{stderr}"
    );

    let json = at("load.json");
    let (code, stdout, stderr) = load(&[
        "--mode",
        "hybrid",
        "--duration",
        "1s",
        "--warmup",
        "1s",
        "--json",
        json.to_str().unwrap(),
    ]);
    assert_eq!(code, Some(0), "{stderr}");
    eprintln!("{stdout}");
    assert!(
        stdout.contains("search-load   hybrid, 4 users for 1 s"),
        "{stdout}"
    );
    let s: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(json).unwrap()).unwrap();
    // 4 users for 1 s, one search each (the next would start at the deadline), after a 1 s
    // warmup whose 4 searches do not count.
    assert_eq!(
        (&s["requests"], &s["cycle_s"]),
        (&4.into(), &1.0.into()),
        "{s}"
    );
    assert_eq!(s["warmup_s"], 1.0, "{s}");
    assert_eq!(s["successful"], s["requests"], "{s}");
    assert_eq!(s["successful_pct"], 100.0, "{s}");
    assert_eq!((&s["queries"], &s["mode"]), (&100.into(), &"hybrid".into()));
    assert_eq!(s["failures"], serde_json::json!({}), "{s}");
    let l = &s["latency_ms"];
    let ms = ["min", "p50", "p80", "p90", "p99", "max"].map(|q| l[q].as_f64().unwrap());
    assert!(ms[0] > 0.0 && ms.windows(2).all(|w| w[0] <= w[1]), "{l}");

    // No pause: each user sends its next search as soon as the last is answered.
    let (code, stdout, stderr) = load(&[
        "--mode",
        "bm25",
        "--duration",
        "1s",
        "--cycle",
        "0s",
        "--json",
        at("stress.json").to_str().unwrap(),
    ]);
    assert_eq!(code, Some(0), "{stderr}");
    assert!(stdout.contains("cycle 0 s"), "{stdout}");
    let s: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(at("stress.json")).unwrap()).unwrap();
    assert!(s["requests"].as_u64().unwrap() > 4, "{s}");
}

#[test]
fn a_workload_is_checked_and_the_shipped_one_loads() {
    let shipped = concat!(env!("CARGO_MANIFEST_DIR"), "/config/api-cohere.yaml");
    let c = ApiConfig::from_yaml(&std::fs::read_to_string(shipped).unwrap()).unwrap();
    assert!(c.ingest.closed.docs < c.docs && c.server.url.is_none());
    // Its open loop is given the time to ingest what the closed loop leaves.
    let open = &c.ingest.open;
    let reach = open.rate * open.duration.as_secs_f64() * c.batch_docs as f64;
    assert!(reach >= (c.docs - c.ingest.closed.docs) as f64);

    let valid = workload(Path::new("/set"));
    assert!(ApiConfig::from_yaml(&valid).is_ok());
    for (bad, why) in [
        (String::new(), "dataset_dir"),
        (
            valid.replace("docs: 150", "docs: 301"),
            "ingest.closed.docs",
        ),
        (valid.replace("rate: 30", "rate: 0"), "rate"),
        (
            valid.replace(
                "text: 1, vector: 1, hybrid: 1, filtered: 1",
                "text: 0, vector: 0, hybrid: 0, filtered: 0",
            ),
            "search.mix",
        ),
        (
            format!("{valid}server:\n  url: http://127.0.0.1:1\n"),
            "key_file",
        ),
        (format!("{valid}nope: 1\n"), "nope"),
    ] {
        let refused = ApiConfig::from_yaml(&bad).unwrap_err();
        assert!(refused.contains(why), "{why}: {refused}");
    }
    // A loop of 0 s never sends, so its rate and cap may be 0; an ingest may be closed loop only.
    let idle = valid.replace(
        "rate: 50, duration: 1s, max_in_flight: 4",
        "rate: 0, duration: 0s, max_in_flight: 0",
    );
    assert!(ApiConfig::from_yaml(&idle).is_ok(), "{idle}");
    let refused = valid.replace("rate: 50, duration: 1s", "rate: 0, duration: 1s");
    assert!(ApiConfig::from_yaml(&refused).unwrap_err().contains("rate"));
    assert!(ApiConfig::from_yaml(&valid.replace("docs: 150", "docs: 300")).is_ok());
}

fn quick_engine() -> EngineConfig {
    let mut engine = EngineConfig::default();
    engine.log.seal_age = Duration::from_millis(200);
    engine.log.maintenance_interval = Duration::from_millis(5);
    engine
}

/// `closed.docs` at `docs`: the open ingest has nothing to send, and the open search loop, at
/// 0 s, a rate of 0.
#[test]
fn an_ingest_wholly_closed_loop_leaves_the_open_loop_empty() {
    let dir = tempfile::tempdir().unwrap();
    let workload = workload(&set(dir.path()))
        .replace("docs: 150", "docs: 300")
        .replace("clients: 2, duration: 1s", "clients: 2, duration: 0s")
        .replace(
            "rate: 50, duration: 1s, max_in_flight: 4",
            "rate: 0, duration: 0s, max_in_flight: 0",
        );
    let c = ApiConfig::from_yaml(&workload).unwrap();
    let data = dir.path().join("data");
    let r = api::run(Some(&data), quick_engine(), &c, &Telemetry::new()).unwrap();
    eprintln!("{}", r.summary().join("\n"));
    assert_eq!(r.failures, [""; 0]);
    assert_eq!(
        (r.docs, r.docs_requested, r.ingest.closed.documents),
        (300, 300, 300)
    );
    let open = &r.ingest.open;
    assert_eq!((open.requests, open.documents, open.dropped), (0, 0, 0));
    assert!(
        open.requests_per_s == 0.0 && open.latency_s.max == 0.0,
        "{open:?}"
    );
    assert_eq!(r.recall_at_10, Some(1.0));
    assert_eq!(r.summary().len(), 5, "no warning");
}

/// An open ingest whose duration ends first: the run passes on what it stored, and says so.
#[test]
fn an_open_ingest_out_of_time_passes_with_a_warning() {
    let dir = tempfile::tempdir().unwrap();
    let workload = workload(&set(dir.path()))
        .replace("rate: 30, duration: 5s", "rate: 10, duration: 200ms")
        .replace("clients: 2, duration: 1s", "clients: 2, duration: 0s")
        .replace("rate: 50, duration: 1s", "rate: 50, duration: 0s");
    let c = ApiConfig::from_yaml(&workload).unwrap();
    let data = dir.path().join("data");
    let r = api::run(Some(&data), quick_engine(), &c, &Telemetry::new()).unwrap();
    let summary = r.summary().join("\n");
    eprintln!("{summary}");
    assert_eq!(r.failures, [""; 0]);
    // Due at 0 and 100 ms: two batches of 10.
    assert_eq!((r.docs, r.docs_requested), (170, 300));
    assert!(
        summary.contains("warning: stored 170 of 300 documents"),
        "{summary}"
    );
    // Judged on the documents stored.
    assert_eq!((r.recall_at_10, r.recall_truth), (Some(1.0), "exact"));
}

/// A set of other dims: the error names the workload's field, `dims`.
#[test]
fn a_set_of_other_dims_names_the_dims_field() {
    let dir = tempfile::tempdir().unwrap();
    let workload = workload(&set(dir.path())).replace("dims: 16", "dims: 8");
    let c = ApiConfig::from_yaml(&workload).unwrap();
    let data = dir.path().join("data");
    let e = api::run(Some(&data), quick_engine(), &c, &Telemetry::new()).unwrap_err();
    assert!(e.contains("dims is 8: set dims to the files'"), "{e}");
}
