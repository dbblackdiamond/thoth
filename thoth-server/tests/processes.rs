//! Several Server processes on one machine, through the real transport (clustering design
//! section 14): each is the `thoth-server` binary over a data directory of its own, its three
//! listeners on loopback ports the system picks, read back from its log. Each is stopped with
//! SIGTERM, and killed when a test fails first. The processes of a test start together. A file
//! is copied from a process that is this test binary serving only a cluster listener
//! ([`offering_process`]): no Server offers a file of its own yet.
mod common;

use common::{runtime, MANAGEMENT_KEY};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use thoth_engine::fs::{Fs, RealFs};
use thoth_server::catalog::{CatalogStore, Cluster, Level, NodeAddr};
use thoth_server::file_copy::{self, fetch, CopyError, Offers};
use thoth_server::raft::{Join, JoinAnswer};
use thoth_server::transport::http2::Http2;
use thoth_server::transport::{CallError, Handler, Network};

const CLUSTER_KEY: &str = "cluster-key-for-processes";
/// How long a step may take, on a loaded machine, before the test fails.
const WAIT: Duration = Duration::from_secs(60);

/// A Server process, and where it listens.
struct Server {
    child: Child,
    /// Every line it logged, shown when a test fails.
    log: Arc<Mutex<Vec<String>>>,
    api: String,
    admin: String,
    cluster: String,
    /// Its data directory, which holds its configuration and key files too.
    dir: Option<tempfile::TempDir>,
}

type Spawned = (Child, Arc<Mutex<Vec<String>>>, tempfile::TempDir);

/// Starts a Server over `dir` holding `cluster_key`, without waiting for it to listen.
fn spawn(dir: tempfile::TempDir, cluster_key: &str) -> Spawned {
    spawn_tuned(dir, cluster_key, "")
}

/// [`spawn`], `tuned`'s lines (each indented two spaces) added to the engine's configuration.
fn spawn_tuned(dir: tempfile::TempDir, cluster_key: &str, tuned: &str) -> Spawned {
    spawn_at(dir, cluster_key, tuned, "127.0.0.1:0")
}

/// [`spawn_tuned`], its cluster listener at `cluster_bind`.
fn spawn_at(dir: tempfile::TempDir, cluster_key: &str, tuned: &str, cluster_bind: &str) -> Spawned {
    let d = dir.path().display();
    for (name, key) in [
        ("management.keys", MANAGEMENT_KEY),
        ("document.keys", ""),
        ("cluster.key", cluster_key),
    ] {
        std::fs::write(dir.path().join(name), key).unwrap();
    }
    // Few cores: the processes of a test share the machine, but for a Move measured at scale.
    let cores = match at_scale() {
        true => "",
        false => "  cpu:\n    cores: 2\n",
    };
    let engine = match format!("{cores}{tuned}") {
        lines if lines.is_empty() => lines,
        lines => format!("engine:\n{lines}"),
    };
    let pace = std::env::var(MOVE_PACE).map_or(String::new(), |pace| {
        format!("  move_bytes_per_second: {pace}\n")
    });
    let config = format!(
        "{engine}server:
  data_dir: {d}
  api_bind: 127.0.0.1:0
  admin_bind: 127.0.0.1:0
  cluster_bind: {cluster_bind}
  management_key_file: {d}/management.keys
  document_key_file: {d}/document.keys
  cluster_key_file: {d}/cluster.key
  request_deadline: 5s
{pace}"
    );
    std::fs::write(dir.path().join("config.yaml"), config).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_thoth-server"))
        .arg(dir.path().join("config.yaml"))
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let log = Arc::<Mutex<Vec<String>>>::default();
    let (lines, into) = (
        BufReader::new(child.stdout.take().unwrap()),
        Arc::clone(&log),
    );
    std::thread::spawn(move || {
        for line in lines.lines().map_while(Result::ok) {
            into.lock().unwrap().push(line);
        }
    });
    (child, log, dir)
}

/// Servers holding each of `keys`, each over a new data directory, started together, each once
/// it is ready.
fn start<const N: usize>(keys: [&str; N]) -> [Server; N] {
    keys.map(|key| spawn(tempfile::tempdir().unwrap(), key))
        .map(ready)
}

/// The Server `spawn` started, once it is ready.
fn ready((mut child, log, dir): Spawned) -> Server {
    let start = Instant::now();
    let listens = loop {
        let lines = log.lock().unwrap().clone();
        let line = lines.iter().find_map(|l| {
            let line: Value = serde_json::from_str(l).ok()?;
            (line["fields"]["message"] == "the Server listens").then_some(line)
        });
        if let Some(line) = line {
            break line["fields"].clone();
        }
        assert!(child.try_wait().unwrap().is_none(), "it exited: {lines:#?}");
        assert!(start.elapsed() < WAIT, "it does not listen: {lines:#?}");
        std::thread::sleep(Duration::from_millis(10));
    };
    let address = |name: &str| listens[name].as_str().unwrap().to_owned();
    let server = Server {
        api: address("api"),
        admin: address("admin"),
        cluster: address("cluster"),
        child,
        log,
        dir: Some(dir),
    };
    while server.call("GET", "/readyz", None, "").0 != 200 {
        assert!(start.elapsed() < WAIT, "it is not ready");
        std::thread::sleep(Duration::from_millis(10));
    }
    server
}

impl Server {
    /// One HTTP/1.1 request to the admin listener, with `key` or none: the status and the body.
    fn call(&self, method: &str, path: &str, key: Option<&str>, body: &str) -> (u16, Value) {
        http(&self.admin, method, path, key, body)
    }

    /// The Node listing of its admin listener.
    fn nodes(&self) -> Value {
        let (status, listing) = self.call("GET", "/cluster/nodes", None, "");
        assert_eq!(status, 200, "{listing}");
        listing
    }

    /// SIGTERM, and a clean exit: its data directory, to start it again on.
    fn stop(mut self) -> tempfile::TempDir {
        let pid = self.child.id().to_string();
        let sent = Command::new("kill").args(["-TERM", &pid]).status().unwrap();
        assert!(sent.success());
        let start = Instant::now();
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(start.elapsed() < WAIT, "it does not stop");
            std::thread::sleep(Duration::from_millis(10));
        };
        assert!(status.success(), "{status}");
        self.dir.take().unwrap()
    }

    /// The fields of each line it logged with `message`.
    fn logged(&self, message: &str) -> Vec<Value> {
        let lines = self.log.lock().unwrap();
        (lines
            .iter()
            .filter_map(|l| serde_json::from_str::<Value>(l).ok()))
        .filter(|l| l["fields"]["message"] == message)
        .map(|l| l["fields"].clone())
        .collect()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{}:\n{}", self.admin, self.log.lock().unwrap().join("\n"));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// One HTTP/1.1 request to `address`, with `key` or none: the status and the JSON body, or null.
fn http(address: &str, method: &str, path: &str, key: Option<&str>, body: &str) -> (u16, Value) {
    http_as(address, (method, path), (key, None), body)
}

/// [`http`] under the Op id `op_id`, if any.
fn http_as(
    address: &str,
    (method, path): (&str, &str),
    (key, op_id): (Option<&str>, Option<&str>),
    body: &str,
) -> (u16, Value) {
    let mut stream = TcpStream::connect(address).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    let key = key.map_or(String::new(), |k| format!("authorization: Bearer {k}\r\n"));
    let op_id = op_id.map_or(String::new(), |o| format!("op-id: {o}\r\n"));
    let length = body.len();
    write!(stream, "{method} {path} HTTP/1.1\r\nhost: {address}\r\n{key}{op_id}content-type: application/json\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}").unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    (status, serde_json::from_str(body).unwrap_or(Value::Null))
}

/// Sends the create `body` to the API at `address` until it answers 201, as a client does after
/// a 503 or 504: on a loaded machine opening a Shard outlasts the 5 s request deadline
/// (thoth-ng-y5g3).
fn created(address: &str, body: &str) {
    let collections = "/v1/tenants/default/collections";
    let start = Instant::now();
    loop {
        let (status, answer) = http(address, "POST", collections, Some(MANAGEMENT_KEY), body);
        if !matches!(status, 503 | 504) || start.elapsed() > Duration::from_secs(120) {
            assert_eq!(status, 201, "{answer}");
            return;
        }
    }
}

/// Waits until every one of `servers` lists the same Nodes, and returns the listing.
fn same_listing(servers: &[&Server]) -> Value {
    let start = Instant::now();
    loop {
        let listings: Vec<Value> = servers.iter().map(|s| s.nodes()).collect();
        if listings.iter().all(|l| *l == listings[0]) {
            return listings[0].clone();
        }
        assert!(start.elapsed() < WAIT, "{listings:#?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn two_servers_join_and_read_the_same_node_listing_from_both() {
    let [a, b] = start([CLUSTER_KEY, CLUSTER_KEY]);
    let join = json!({ "address": a.cluster }).to_string();
    let (status, joined) = b.call("POST", "/cluster/join", Some(MANAGEMENT_KEY), &join);
    assert_eq!(status, 200, "{joined}");
    let listing = same_listing(&[&a, &b]);
    assert_eq!(listing, joined);
    // Each Node is listed at the cluster address it listens at.
    let mut listed: Vec<&str> = (listing["nodes"].as_array().unwrap().iter())
        .map(|n| n["cluster"].as_str().unwrap())
        .collect();
    listed.sort();
    let mut listens = [a.cluster.as_str(), b.cluster.as_str()];
    listens.sort();
    assert_eq!(listed, listens, "{listing}");
    // A create on B, which is not the Leader, goes to A, and places a Shard on each Node.
    let notes = json!({ "name": "notes", "shards": 2 }).to_string();
    created(&b.api, &notes);
    let (_, placement) = a.call("GET", "/cluster/placement", None, "");
    assert_eq!(
        b.call("GET", "/cluster/placement", None, ""),
        (200, placement.clone())
    );
    let shards = placement["collections"][0]["shards"].as_array().unwrap();
    let mut placed: Vec<&Value> = shards.iter().map(|s| &s["placement"][0]).collect();
    placed.sort_by_key(|id| id.as_str());
    let mut ids: Vec<&Value> = (listing["nodes"].as_array().unwrap().iter())
        .map(|n| &n["id"])
        .collect();
    ids.sort_by_key(|id| id.as_str());
    assert_eq!(placed, ids, "{placement}");
    a.stop();
    b.stop();
}

/// One admin call with the management key through `server`, again while it answers `again`, for
/// at most two minutes: its first other answer.
fn admin(server: &Server, (method, path): (&str, &str), body: &str, again: u16) -> (u16, Value) {
    let start = Instant::now();
    loop {
        let answer = server.call(method, path, Some(MANAGEMENT_KEY), body);
        if answer.0 != again || start.elapsed() > Duration::from_secs(120) {
            return answer;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// thoth-ng-5eyq.102, the steps of clustering design section 13.4: three Servers, every Shard
/// with a Data Replica on each, one of them, the Catalog's Leader, killed and its disk lost. Back
/// on an empty data directory at the same cluster address it cannot join: the lost Node holds the
/// address, and cannot leave, no Node being free to replace its Data Replicas. Removed as lost, it
/// leaves; the Server joins as a new Node, every Shard is given its third Data Replica there, and
/// holds every write acknowledged before and meanwhile: with another Server killed, the writes
/// need it; with both others killed, its Replicas alone answer a search with every document.
#[test]
fn one_of_three_servers_whose_disk_is_lost_comes_back_empty_at_its_address_and_holds_every_write() {
    let [a, b, c] = start([CLUSTER_KEY; 3]);
    let join = json!({ "address": a.cluster }).to_string();
    for server in [&b, &c] {
        let (status, joined) = server.call("POST", "/cluster/join", Some(MANAGEMENT_KEY), &join);
        assert_eq!(status, 200, "{joined}");
    }
    let listing = same_listing(&[&a, &b, &c]);
    let id_at = |listing: &Value, address: &str| {
        let nodes = listing["nodes"].as_array().unwrap();
        let node = nodes.iter().find(|n| n["cluster"] == address);
        node.map(|n| n["id"].as_str().unwrap().to_owned())
    };
    let lost = id_at(&listing, &a.cluster).unwrap();
    let notes = json!({ "name": "notes", "shards": 3, "data_replicas": 3,
        "fields": { "n": { "filter": true }, "title": { "text": {} } } });
    created(&b.api, &notes.to_string());
    let collection = "/v1/tenants/default/collections/notes/documents";
    let put = |server: &Server, i: u64| {
        let (path, start) = (format!("{collection}/pk-{i}"), Instant::now());
        let body = json!({ "fields": { "n": i, "title": format!("note {i}") } }).to_string();
        loop {
            let (status, answer) = http(&server.api, "PUT", &path, Some(MANAGEMENT_KEY), &body);
            if status == 200 {
                return;
            }
            assert!(matches!(status, 503 | 504), "{status}: {answer}");
            assert!(start.elapsed() < WAIT, "pk-{i}: {answer}");
        }
    };
    for i in 0..60 {
        put([&a, &b, &c][i as usize % 3], i);
    }
    let (drain, node) = (
        format!("/cluster/nodes/{lost}/drain"),
        format!("/cluster/nodes/{lost}"),
    );
    let as_lost = format!("{node}?lost=true");
    let refused = |answer: (u16, Value), why: &str| {
        assert_eq!(answer.0, 409, "{}", answer.1);
        let message = answer.1["error"]["message"].as_str().unwrap();
        assert!(message.contains(why), "{message}");
    };
    // Up, it is not lost, whatever the operator says.
    refused(admin(&b, ("DELETE", &as_lost), "", 503), "is up");

    // Its disk lost with it.
    let (at, mut a) = (a.cluster.clone(), a);
    a.child.kill().unwrap();
    a.child.wait().unwrap();
    drop(a.dir.take());
    drop(a);
    for i in 60..120 {
        put([&b, &c][i as usize % 2], i);
    }
    let back = spawn_at(tempfile::tempdir().unwrap(), CLUSTER_KEY, "", &at);
    let back = ready(back);
    assert_eq!(back.cluster, at);
    let join = json!({ "address": b.cluster }).to_string();
    let joins = ("POST", "/cluster/join");
    refused(
        admin(&back, joins, &join, 503),
        "holds that cluster address",
    );

    // Drained, no Node is free to replace its Data Replicas: it cannot leave but as lost.
    let (status, answer) = admin(&b, ("POST", &drain), "", 503);
    assert_eq!(status, 200, "{answer}");
    refused(admin(&b, ("DELETE", &node), "", 503), "?lost=true");
    let (status, listing) = admin(&b, ("DELETE", &as_lost), "", 503);
    assert_eq!(status, 200, "{listing}");
    assert_eq!(id_at(&listing, &at), None, "{listing}");
    for i in 120..180 {
        put([&b, &c][i as usize % 2], i);
    }

    let (status, listing) = admin(&back, joins, &join, 503);
    assert_eq!(status, 200, "{listing}");
    let new = id_at(&listing, &at).unwrap();
    assert_ne!(new, lost);
    let start = Instant::now();
    loop {
        let (_, placement) = b.call("GET", "/cluster/placement", None, "");
        let shards = placement["collections"][0]["shards"].as_array().unwrap();
        let whole = |s: &Value| {
            let data = s["data_replicas"].as_array().unwrap();
            data.len() == 3
                && data.contains(&json!(new))
                && s["replacements"].as_object().is_none_or(|r| r.is_empty())
        };
        if shards.len() == 3 && shards.iter().all(whole) {
            break;
        }
        assert!(start.elapsed() < WAIT * 3, "{placement:#}");
        std::thread::sleep(Duration::from_millis(100));
    }

    // Another Server gone, each write needs the new Node, one of the two left of three.
    let (mut b, mut c) = (b, c);
    c.child.kill().unwrap();
    for i in 180..210 {
        put([&b, &back][i as usize % 2], i);
    }
    // The last of the others gone, only its own Replicas can answer.
    b.child.kill().unwrap();
    let query = json!({ "text": { "query": "note" }, "top_k": 500, "allow_stale": true });
    let search = "/v1/tenants/default/collections/notes/search";
    let start = Instant::now();
    loop {
        let body = query.to_string();
        let (status, found) = http(&back.api, "POST", search, Some(MANAGEMENT_KEY), &body);
        let hits = found["hits"].as_array();
        if status == 200 && hits.is_some_and(|hits| hits.len() == 210) {
            break;
        }
        let known = matches!(status, 200 | 503 | 504);
        assert!(known && start.elapsed() < WAIT, "{status}: {found}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn a_call_without_the_cluster_key_is_refused_and_one_with_an_unknown_field_is_answered() {
    let [a, other] = start([CLUSTER_KEY, "another-cluster-key"]);
    // A Join from a later release, with a field this one does not know. It names its release:
    // the cluster, at this release's level, refuses a Node that records none.
    let join = Join {
        id: 1,
        addr: NodeAddr {
            api: None,
            api_address: None,
            cluster: Some("127.0.0.1:1".into()),
            release: Some("99.0.0".into()),
        },
        add: false,
        forwarded: false,
    };
    let ciborium::Value::Map(mut fields) = ciborium::Value::serialized(&join).unwrap() else {
        unreachable!("a struct is a map")
    };
    fields.push(("from_a_later_release".into(), 7.into()));
    let message = ciborium::Value::Map(vec![("Join".into(), ciborium::Value::Map(fields))]);
    let mut bytes = Vec::new();
    ciborium::into_writer(&message, &mut bytes).unwrap();
    let rt = runtime();
    let call = |key: &str| {
        let transport = Http2::new(key).unwrap().transport("");
        rt.block_on(transport.call(&a.cluster, bytes.clone()))
    };
    let answer = call(CLUSTER_KEY).unwrap();
    let answer: Result<JoinAnswer, String> = ciborium::from_reader(answer.as_slice()).unwrap();
    assert_eq!(answer, Ok(JoinAnswer::Welcome));
    // With another cluster key, or none: refused.
    let refused = Err(CallError::Refused(a.cluster.clone()));
    assert_eq!(call("another-cluster-key"), refused);
    assert_eq!(http(&a.cluster, "POST", "/", None, "").0, 401);
    // So a Node holding another key is refused the join, and nothing changes.
    let join = json!({ "address": a.cluster }).to_string();
    let (status, body) = other.call("POST", "/cluster/join", Some(MANAGEMENT_KEY), &join);
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["error"]["code"], "join_refused", "{body}");
    assert_eq!(a.nodes()["nodes"].as_array().unwrap().len(), 1);
    a.stop();
    other.stop();
}

#[test]
fn a_server_restarted_on_another_port_is_listed_at_its_new_address() {
    let [a] = start([CLUSTER_KEY]);
    let version = a.nodes()["version"].as_u64().unwrap();
    // Its cluster listener binds port 0 again: almost surely another port.
    let a = ready(spawn(a.stop(), CLUSTER_KEY));
    let listing = a.nodes();
    assert_eq!(listing["nodes"][0]["cluster"], a.cluster, "{listing}");
    // Listed at the release it runs, the same: no change for it.
    let release = env!("CARGO_PKG_VERSION");
    assert_eq!(listing["nodes"][0]["release"], release, "{listing}");
    // A new Server records its new address at version 0 (thoth-ng-yyyx.138).
    assert_eq!((version, &listing["version"]), (0, &json!(0)), "{listing}");
    a.stop();
}

#[test]
fn a_server_whose_catalog_holds_a_cluster_level_above_its_release_exits_saying_why() {
    // A data directory whose Catalog holds the cluster level 99.0.0, as a Node of that release
    // leaves it: a catalog file holding it, which its Node, opened here as that release,
    // converts. No raise makes it: the Leader raises no level above the release it runs, this
    // one.
    let dir = tempfile::tempdir().unwrap();
    let level = Level(99, 0, 0);
    let json = json!({ "version": 1, "collections": [], "level": level }).to_string();
    let mut bytes = format!("{:08x}\n", crc32c::crc32c(json.as_bytes())).into_bytes();
    bytes.extend_from_slice(json.as_bytes());
    std::fs::write(dir.path().join("catalog-000001"), bytes).unwrap();
    let addr = NodeAddr {
        release: Some("99.0.0".into()),
        ..Default::default()
    };
    let store = CatalogStore::open(Arc::new(RealFs), dir.path(), addr, Cluster::default());
    let store = store.unwrap();
    assert_eq!(store.snapshot().level, Some(level));
    let id = store.id();
    drop(store);
    // This release does not start on it: it exits non-zero, its last line naming its release,
    // the level and what to do, and never serves its API.
    let (mut child, log, _dir) = spawn(dir, CLUSTER_KEY);
    let start = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        assert!(start.elapsed() < WAIT, "it does not exit");
        std::thread::sleep(Duration::from_millis(10));
    };
    assert!(!status.success(), "{status}");
    let lines = loop {
        let lines = log.lock().unwrap().clone();
        if lines.iter().any(|l| l.contains("the Server stopped")) {
            break lines;
        }
        assert!(start.elapsed() < WAIT, "{lines:#?}");
        std::thread::sleep(Duration::from_millis(10));
    };
    let last: Value = serde_json::from_str(lines.last().unwrap()).unwrap();
    let release = env!("CARGO_PKG_VERSION");
    let why = format!(
        "Node {id} runs release {release}, earlier than 99.0.0, the cluster level: start it on \
         release 99.0.0 or a later one (the level is never lowered: going back is restoring the \
         data directories copied before the upgrade)"
    );
    let error = format!("loading the catalog: {why}");
    assert_eq!(last["level"], "ERROR", "{lines:#?}");
    assert_eq!(last["fields"]["error"], error, "{lines:#?}");
    assert!(!lines.iter().any(|l| l.contains("the Server started")));
}

#[test]
fn a_server_whose_leader_sends_it_an_entry_its_release_cannot_read_exits_saying_why() {
    use ciborium::Value as Cbor;
    let member = |value: &Cbor, key: &str| {
        let map = value.as_map().unwrap();
        map.iter()
            .find(|(k, _)| k.as_text() == Some(key))
            .unwrap()
            .1
            .clone()
    };
    // A cluster of one, its own Leader, sent the append a Leader of a later release sends: in
    // that Leader's term, the vote its `raft-log` holds, its next entry a change this release
    // does not know.
    let [mut a] = start([CLUSTER_KEY]);
    let bytes = std::fs::read(a.dir.as_ref().unwrap().path().join("raft-log")).unwrap();
    let log: Cbor = ciborium::from_reader(&bytes[4..]).unwrap();
    let (_, last) = member(&log, "entries")
        .as_map()
        .unwrap()
        .last()
        .unwrap()
        .clone();
    let last = member(&last, "log_id");
    let index = u64::try_from(member(&last, "index").as_integer().unwrap()).unwrap() + 1;
    let later = Cbor::Map(vec![("ALaterChange".into(), Cbor::Null)]);
    let entry = Cbor::Map(vec![
        (
            "log_id".into(),
            Cbor::Map(vec![
                ("leader_id".into(), member(&last, "leader_id")),
                ("index".into(), index.into()),
            ]),
        ),
        ("payload".into(), Cbor::Map(vec![("Normal".into(), later)])),
    ]);
    let append = Cbor::Map(vec![
        ("vote".into(), member(&log, "vote")),
        ("prev_log_id".into(), last),
        ("leader_commit".into(), Cbor::Null),
        ("entries".into(), Cbor::Array(vec![entry])),
    ]);
    let id: uuid::Uuid = a.nodes()["nodes"][0]["id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let to = Cbor::serialized(&id.as_u128()).unwrap();
    let message = Cbor::Map(vec![("Append".into(), Cbor::Array(vec![to, append]))]);
    let mut request = Vec::new();
    ciborium::into_writer(&message, &mut request).unwrap();
    let transport = Http2::new(CLUSTER_KEY).unwrap().transport("");
    let answer = runtime().block_on(transport.call(&a.cluster, request));
    let answer: Result<(), String> = ciborium::from_reader(answer.unwrap().as_slice()).unwrap();
    assert!(answer.is_err());
    // It stops and exits non-zero, its error naming the entry and what to do.
    let start = Instant::now();
    let status = loop {
        if let Some(status) = a.child.try_wait().unwrap() {
            break status;
        }
        assert!(start.elapsed() < WAIT, "it does not exit");
        std::thread::sleep(Duration::from_millis(10));
    };
    assert!(!status.success(), "{status}");
    let stopped = loop {
        if let [stopped] = &a.logged("the Server stopped")[..] {
            break stopped.clone();
        }
        assert!(start.elapsed() < WAIT, "it does not say why");
        std::thread::sleep(Duration::from_millis(10));
    };
    let release = env!("CARGO_PKG_VERSION");
    let error = format!(
        "following the catalog: raft-log entry {index} was written by a release later than \
         {release}, which cannot read it: start this Node on that release again (going back is \
         restoring the data directory copied before the upgrade)"
    );
    assert_eq!(stopped["error"], error);
}

#[test]
fn a_server_serves_no_file_it_did_not_offer() {
    let [a] = start([CLUSTER_KEY]);
    let (rt, fs): (_, Arc<dyn Fs>) = (runtime(), Arc::new(RealFs));
    let transport = Http2::new(CLUSTER_KEY).unwrap().transport("");
    let config = a.dir.as_ref().unwrap().path().join("config.yaml");
    let dir = tempfile::tempdir().unwrap();
    let to = dir.path().join("f");
    // Answered by its file service, which refuses them all: not by its Raft group.
    for name in ["codebook", "../config.yaml", config.to_str().unwrap()] {
        let copied = rt.block_on(fetch(
            &fs,
            &*transport,
            &a.cluster,
            name,
            (&[0; 32], 0),
            &to,
        ));
        let offered = matches!(&copied, Err(CopyError::Refused(e)) if e.contains("is offered"));
        assert!(offered, "{name}: {copied:?}");
    }
    assert!(std::fs::read_dir(dir.path()).unwrap().next().is_none());
    a.stop();
}

/// Where [`offering_process`] finds the file it offers.
const OFFERED: &str = "THOTH_TEST_OFFERED_FILE";

/// Not a test of its own: the process another test starts, a cluster listener holding
/// [`CLUSTER_KEY`] that offers the file at `$THOTH_TEST_OFFERED_FILE` as `offered` and serves
/// nothing else, until killed. It prints its address.
#[test]
#[ignore = "the copy of 300 MiB runs it as a process of its own"]
fn offering_process() {
    let Some(path) = std::env::var_os(OFFERED) else {
        return;
    };
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let network = Http2::new(CLUSTER_KEY).unwrap();
        let offers = Arc::new(Offers::default());
        offers.offer("offered", Path::new(&path));
        let nothing_else: Handler = Arc::new(|_| Box::pin(async { Vec::new() }));
        let files = file_copy::handler(Arc::new(RealFs), offers, nothing_else);
        network.serve("", files);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        println!("offering at {}", listener.local_addr().unwrap());
        axum::serve(listener, network.router()).await.unwrap();
    });
}

/// A process killed when dropped.
struct Killed(Child);

impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn hash_of(path: &Path) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher
        .update_reader(std::fs::File::open(path).unwrap())
        .unwrap();
    *hasher.finalize().as_bytes()
}

#[test]
fn a_file_of_300_mib_is_copied_from_another_process_over_its_cluster_listener() {
    const LEN: u64 = 300 << 20;
    let dir = tempfile::tempdir().unwrap();
    let (offered, copied) = (dir.path().join("offered"), dir.path().join("copied"));
    // Sparse, so made at once, each MiB starting with its offset: a chunk out of place, or
    // lost, changes the hash.
    let file = std::fs::File::create(&offered).unwrap();
    file.set_len(LEN).unwrap();
    for at in (0..LEN).step_by(1 << 20) {
        file.write_all_at(&at.to_le_bytes(), at).unwrap();
    }
    let hash = hash_of(&offered);
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["offering_process", "--exact", "--ignored", "--nocapture"])
        .env(OFFERED, &offered)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let _offering = Killed(child);
    let address = (lines.by_ref().map_while(Result::ok))
        .find_map(|l| l.strip_prefix("offering at ").map(str::to_owned))
        .expect("the offering process prints its address");
    let (rt, fs): (_, Arc<dyn Fs>) = (runtime(), Arc::new(RealFs));
    let transport = Http2::new(CLUSTER_KEY).unwrap().transport("");
    let start = Instant::now();
    let copy = fetch(&fs, &*transport, &address, "offered", (&hash, LEN), &copied);
    let copy = rt.block_on(async { tokio::time::timeout(WAIT, copy).await });
    copy.expect("copied within the wait").unwrap();
    eprintln!("{LEN} bytes copied in {:?}", start.elapsed());
    assert_eq!(hash_of(&copied), hash);
    // Nothing else: neither a name it did not offer nor its file's path.
    for name in ["other", offered.to_str().unwrap()] {
        let to = dir.path().join("refused");
        let copied = rt.block_on(fetch(&fs, &*transport, &address, name, (&hash, LEN), &to));
        let refused = matches!(copied, Err(CopyError::Refused(_)));
        assert!(refused, "{name}: {copied:?}");
    }
}

#[test]
fn a_joined_server_restarted_on_another_port_is_listed_at_its_new_address_and_serves() {
    let [a, b] = start([CLUSTER_KEY, CLUSTER_KEY]);
    let join = json!({ "address": a.cluster }).to_string();
    let (status, joined) = b.call("POST", "/cluster/join", Some(MANAGEMENT_KEY), &join);
    assert_eq!(status, 200, "{joined}");
    let version = same_listing(&[&a, &b])["version"].as_u64().unwrap();
    let id_at = |listing: &Value, cluster: &str| {
        let nodes = listing["nodes"].as_array().unwrap();
        nodes
            .iter()
            .find(|n| n["cluster"] == cluster)
            .map(|n| n["id"].clone())
    };
    let (before, id) = (b.cluster.clone(), id_at(&joined, &b.cluster).unwrap());
    // B, which does not lead, binds port 0 again: almost surely another port.
    let b = ready(spawn(b.stop(), CLUSTER_KEY));
    let listing = same_listing(&[&a, &b]);
    assert_eq!(id_at(&listing, &b.cluster), Some(id), "{listing}");
    // Its start had the Leader record it there, a Catalog change.
    let changed = u64::from(b.cluster != before);
    assert_eq!(listing["version"], version + changed, "{listing}");
    // It serves: a create on B goes to A, and returns once B applied it, A reaching B.
    created(&b.api, &json!({ "name": "notes" }).to_string());
    a.stop();
    b.stop();
}

/// The documents [`a_shard_moves_between_two_servers_under_writes_and_searches_and_loses_no_acknowledged_write`]
/// fills its Shard with, 5,000 unless set. Set, the test measures the Move at that scale, and its
/// Servers have the machine to themselves: run it in a release build.
const MOVE_DOCS: &str = "THOTH_MOVE_DOCS";
/// The documents of each of its clients' writes during the Move, 10 unless set: raised, the
/// writes may outrun the destination's catch-up.
const MOVE_BATCH: &str = "THOTH_MOVE_BATCH";
/// Every Server's `server.move_bytes_per_second`, as the configuration writes it (`0`, `32Mi`),
/// its default unless set.
const MOVE_PACE: &str = "THOTH_MOVE_BYTES_PER_SECOND";

fn at_scale() -> bool {
    std::env::var_os(MOVE_DOCS).is_some()
}

fn from_env(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |v| v.parse().expect(name))
}

const DOCUMENTS: &str = "/v1/tenants/default/collections/notes/documents";
const SEARCH: &str = "/v1/tenants/default/collections/notes/search";

/// `words` words drawn from 50,000 by `seed`: 150 make about 1,000 bytes.
fn text(seed: u64, words: usize) -> String {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut word = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        format!("w{}", x % 50_000)
    };
    (0..words).map(|_| word()).collect::<Vec<_>>().join(" ")
}

/// A batch of the documents `pks`, each with the text its Primary key draws, so that a check
/// makes it again rather than keep it.
fn batch(pks: impl Iterator<Item = String>) -> Value {
    let doc = |pk: String| {
        let fnv = |h: u64, b: u8| (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3);
        let seed = pk.bytes().fold(0xcbf2_9ce4_8422_2325, fnv);
        json!({ "pk": pk, "fields": { "body": text(seed, 150) } })
    };
    json!({ "documents": pks.map(doc).collect::<Vec<_>>() })
}

/// The batch a [`writer`] sends under `op_id`: `docs` documents, `{op_id}-{j}`.
fn batch_of(op_id: &str, docs: u64) -> Value {
    batch((0..docs).map(|j| format!("{op_id}-{j}")))
}

/// Sends the batch `body` through the API at `api` under `op_id` until it is acknowledged, again
/// 20 ms after each 429, 503 or 504, as a client does: its answer, and the statuses it was
/// refused. `None` once `running` is cleared, its outcome unknown.
fn written(api: &str, op_id: &str, body: &str, running: &AtomicBool) -> Option<(Value, Vec<u16>)> {
    let mut refused = Vec::new();
    loop {
        let key = (Some(MANAGEMENT_KEY), Some(op_id));
        let (status, answer) = http_as(api, ("POST", DOCUMENTS), key, body);
        if status == 200 {
            return Some((answer, refused));
        }
        assert!(matches!(status, 429 | 503 | 504), "{status}: {answer}");
        refused.push(status);
        if !running.load(Ordering::SeqCst) {
            return None;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Fills the Collection `notes` through the API at `api` with `docs` documents, `fill-{i}`, in
/// batches of 1,000 from 4 clients at once: the highest Seq a batch was acknowledged at.
fn fill(api: &str, docs: u64) -> u64 {
    const BATCH: u64 = 1_000;
    let (next, last, running) = (AtomicU64::new(0), AtomicU64::new(0), AtomicBool::new(true));
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| loop {
                let from = next.fetch_add(BATCH, Ordering::SeqCst);
                if from >= docs {
                    return;
                }
                let body = batch((from..docs.min(from + BATCH)).map(|i| format!("fill-{i}")));
                let body = body.to_string();
                let (answer, _) = written(api, &format!("fill-{from}"), &body, &running).unwrap();
                let seq = answer["shards"][0]["last_seq"].as_u64().unwrap();
                last.fetch_max(seq, Ordering::SeqCst);
            });
        }
    });
    last.into_inner()
}

/// A batch a [`writer`] had acknowledged: its Op id and answer, when it was first sent and when
/// acknowledged, and the statuses it was refused meanwhile.
struct Acked {
    op_id: String,
    answer: Value,
    sent: Instant,
    acked: Instant,
    refused: Vec<u16>,
}

/// A client writing batches of `docs` new documents through the API at `api` until `running` is
/// cleared, one after the other, each under an Op id of its own and sent again with it after a
/// refusal ([`written`]): the batches acknowledged.
fn writer(
    api: String,
    (name, docs): (&str, u64),
    running: Arc<AtomicBool>,
) -> JoinHandle<Vec<Acked>> {
    let name = name.to_owned();
    std::thread::spawn(move || {
        let mut acked = Vec::new();
        for i in 0.. {
            let op_id = format!("{name}-{i}");
            let body = batch_of(&op_id, docs).to_string();
            let sent = Instant::now();
            let Some((answer, refused)) = written(&api, &op_id, &body, &running) else {
                break;
            };
            let at = Instant::now();
            acked.push(Acked {
                op_id,
                answer,
                sent,
                acked: at,
                refused,
            });
            if !running.load(Ordering::SeqCst) {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        acked
    })
}

/// A client searching the Collection `notes` through the API at `api` until `running` is
/// cleared, one search after the other: when each started, how long it took, and its status.
fn searcher(api: String, running: Arc<AtomicBool>) -> JoinHandle<Vec<(Instant, Duration, u16)>> {
    std::thread::spawn(move || {
        let mut searched = Vec::new();
        for i in 0.. {
            if !running.load(Ordering::SeqCst) {
                break;
            }
            let text = json!({ "query": text(i, 2), "fields": [{ "field": "body" }] });
            let query = json!({ "text": text, "top_k": 10 }).to_string();
            let at = Instant::now();
            let (status, _) = http(&api, "POST", SEARCH, Some(MANAGEMENT_KEY), &query);
            searched.push((at, at.elapsed(), status));
        }
        searched
    })
}

/// The user and system CPU seconds process `pid` has used: from `/proc` on Linux, in its 10 ms
/// ticks; from `ps` elsewhere, best effort, its system time the total less the user's. `None` if
/// neither answers.
fn cpu_seconds(pid: u32) -> Option<(f64, f64)> {
    if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        // `utime` and `stime` are fields 14 and 15, the 12th and 13th past the command's `)`.
        let fields: Vec<&str> = stat.rsplit_once(')')?.1.split_whitespace().collect();
        let ticks = |i: usize| Some(fields.get(i)?.parse::<f64>().ok()? / 100.0);
        return Some((ticks(11)?, ticks(12)?));
    }
    let out = Command::new("ps")
        .args(["-o", "utime=,time=", "-p", &pid.to_string()])
        .output()
        .ok()?;
    // `[hh:]mm:ss.cc`.
    let seconds = |t: &str| {
        (t.split(':')).try_fold(0.0, |s, part| Some(s * 60.0 + part.parse::<f64>().ok()?))
    };
    let out = String::from_utf8(out.stdout).ok()?;
    let mut times = out.split_whitespace().map(seconds);
    let (user, total) = (times.next()??, times.next()??);
    Some((user, (total - user).max(0.0)))
}

/// When each sample was taken, and each process's user and system CPU seconds then.
type CpuSamples = Vec<(Instant, Vec<(f64, f64)>)>;

/// A thread sampling the CPU seconds of each of `pids` every 100 ms until `running` is cleared.
fn cpu_sampler(pids: Vec<u32>, running: Arc<AtomicBool>) -> JoinHandle<CpuSamples> {
    std::thread::spawn(move || {
        let mut samples = Vec::new();
        while running.load(Ordering::SeqCst) {
            let at = Instant::now();
            if let Some(cpu) = pids.iter().map(|p| cpu_seconds(*p)).collect() {
                samples.push((at, cpu));
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        samples
    })
}

/// The CPU seconds, user and system, each process of `samples` used from `from` to `to`, each
/// read at the last sample before it, or the first or the last sample for `None`; and the
/// seconds between those samples.
fn cpu_between(
    samples: &CpuSamples,
    from: Option<Instant>,
    to: Option<Instant>,
) -> (f64, Vec<(f64, f64)>) {
    let at = |t: Option<Instant>, or| {
        let before = t.and_then(|t| samples.iter().rev().find(|s| s.0 <= t));
        before.unwrap_or(or)
    };
    let from = at(from, samples.first().unwrap());
    let to = at(to, samples.last().unwrap());
    let used = (from.1.iter().zip(&to.1)).map(|(f, t)| (t.0 - f.0, t.1 - f.1));
    ((to.0 - from.0).as_secs_f64(), used.collect())
}

/// The `p` quantile of `durations`, in ms; 0 of none.
fn quantile(durations: &mut [Duration], p: f64) -> f64 {
    durations.sort();
    let at = ((durations.len() as f64 * p).ceil() as usize).saturating_sub(1);
    durations.get(at).map_or(0.0, |d| d.as_secs_f64() * 1e3)
}

/// Checks that the API at `api` answers the document `doc` as it was written.
fn got(api: &str, doc: &Value) {
    let path = format!("{DOCUMENTS}/{}", doc["pk"].as_str().unwrap());
    let (status, got) = http(api, "GET", &path, Some(MANAGEMENT_KEY), "");
    assert_eq!((status, &got["fields"]), (200, &doc["fields"]), "{path}");
}

/// A Move between two Server processes (clustering design section 8), an operator spreading a
/// Shard onto a Node that joins (section 13.2), under a client writing through each and another
/// searching through the source all along. The destination holds every write acknowledged, and
/// answers each sent again as at first. Printed: the Move's steps as the source lists them and
/// as the destination logs them, the time a write waited from its first send to its
/// acknowledgement, and the source's searches before the Move and during each step, and each
/// Server's CPU then, the source's per part of the catch-up too, and where the destination's
/// catch-up spent its time, a part's on average.
#[test]
fn a_shard_moves_between_two_servers_under_writes_and_searches_and_loses_no_acknowledged_write() {
    let (docs, per_write) = (from_env(MOVE_DOCS, 5_000), from_env(MOVE_BATCH, 10));
    // A Move's steps take time in proportion to the Shard.
    let patience = WAIT * (1 + u32::try_from(docs / 100_000).unwrap());
    let [a, b] = start([CLUSTER_KEY, CLUSTER_KEY]);
    // A, alone, holds the Collection's one Shard, filled.
    let notes = json!({ "name": "notes", "shards": 1, "fields": { "body": { "text": {} } } });
    created(&a.api, &notes.to_string());
    let filling = Instant::now();
    let last = fill(&a.api, docs);
    eprintln!(
        "{docs} documents filled in {:.1} s",
        filling.elapsed().as_secs_f64()
    );
    // B joins, holding nothing.
    let join = json!({ "address": a.cluster }).to_string();
    let (status, joined) = b.call("POST", "/cluster/join", Some(MANAGEMENT_KEY), &join);
    assert_eq!(status, 200, "{joined}");
    let nodes = same_listing(&[&a, &b])["nodes"].clone();
    let idb = (nodes.as_array().unwrap().iter())
        .find(|n| n["cluster"] == b.cluster)
        .map(|n| n["id"].clone())
        .unwrap();
    // The source has indexed what it holds, so that its searches before the Move are its usual.
    let query = json!({ "text": { "query": "w1", "fields": [{ "field": "body" }] }, "top_k": 1 })
        .to_string();
    loop {
        let (_, answer) = http(&a.api, "POST", SEARCH, Some(MANAGEMENT_KEY), &query);
        if answer["freshness"][0]["indexed_seq"].as_u64() >= Some(last - 1) {
            break;
        }
        let indexing = filling.elapsed() < patience;
        assert!(indexing, "the source does not index Seq {last}: {answer}");
        std::thread::sleep(Duration::from_millis(100));
    }

    let running = Arc::new(AtomicBool::new(true));
    let writers = [(&a, "via-a"), (&b, "via-b")]
        .map(|(n, name)| writer(n.api.clone(), (name, per_write), Arc::clone(&running)));
    let searches = searcher(a.api.clone(), Arc::clone(&running));
    let cpu = cpu_sampler(vec![a.child.id(), b.child.id()], Arc::clone(&running));
    std::thread::sleep(Duration::from_secs(if at_scale() { 30 } else { 1 }));
    // The Move, started through B, which passes it to A, the Leader.
    let (_, placement) = a.call("GET", "/cluster/placement", None, "");
    let c = &placement["collections"][0];
    let shard = (&c["id"], &c["shards"][0]["shard_id"]);
    let start = json!({ "collection": shard.0, "shard": shard.1, "destination": idb }).to_string();
    let moved = Instant::now();
    loop {
        let (status, answer) = b.call("POST", "/cluster/moves", Some(MANAGEMENT_KEY), &start);
        if status == 200 {
            break;
        }
        assert!(
            status == 503 && moved.elapsed() < patience,
            "{status}: {answer}"
        );
    }
    // The Move's step as `node` lists it; `retired` once B alone holds the Shard.
    let step = |node: &Server| {
        let (_, placement) = node.call("GET", "/cluster/placement", None, "");
        let s = &placement["collections"][0]["shards"][0];
        match s["moving"]["step"].as_str() {
            Some(step) => step.to_owned(),
            None if s["placement"] == json!([idb]) => "retired".to_owned(),
            None => "none".to_owned(),
        }
    };
    let mut seen = BTreeMap::new();
    while !(seen.contains_key("retired") && step(&b) == "retired") {
        seen.entry(step(&a)).or_insert_with(Instant::now);
        assert!(
            moved.elapsed() < patience,
            "the Move does not end: {seen:?}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(500));
    running.store(false, Ordering::SeqCst);
    let written: Vec<Acked> = writers
        .into_iter()
        .flat_map(|w| w.join().unwrap())
        .collect();
    let mut searched = searches.join().unwrap();
    let cpu = cpu.join().unwrap();

    // What the source lists, then what the destination logs: its copy, its catch-up, its
    // hand-over.
    let at = |step: &str| seen.get(step).copied();
    let retired = at("retired").unwrap();
    let handed = at("handed_over").unwrap_or(retired);
    let caught = at("catch_up").unwrap_or(handed);
    let ms = |to: Instant| to.saturating_duration_since(moved).as_millis();
    eprintln!(
        "the Move as the source lists it: catch_up by {} ms, handed_over by {} ms, retired by {} ms",
        ms(caught),
        ms(handed),
        ms(retired)
    );
    let copy = &b.logged("a Move's copy of a Shard is made here")[0];
    eprintln!("bootstrap, on the destination: {copy}");
    let mut parts = 0;
    for part in b.logged("a Move's destination caught up on its source's log") {
        let rate = part["bytes"].as_f64().unwrap() / part["seconds"].as_f64().unwrap();
        eprintln!("catch-up: {part}, {:.1} MB/s", rate / 1e6);
        // Where the destination's appends spent their time, a part's on average.
        let n = part["parts"].as_f64().unwrap();
        let per_part: Vec<_> = "asked decode checks queued write sync room ops pk commit waited"
            .split(' ')
            .map(|f| format!("{f} {:.1}", part[format!("{f}_ms")].as_f64().unwrap() / n))
            .collect();
        eprintln!("catch-up per part, ms: {}", per_part.join(", "));
        parts += part["parts"].as_u64().unwrap();
    }
    let hand_over = &b.logged("a Move handed its Shard over to this Node")[0];
    eprintln!("hand-over, on the destination: {hand_over}");
    // The time each write waited, sent before the Move ended and acknowledged after it began.
    let during: Vec<&Acked> = (written.iter())
        .filter(|w| w.sent < retired && w.acked > moved)
        .collect();
    let mut waits: Vec<Duration> = during.iter().map(|w| w.acked - w.sent).collect();
    let longest = during.iter().max_by_key(|w| w.acked - w.sent).unwrap();
    let mut refused = BTreeMap::<u16, usize>::new();
    for status in written.iter().flat_map(|w| &w.refused) {
        *refused.entry(*status).or_default() += 1;
    }
    eprintln!(
        "writes of {per_write} documents during the Move: {}, waited p50 {:.0} ms, p99 {:.0} ms, max {:.0} ms (sent at {} ms); refused, by status: {refused:?}",
        waits.len(),
        quantile(&mut waits, 0.5),
        quantile(&mut waits, 0.99),
        quantile(&mut waits, 1.0),
        ms(longest.sent)
    );
    // The bootstrap's export, which reads every file of the Shard unpaced, apart from its copy:
    // the copy's last attempt took its parts' seconds before the catch-up.
    let copying: f64 = (["keyspaces_s", "files_s", "log_s"].iter())
        .map(|part| copy[part].as_f64().unwrap())
        .sum();
    let exported = caught - Duration::from_secs_f64(copying).min(caught - moved);
    let steps = [
        ("before the Move", None, Some(moved)),
        ("bootstrap", Some(moved), Some(caught)),
        ("bootstrap's export", Some(moved), Some(exported)),
        ("bootstrap's copy", Some(exported), Some(caught)),
        ("catch_up", Some(caught), Some(handed)),
        ("after the hand-over", Some(handed), None),
    ];
    // The source's CPU seconds a second before the Move.
    let mut usual = 0.0;
    for (step, from, to) in steps {
        let mut took: Vec<Duration> = (searched.iter())
            .filter(|s| from.is_none_or(|f| s.0 >= f) && to.is_none_or(|t| s.0 < t))
            .map(|s| s.1)
            .collect();
        eprintln!(
            "searches through the source, {step}: {}, p50 {:.1} ms, p99 {:.1} ms",
            took.len(),
            quantile(&mut took, 0.5),
            quantile(&mut took, 0.99)
        );
        if cpu.is_empty() {
            continue;
        }
        let (seconds, used) = cpu_between(&cpu, from, to);
        let (source, destination) = (used[0], used[1]);
        let busy = source.0 + source.1;
        if from.is_none() {
            usual = busy / seconds;
        }
        // Its searches and the clients' writes keep the source busy all along: what the parts
        // cost it is what it used above its rate before the Move.
        let per_part = match step == "catch_up" && parts > 0 {
            true => format!(
                ", the source's per part {:.1} ms, {:.1} ms above its rate before the Move, of {parts} parts",
                busy * 1e3 / parts as f64,
                (busy - usual * seconds) * 1e3 / parts as f64
            ),
            false => String::new(),
        };
        eprintln!(
            "CPU, {step}, {seconds:.1} s: source user {:.2} s system {:.2} s, destination user {:.2} s system {:.2} s{per_part}",
            source.0,
            source.1,
            destination.0,
            destination.1
        );
    }

    // Searches answered throughout, and writes were acknowledged while the Shard moved.
    searched.retain(|s| s.2 != 200);
    assert!(searched.is_empty(), "{searched:?}");
    assert!(
        during.iter().any(|w| w.acked < handed),
        "no write while the Shard moved"
    );
    // B holds every write acknowledged, before, during and after the Move, and answers each sent
    // again with its Op id as at first; and the documents filled, a hundred of them.
    for w in &written {
        let key = (Some(MANAGEMENT_KEY), Some(w.op_id.as_str()));
        let body = batch_of(&w.op_id, per_write);
        let again = http_as(&b.api, ("POST", DOCUMENTS), key, &body.to_string());
        assert_eq!(again, (200, w.answer.clone()), "{}", w.op_id);
        let docs = body["documents"].as_array().unwrap();
        got(&b.api, &docs[0]);
        got(&b.api, docs.last().unwrap());
    }
    let every = usize::try_from(docs / 100).unwrap().max(1);
    for i in (0..docs).step_by(every) {
        got(
            &b.api,
            &batch(std::iter::once(format!("fill-{i}")))["documents"][0],
        );
    }
    a.stop();
    b.stop();
}

/// A Codebook of four lists, trained once the Shards hold 48 vectors, from Packs sealed within
/// a moment.
const CODED: &str = "  log:
    seal_age: 100ms
    maintenance_interval: 50ms
  vector:
    ivf_list_count: 4
    max_ivf_lists: 4
    nprobe: 4
    max_nprobe: 4
    training_sample_vectors: 48
";

/// thoth-ng-yyyx.67: a Node copied the Codebook from the Node training it, a follower it had
/// not called yet, opening the connection it keeps to it from its Codebook thread; every search
/// through it then waited on that connection, and was answered 504 at the request deadline.
#[test]
fn a_search_through_a_node_that_copied_the_codebook_from_another_follower_is_answered() {
    // Started in turn, so that their ids, which begin with the time, order them: the first
    // holds the lowest Shard, so trains the Collection's Codebooks; the last leads.
    let tuned = || spawn_tuned(tempfile::tempdir().unwrap(), CLUSTER_KEY, CODED);
    let [trainer, copier, leader] = [(); 3].map(|()| ready(tuned()));
    let join = json!({ "address": leader.cluster }).to_string();
    for node in [&trainer, &copier] {
        let (status, joined) = node.call("POST", "/cluster/join", Some(MANAGEMENT_KEY), &join);
        assert_eq!(status, 200, "{joined}");
    }
    let listing = same_listing(&[&trainer, &copier, &leader]);
    let vector = json!({ "vector": { "dims": 4, "metric": "l2" } });
    let notes = json!({ "name": "notes", "shards": 3, "fields": { "embedding": vector } });
    created(&leader.api, &notes.to_string());
    let (_, placement) = leader.call("GET", "/cluster/placement", None, "");
    let shards = placement["collections"][0]["shards"].as_array().unwrap();
    let lowest = shards
        .iter()
        .min_by_key(|s| s["shard_id"].as_u64())
        .unwrap();
    let nodes = listing["nodes"].as_array().unwrap();
    let trains = nodes
        .iter()
        .find(|n| n["cluster"] == trainer.cluster)
        .unwrap();
    assert_eq!(lowest["primary_replica"], trains["id"], "{placement}");
    let documents: Vec<Value> = (0..96)
        .map(|i| json!({ "pk": format!("doc-{i}"), "vectors": { "embedding": [i % 7, i % 5, i % 3, i] } }))
        .collect();
    let notes = "/v1/tenants/default/collections/notes";
    let batch = json!({ "documents": documents }).to_string();
    let put = format!("{notes}/documents");
    let (status, answer) = http(&leader.api, "POST", &put, Some(MANAGEMENT_KEY), &batch);
    assert_eq!(status, 200, "{answer}");
    // The copier's first call to the trainer copies the Codebook it trained.
    let start = Instant::now();
    while !(copier.log.lock().unwrap().iter())
        .any(|l| l.contains("installed the Codebook version the Catalog names"))
    {
        assert!(start.elapsed() < WAIT, "the copier installs no Codebook");
        std::thread::sleep(Duration::from_millis(10));
    }
    // Its search calls the trainer, over the connection that copy opened.
    let search = json!({ "vector": { "field": "embedding", "values": [1, 2, 3, 4] }, "top_k": 10 });
    let (path, search) = (format!("{notes}/search"), search.to_string());
    let (status, found) = http(&copier.api, "POST", &path, Some(MANAGEMENT_KEY), &search);
    assert_eq!(status, 200, "{found}");
    for server in [trainer, copier, leader] {
        server.stop();
    }
}
