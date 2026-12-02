//! Several Server processes on one machine, through the real transport (clustering design
//! section 14): each is the `thoth-server` binary over a data directory of its own, its three
//! listeners on loopback ports the system picks, read back from its log. Each is stopped with
//! SIGTERM, and killed when a test fails first. The processes of a test start together. A file
//! is copied from a process that is this test binary serving only a cluster listener
//! ([`offering_process`]): no Server offers a file of its own yet.
mod common;

use common::{runtime, MANAGEMENT_KEY};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::fs::{Fs, RealFs};
use thoth_server::catalog::NodeAddr;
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
    let d = dir.path().display();
    for (name, key) in [
        ("management.keys", MANAGEMENT_KEY),
        ("document.keys", ""),
        ("cluster.key", cluster_key),
    ] {
        std::fs::write(dir.path().join(name), key).unwrap();
    }
    // Few cores: the processes of a test share the machine.
    let config = format!(
        "engine:
  cpu:
    cores: 2
server:
  data_dir: {d}
  api_bind: 127.0.0.1:0
  admin_bind: 127.0.0.1:0
  cluster_bind: 127.0.0.1:0
  management_key_file: {d}/management.keys
  document_key_file: {d}/document.keys
  cluster_key_file: {d}/cluster.key
  request_deadline: 5s
"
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
    let mut stream = TcpStream::connect(address).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    let key = key.map_or(String::new(), |k| format!("authorization: Bearer {k}\r\n"));
    let length = body.len();
    write!(stream, "{method} {path} HTTP/1.1\r\nhost: {address}\r\n{key}content-type: application/json\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}").unwrap();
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

#[test]
fn a_call_without_the_cluster_key_is_refused_and_one_with_an_unknown_field_is_answered() {
    let [a, other] = start([CLUSTER_KEY, "another-cluster-key"]);
    // A Join from a later release, with a field this one does not know.
    let join = Join {
        id: 1,
        addr: NodeAddr {
            api: None,
            cluster: Some("127.0.0.1:1".into()),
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
    let (before, version) = (a.cluster.clone(), a.nodes()["version"].as_u64().unwrap());
    // Its cluster listener binds port 0 again: almost surely another port.
    let a = ready(spawn(a.stop(), CLUSTER_KEY));
    let listing = a.nodes();
    assert_eq!(listing["nodes"][0]["cluster"], a.cluster, "{listing}");
    // A cluster of one records its new address, a Catalog change.
    let changed = u64::from(a.cluster != before);
    assert_eq!(listing["version"], version + changed, "{listing}");
    a.stop();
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
