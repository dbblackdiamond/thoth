//! Logs are JSON lines, and a line logged while a request is served carries the request's id.
//! Alone in its file: it installs the process's log subscriber.
mod common;
use common::*;
use serde_json::Value;
use std::sync::{Arc, Mutex};
use thoth_server::coordinator::Coordinator;
use thoth_server::http;
use tracing_subscriber::util::SubscriberInitExt;

#[derive(Clone, Default)]
struct Lines(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Lines {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn every_line_of_a_request_is_json_and_carries_its_request_id() {
    let lines = Lines::default();
    let writer = lines.clone();
    let filter = thoth_server::log_filter(None).unwrap();
    thoth_server::json_logs(move || writer.clone(), filter).init();
    let dir = tempfile::tempdir().unwrap();
    let coordinator = Arc::new(Coordinator::open(unsynced_fs(), &config(dir.path())).unwrap());
    let router = http::router(coordinator);
    let path = "/v1/tenants/default/collections";
    runtime().block_on(async {
        call(&router, "POST", path, r#"{"name":"notes"}"#).await;
        call(&router, "GET", path, "").await;
    });
    let logged = String::from_utf8(lines.0.lock().unwrap().clone()).unwrap();
    let lines: Vec<Value> = (logged.lines())
        .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("not JSON: {l}: {e}")))
        .collect();
    let of = |message: &str| -> Vec<&str> {
        (lines.iter())
            .filter(|l| l["fields"]["message"] == message)
            .map(|l| l["span"]["request_id"].as_str().expect("a request id"))
            .collect()
    };
    // The line logged while the Shard was opened on a blocking thread carries the id too.
    let (created, served) = (of("Collection created"), of("request served"));
    assert_eq!((created.len(), served.len()), (1, 2), "{logged}");
    assert_eq!(created[0], served[0]);
    assert_ne!(served[0], served[1], "one id per request");
}
