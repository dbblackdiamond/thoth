//! A Shard's Replication group (replication design, section 11): the Replicas of one Shard
//! agreeing on its history through openraft ([`group`]). Each Replica keeps a Replication WAL
//! ([`wal`]), which one [`Syncer`] syncs for every Replication group of the process, and every
//! Raft group of a process, the Catalog's included, runs on one seeded [`Runtime`].
pub mod freshness;
pub mod group;
pub mod runtime;
pub mod snapshot;
mod syncer;
pub mod wal;

pub use runtime::Runtime;
pub use syncer::Syncer;
pub use wal::{LogStore, SEGMENT_BYTES};

/// Why a Replica's open refused what its own files hold, not its disk failing: its Replication
/// WAL or its selection record damaged, or no one Applied position its Shard and its Replication
/// WAL agree on (RS4). Its state is lost on its Node, which rebuilds it ([`state_lost`]).
#[derive(Debug)]
struct StateLost(String);

impl std::fmt::Display for StateLost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for StateLost {}

/// The error of a Replica whose state is lost, for `why` ([`StateLost`]).
fn lost(why: String) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, StateLost(why))
}

/// Whether a Replica's open, its Replication WAL's included, failed for `e` as its state is lost
/// on its Node ([`StateLost`]), not as its disk failed.
pub fn state_lost(e: &std::io::Error) -> bool {
    e.get_ref().is_some_and(|e| e.is::<StateLost>())
}

/// Fixture `rel` of release 0.0.4, among thoth-server's of that release (`compat.rs` there),
/// which must hold `expected`'s bytes: written from them first when `THOTH_WRITE_FIXTURES=0.0.4`,
/// until 0.0.4 ships. Its path.
#[cfg(test)]
fn golden_0_0_4(rel: &str, expected: &[u8]) -> std::path::PathBuf {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../thoth-server/tests/fixtures/v0.0.4")
        .join(rel);
    if std::env::var_os("THOTH_WRITE_FIXTURES").is_some_and(|v| v == "0.0.4") {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, expected).unwrap();
    }
    let bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    assert!(bytes == expected, "{rel}: not written the same");
    path
}
