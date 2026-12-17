//! openraft's own storage suite, against the Replication WAL.
mod common;

use common::{run, Machine, MemFs, Types};
use openraft::testing::log::{StoreBuilder, Suite};
use openraft::StorageError;
use std::path::Path;
use thoth_replication::{LogStore, Syncer, SEGMENT_BYTES};

/// A Replication WAL on a filesystem of its own, and a state machine, all in memory.
struct Stores {
    syncer: Syncer,
    segment_bytes: u64,
}

impl StoreBuilder<Types, LogStore<Types>, Machine> for Stores {
    async fn build(&self) -> Result<((), LogStore<Types>, Machine), StorageError<Types>> {
        let (fs, dir) = (MemFs::new(), Path::new("/group"));
        let store = LogStore::open(fs, dir, &self.syncer, self.segment_bytes).unwrap();
        Ok(((), store, Machine::default()))
    }
}

#[test]
fn the_replication_wal_passes_openraft_s_storage_suite() {
    let stores = Stores {
        syncer: Syncer::new(1).unwrap(),
        segment_bytes: SEGMENT_BYTES,
    };
    run(Suite::test_all(stores)).unwrap();
}

/// Segments of a record or two: every append seals one, and a purge removes files.
#[test]
fn the_replication_wal_passes_openraft_s_storage_suite_with_tiny_segments() {
    let stores = Stores {
        syncer: Syncer::new(1).unwrap(),
        segment_bytes: 64,
    };
    run(Suite::test_all(stores)).unwrap();
}
