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
