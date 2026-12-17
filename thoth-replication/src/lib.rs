//! A Shard's Replication group (replication design, section 11): the Replicas of one Shard
//! agreeing on its history through openraft. Its first piece is each Replica's Replication WAL
//! ([`wal`]), which one [`Syncer`] syncs for every Replication group of the process.
mod syncer;
pub mod wal;

pub use syncer::Syncer;
pub use wal::{LogStore, SEGMENT_BYTES};
