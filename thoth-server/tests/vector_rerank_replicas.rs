//! `vector_rerank.rs` again, against Collections of two Replicas of each Shard over two Nodes of one
//! cluster in this process, searched through the first once every Replica is in sync: it reads
//! its own, a Secondary Replica of each Shard whose Primary Replica the other Node holds
//! (thoth-ng-6xc9.4). The harness's `open` picks that from this binary's name.
#[path = "vector_rerank.rs"]
mod suite;
