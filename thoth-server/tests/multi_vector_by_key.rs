//! `multi_vector.rs` again, every Shard searched as one on another Node: its rerank, rescore and fetch
//! by DocKey, each on a new view (thoth-ng-yyyx.4). The harness's `config` picks that path
//! from this binary's name.
#[path = "multi_vector.rs"]
mod suite;
