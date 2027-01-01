//! The Server's configuration: one YAML file named on the command line, with two sections.
//! `engine:` is the engine's `EngineConfig`; `server:` holds this layer's settings. No
//! environment variable overrides a value.
//!
//! ```yaml
//! engine: {}
//! server:
//!   data_dir: /var/lib/thoth
//!   api_bind: 127.0.0.1:8080
//!   api_address: thoth-0.thoth:8080              # by default, the address api_bind binds
//!   admin_bind: 127.0.0.1:8081
//!   tenant: { name: default, id: 1 }
//!   max_collections_per_tenant: 1
//!   max_shards_per_collection: 32
//!   max_document_bytes: 16777216
//!   management_key_file: /etc/thoth/management.keys
//!   document_key_file: /etc/thoth/document.keys
//!   cluster_key_file: /etc/thoth/cluster.key     # optional: none, and the Node joins nothing
//!   cluster_bind: 127.0.0.1:8082                 # bound only with a cluster key
//!   cluster_address: thoth-0.thoth:8082          # by default, the address cluster_bind binds
//!   raise_cluster_level: auto                    # or manual: POST /cluster/level raises it
//!   request_deadline: 30s
//!   max_batch_bytes: 16777216
//!   max_batch_documents: 10000
//!   ingest_wait: 1s
//!   request_bytes: 268435456
//!   max_pending_delete_jobs: 8
//!   max_searches_in_flight: 0     # searches_per_search_turn x search turns x Nodes
//!   searches_per_search_turn: 4
//!   max_searches_waiting: 1024    # each held from a search's first pause until it is answered
//!   move_stall_timeout: 10m
//!   move_bytes_per_second: 64Mi  # 0: unpaced
//!   search_freshness_bound: 30s   # a replicated Shard's Replica answers a search only under a
//!   search_probe_interval: 1s     # Confirmation asked for within the bound, less the margin
//!   search_clock_margin: 100ms
//!   replication_heartbeat: 1s     # a new cluster's Replication groups' heartbeat (the Catalog's after)
//!   replication_log_bytes: 0      # a tenth of the data disk
//! ```
use crate::catalog::valid_name;
use serde::Deserialize;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use thoth_engine::config::{ConfigError, EngineConfig};
use thoth_format::limits::MAX_BATCH_RECORDS;
use thoth_replication::group::LOG_BYTES_KEPT;

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Config {
    pub engine: EngineConfig,
    pub server: ServerConfig,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ServerConfig {
    /// The one data directory this process owns. Required.
    pub data_dir: PathBuf,
    /// Loopback by default: exposing either listener further is an explicit change.
    pub api_bind: SocketAddr,
    /// Where clients reach this Node's API, `host:port`, as the cluster records it and the
    /// Node listing gives it: by default the address `api_bind` binds. Recorded as
    /// `cluster_address` is.
    pub api_address: String,
    pub admin_bind: SocketAddr,
    pub tenant: TenantConfig,
    pub max_collections_per_tenant: u32,
    /// 32, the most the Shard benchmark ran (design doc section 6.8): a Shard costs 5
    /// threads, but every search goes to every Shard.
    pub max_shards_per_collection: u32,
    /// The largest body of a single-document request.
    #[serde(deserialize_with = "thoth_engine::config::byte_size::deserialize")]
    pub max_document_bytes: usize,
    /// The management keys, one per line, read at start. Required. A management key is
    /// required to create, alter or drop a Collection and is accepted on every call.
    pub management_key_file: PathBuf,
    /// The document-and-search keys, one per line, read at start. Required, and may be empty.
    /// Accepted on every call except creating, altering and dropping a Collection.
    pub document_key_file: PathBuf,
    /// The cluster key, the same file on every Node, read at start. Optional: without it the
    /// Node neither joins a cluster nor lets another Node join its own, and binds no cluster
    /// listener.
    pub cluster_key_file: PathBuf,
    /// The cluster listener's address, where the other Nodes reach this one. Loopback by
    /// default, as the other two.
    pub cluster_bind: SocketAddr,
    /// The address the other Nodes reach this one at, `host:port`, as the cluster records it:
    /// by default the address `cluster_bind` binds. Required when `cluster_bind` binds every
    /// interface. A Node started with another one has the Leader record it, through any Node it
    /// knows, before it waits for what it missed (clustering design section 13, Joining).
    pub cluster_address: String,
    /// Who raises the cluster level (clustering design section 13.5): the Leader, by itself, or
    /// only an operator, with `POST /cluster/level`, to keep a window for going back after an
    /// upgrade. The same on every Node, as any Node may lead.
    pub raise_cluster_level: RaiseClusterLevel,
    /// A call still running past it is answered 504; a write's outcome is then unknown.
    #[serde(with = "humantime_serde")]
    pub request_deadline: Duration,
    /// The largest body of a batch request, and the most documents it may hold.
    #[serde(deserialize_with = "thoth_engine::config::byte_size::deserialize")]
    pub max_batch_bytes: usize,
    pub max_batch_documents: usize,
    /// How long a write may wait on the Ingest throttle and the ingest budgets before it is
    /// refused with 429. Zero refuses it the moment one of them holds it.
    #[serde(with = "humantime_serde")]
    pub ingest_wait: Duration,
    /// The budget for the bodies of document writes being read, encoded and appended. Beside
    /// the engine's `memory.engine_budget_bytes`, not inside it.
    #[serde(deserialize_with = "thoth_engine::config::byte_size::deserialize")]
    pub request_bytes: usize,
    /// Delete jobs pending per Collection: a guard, past which a submit is answered 429.
    pub max_pending_delete_jobs: usize,
    /// Searches in flight, with the search rounds other Nodes send; one more is refused with
    /// 429. Zero is `searches_per_search_turn` times the Engine's search turns times the Nodes
    /// in the cluster, as this Node's Catalog lists them (clustering design section 6.2).
    pub max_searches_in_flight: u32,
    /// The places in the default search cap for each Engine search turn of each Node: read
    /// only when `max_searches_in_flight` is zero. At least 1.
    pub searches_per_search_turn: u32,
    /// Searches this Node coordinates that may wait at once for a replicated Shard's Replica to
    /// answer them, as while the Shard fails over: a search's place is held from its first pause
    /// until it is answered, the rounds it runs again meanwhile included, and its request and its
    /// clauses with it (in a pause it holds no place in `max_searches_in_flight`). One more that
    /// would pause is refused with 429; zero refuses each at once.
    pub max_searches_waiting: u32,
    /// A Move whose destination copies no file and records no step for this long is abandoned
    /// by a Catalog change the Leader proposes (clustering design section 8).
    #[serde(with = "humantime_serde")]
    pub move_stall_timeout: Duration,
    /// The bytes a Move reads from its source each second, its copy and its catch-up alike, so
    /// that the source's searches and writes keep near their usual latency; 0 reads as fast as
    /// both Nodes go (clustering design section 8).
    #[serde(deserialize_with = "thoth_engine::config::byte_size::deserialize")]
    pub move_bytes_per_second: u64,
    /// A Replica of a replicated Shard answers an unflagged search only under a Confirmation it
    /// asked its Primary Replica for no longer ago than this, less `search_clock_margin`, on its
    /// own clock (replication design section 6; INVARIANTS.md RS9). Longer than the probe
    /// interval and the Replica's indexing lag (`engine.log.seal_age` and a Segment's build),
    /// or no Replica answers a search of a Shard under writes.
    #[serde(with = "humantime_serde")]
    pub search_freshness_bound: Duration,
    /// How often each Replica of a replicated Shard asks its Primary Replica for a Confirmation.
    #[serde(with = "humantime_serde")]
    pub search_probe_interval: Duration,
    /// Taken off `search_freshness_bound`: how much the clock a Replica ages its Confirmations
    /// on may run slow over the bound.
    #[serde(with = "humantime_serde")]
    pub search_clock_margin: Duration,
    /// The heartbeat interval of every Shard's Replication group, its election timeout three to
    /// four times it, and with it openraft's leader lease, the step-down margin (three longest
    /// election timeouts) and a probe's wait (two heartbeats, at least 2 s). The Catalog's own
    /// Raft keeps its settings; Pre-Vote stays on. 1 s by default (owner, 2026-12-22): a write
    /// fails over in about 7.5 s, where 2 s takes about 15 s and 5 s about 37 s, past the
    /// Freshness bound; 5 s saves about 9 points of a core per 500 Shards on a Node
    /// (`docs/performance/replication-measures.md` section 9). Not scaled with it: a get's Read
    /// barrier wait (2 s), a search's lease wait (1 s), a planned stop's hand-over waits (5 s
    /// each, 10 s in all) and `search_probe_interval`. A new cluster's only: the Node that starts
    /// a cluster records it in the Catalog, whose value every Node's groups run with from then
    /// on (`Catalog::replication_heartbeat_ms`); read again only while the Catalog records none.
    #[serde(with = "humantime_serde")]
    pub replication_heartbeat: Duration,
    /// What the Replication WALs of this Node may take on its disk, all its Shards together: past
    /// it the largest are cut to one level, and a Replica behind what its Shard's keeps is sent a
    /// Shard snapshot. 0 is a tenth of the data disk; never more than half of what is free and
    /// what they take (replication design section 9; INVARIANTS.md RS5).
    #[serde(deserialize_with = "thoth_engine::config::byte_size::deserialize")]
    pub replication_log_bytes: u64,
    /// Tests only, never read from the file: the clock this Node ages its Confirmations on runs
    /// this far ahead, so the Nodes of one process read clocks hours apart.
    #[doc(hidden)]
    #[serde(skip)]
    pub freshness_clock_offset: Duration,
    /// Tests only, never read from the file: every Shard is searched as one on another Node
    /// would be, its rerank, rescore and fetch by DocKey, each on a new view of the Shard,
    /// rather than through the view of the clauses round (clustering design section 6.2).
    #[doc(hidden)]
    #[serde(skip)]
    pub search_rounds_by_key: bool,
    /// Tests only, never read from the file: the Coordinator reaches its own Shards as Shards
    /// on another Node, every shard op a message through an in-memory transport
    /// (`transport::InMemoryNetwork`), and every search's rounds after the clauses by DocKey.
    #[doc(hidden)]
    #[serde(skip)]
    pub shard_ops_through_transport: bool,
    /// Tests only, never read from the file: the release this Node runs, in place of
    /// `thoth-server`'s version (`catalog::RELEASE`), so that a test runs Nodes of two releases.
    /// Only the Node's record in the Catalog and its Moves read it (clustering design 13.5).
    #[doc(hidden)]
    #[serde(skip)]
    pub release: Option<String>,
    /// Tests only, never read from the file: each Replication group snapshots every `.0`
    /// entries and keeps the `.1` before each, where it keeps 100,000, so a Replica falls behind
    /// the retained Replication WAL, and is sent a Shard snapshot, within a few hundred writes.
    #[doc(hidden)]
    #[serde(skip)]
    pub replication_retention: Option<(u64, u64)>,
    /// Tests only: the bytes a chunk of a Shard snapshot carries, at least, where a chunk carries
    /// 1 MiB, so a small Shard's snapshot crosses the Node transport in many.
    #[doc(hidden)]
    #[serde(skip)]
    pub snapshot_chunk_bytes: Option<usize>,
    /// Tests only: how many Shard snapshots this Node takes at once, where it takes 8, so that few
    /// Shards make some wait.
    #[doc(hidden)]
    #[serde(skip)]
    pub snapshots_at_once: Option<usize>,
    /// Tests only: for how long writes may be slowed for the transfers to a Node, where it is an hour.
    #[doc(hidden)]
    #[serde(skip)]
    pub slowing: Option<Duration>,
}

/// `server.raise_cluster_level`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RaiseClusterLevel {
    /// The Leader raises it once it is due (`Catalog::level_due`), and a Server that leads at
    /// its start waits for that.
    #[default]
    Auto,
    /// No Leader raises it by itself, and a new Server does not wait for it at its start.
    Manual,
}

/// The one Tenant v1 serves.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct TenantConfig {
    pub name: String,
    pub id: u64,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            data_dir: PathBuf::new(),
            api_bind: SocketAddr::from(([127, 0, 0, 1], 8080)),
            api_address: String::new(),
            admin_bind: SocketAddr::from(([127, 0, 0, 1], 8081)),
            tenant: TenantConfig::default(),
            max_collections_per_tenant: 1,
            max_shards_per_collection: 32,
            max_document_bytes: 16 << 20,
            management_key_file: PathBuf::new(),
            document_key_file: PathBuf::new(),
            cluster_key_file: PathBuf::new(),
            cluster_bind: SocketAddr::from(([127, 0, 0, 1], 8082)),
            cluster_address: String::new(),
            raise_cluster_level: RaiseClusterLevel::Auto,
            request_deadline: Duration::from_secs(30),
            max_batch_bytes: 16 << 20,
            max_batch_documents: MAX_BATCH_RECORDS,
            ingest_wait: Duration::from_secs(1),
            request_bytes: 256 << 20,
            max_pending_delete_jobs: 8,
            max_searches_in_flight: 0,
            searches_per_search_turn: 4,
            max_searches_waiting: 1024,
            move_stall_timeout: Duration::from_secs(600),
            move_bytes_per_second: 64 << 20,
            // The Engine's own freshness target (`search.freshness_target`). Measured on one host
            // (`docs/performance/replication-measures.md` sections 9 and 10): a search's
            // Confirmation was 3.0 s old p50 and 5.8 s p99 under writes, 12.6 s p99 after the
            // Primary Replica's Node was killed, and writes failed over in 7.5 s at the 1 s
            // heartbeat, all inside it; at a 5 s heartbeat the failover, 37 s, outlasts it
            search_freshness_bound: Duration::from_secs(30),
            // The Replication groups' heartbeat interval, as a probe rides the next heartbeat.
            // Measured (sections 9 and 10): a Confirmation came 9 ms p50 and 39 ms p99 after its
            // asking, and a search's Confirmation age follows the Visibility lag (2.6 s p50), not
            // this; 5 s would save a Data Replica's Node 3 to 4 points of a core at 500 Shards,
            // but add up to 4 s to a Confirmation's age and 8 s to a search's wait for a failover
            search_probe_interval: Duration::from_secs(1),
            // A clock slewed at NTP's most (0.05 %) loses 15 ms over the 30 s bound: 100 ms covers
            // it six times over for a third of a percent of the bound, and no measured
            // Confirmation came near the bound
            search_clock_margin: Duration::from_millis(100),
            replication_heartbeat: Duration::from_secs(1),
            replication_log_bytes: 0,
            freshness_clock_offset: Duration::ZERO,
            search_rounds_by_key: false,
            shard_ops_through_transport: false,
            release: None,
            replication_retention: None,
            snapshot_chunk_bytes: None,
            snapshots_at_once: None,
            slowing: None,
        }
    }
}

impl ServerConfig {
    /// The address the other Nodes reach this one at: `cluster_address`, or `cluster_bind`.
    pub fn cluster_address(&self) -> String {
        match self.cluster_address.is_empty() {
            true => self.cluster_bind.to_string(),
            false => self.cluster_address.clone(),
        }
    }
}

impl Default for TenantConfig {
    fn default() -> Self {
        Self {
            name: "default".into(),
            id: 1,
        }
    }
}

impl Config {
    /// Parses YAML (missing fields take defaults, unknown fields are errors) and validates.
    pub fn from_yaml(yaml: &str) -> Result<Self, ConfigError> {
        let config: Self =
            serde_yaml_ng::from_str(yaml).map_err(|e| ConfigError::Parse(e.to_string()))?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        self.engine.validate()?;
        let invalid = |field, reason: &str| ConfigError::Invalid {
            field,
            reason: reason.into(),
        };
        let s = &self.server;
        if s.data_dir.as_os_str().is_empty() {
            return Err(invalid("server.data_dir", "is required"));
        }
        if s.management_key_file.as_os_str().is_empty() {
            return Err(invalid("server.management_key_file", "is required"));
        }
        if s.document_key_file.as_os_str().is_empty() {
            return Err(invalid("server.document_key_file", "is required"));
        }
        if s.request_deadline.is_zero() {
            return Err(invalid(
                "server.request_deadline",
                "must be greater than zero",
            ));
        }
        // Otherwise the 504 always comes first and a held write is never answered 429.
        if s.ingest_wait >= s.request_deadline {
            return Err(invalid(
                "server.ingest_wait",
                "must be shorter than server.request_deadline",
            ));
        }
        if s.move_stall_timeout.is_zero() {
            return Err(invalid(
                "server.move_stall_timeout",
                "must be greater than zero",
            ));
        }
        if s.search_probe_interval.is_zero() {
            return Err(invalid(
                "server.search_probe_interval",
                "must be greater than zero",
            ));
        }
        // openraft takes whole milliseconds, its election timeout above the heartbeat.
        let heartbeats = Duration::from_millis(1)..=Duration::from_secs(60);
        if !heartbeats.contains(&s.replication_heartbeat) {
            return Err(invalid(
                "server.replication_heartbeat",
                "must be 1ms to 60s",
            ));
        }
        // Each Shard keeps as much whatever the budget.
        if (1..LOG_BYTES_KEPT).contains(&s.replication_log_bytes) {
            return Err(invalid(
                "server.replication_log_bytes",
                "must be 0 or at least 8Mi",
            ));
        }
        // Otherwise a Confirmation expires before the next is asked for.
        if s.search_probe_interval + s.search_clock_margin >= s.search_freshness_bound {
            return Err(invalid(
                "server.search_freshness_bound",
                "must be longer than server.search_probe_interval and server.search_clock_margin together",
            ));
        }
        if !valid_name(&s.tenant.name) {
            return Err(invalid(
                "server.tenant.name",
                "must be 1 to 63 lowercase letters, digits, `-` or `_`",
            ));
        }
        if s.searches_per_search_turn == 0 {
            return Err(invalid(
                "server.searches_per_search_turn",
                "must be greater than zero",
            ));
        }
        if s.max_shards_per_collection == 0 {
            return Err(invalid(
                "server.max_shards_per_collection",
                "must be greater than zero",
            ));
        }
        // The engine's own limit is the ceiling: one Shard may get the whole batch.
        if s.max_batch_documents > MAX_BATCH_RECORDS {
            return Err(invalid(
                "server.max_batch_documents",
                "must be at most 10000, the engine's limit of a Batch",
            ));
        }
        if s.request_bytes < s.max_document_bytes.max(s.max_batch_bytes) {
            return Err(invalid(
                "server.request_bytes",
                "must hold the largest request: max_document_bytes and max_batch_bytes",
            ));
        }
        if s.cluster_address.is_empty() && s.cluster_bind.ip().is_unspecified() {
            return Err(invalid(
                "server.cluster_address",
                "is required when server.cluster_bind binds every interface",
            ));
        }
        let host_port = |a: &str| {
            a.rsplit_once(':').is_some_and(|(host, port)| {
                !host.is_empty() && port.parse::<u16>().is_ok_and(|port| port > 0)
            })
        };
        if !s.cluster_address.is_empty() && !host_port(&s.cluster_address) {
            return Err(invalid("server.cluster_address", "must be `host:port`"));
        }
        if !s.api_address.is_empty() && !host_port(&s.api_address) {
            return Err(invalid("server.api_address", "must be `host:port`"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEYS: &str = "  management_key_file: m\n  document_key_file: d\n";

    #[test]
    fn defaults_are_loopback_and_the_default_tenant() {
        let c = Config::from_yaml(&format!("server:\n  data_dir: /tmp/thoth\n{KEYS}")).unwrap();
        assert!(c.server.api_bind.ip().is_loopback());
        assert!(c.server.admin_bind.ip().is_loopback());
        assert!(c.server.cluster_bind.ip().is_loopback());
        assert_ne!(c.server.api_bind, c.server.admin_bind);
        assert_ne!(c.server.cluster_bind, c.server.api_bind);
        assert_ne!(c.server.cluster_bind, c.server.admin_bind);
        assert_eq!(c.server.cluster_address(), "127.0.0.1:8082");
        assert_eq!(
            (c.server.tenant.name.as_str(), c.server.tenant.id),
            ("default", 1)
        );
        assert_eq!(c.server.max_collections_per_tenant, 1);
        assert_eq!(c.server.max_shards_per_collection, 32);
        assert_eq!(c.server.max_document_bytes, 16 << 20);
        assert_eq!(c.server.request_deadline, Duration::from_secs(30));
        assert_eq!(c.server.max_batch_bytes, 16 << 20);
        assert_eq!(c.server.max_batch_documents, 10_000);
        assert_eq!(c.server.ingest_wait, Duration::from_secs(1));
        assert_eq!(c.server.request_bytes, 256 << 20);
        assert_eq!(c.server.move_stall_timeout, Duration::from_secs(600));
        assert_eq!(c.server.move_bytes_per_second, 64 << 20);
        assert_eq!(c.server.max_searches_in_flight, 0);
        assert_eq!(c.server.searches_per_search_turn, 4);
        assert_eq!(c.server.raise_cluster_level, RaiseClusterLevel::Auto);
        assert_eq!(c.server.search_freshness_bound, Duration::from_secs(30));
        assert_eq!(c.server.search_probe_interval, Duration::from_secs(1));
        assert_eq!(c.server.search_clock_margin, Duration::from_millis(100));
        assert_eq!(c.server.replication_heartbeat, Duration::from_secs(1));
        assert_eq!(c.engine, EngineConfig::default());
    }

    #[test]
    fn byte_sizes_take_binary_units_in_both_sections() {
        let c = Config::from_yaml(&format!(
            "engine:\n  memory:\n    engine_budget_bytes: 2304Mi\n    ann_resident_bytes: 1Gi\n  text_index:\n    lexicon_page_bytes: 16KiB\nserver:\n  data_dir: d\n  request_bytes: 0.25Gi\n  max_batch_bytes: 16777216\n{KEYS}",
        ))
        .unwrap();
        assert_eq!(c.engine.memory.engine_budget_bytes, 2_415_919_104);
        assert_eq!(c.engine.memory.ann_resident_bytes, 1 << 30);
        assert_eq!(c.engine.text_index.lexicon_page_bytes, 16 << 10);
        assert_eq!(c.server.request_bytes, 256 << 20);
        assert_eq!(c.server.max_batch_bytes, 16 << 20);
        for (pace, bytes) in [("0", 0), ("100Mi", 100 << 20), ("1048576", 1 << 20)] {
            let yaml = format!("server:\n  data_dir: d\n  move_bytes_per_second: {pace}\n{KEYS}");
            let c = Config::from_yaml(&yaml).unwrap();
            assert_eq!(c.server.move_bytes_per_second, bytes, "{pace}");
        }
        for (budget, bytes) in [("0", 0), ("8Mi", 8 << 20), ("20Gi", 20 << 30)] {
            let yaml = format!("server:\n  data_dir: d\n  replication_log_bytes: {budget}\n{KEYS}");
            let c = Config::from_yaml(&yaml).unwrap();
            assert_eq!(c.server.replication_log_bytes, bytes, "{budget}");
        }
        let err = Config::from_yaml(&format!(
            "engine:\n  memory:\n    engine_budget_bytes: 2GB\nserver:\n  data_dir: d\n{KEYS}"
        ))
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("engine_budget_bytes") && err.contains("2Gi"),
            "{err}"
        );
    }

    #[test]
    fn both_sections_are_read_and_checked() {
        let c = Config::from_yaml(&format!(
            "engine:\n  search:\n    rrf_k: 7\nserver:\n  data_dir: d\n  api_bind: 0.0.0.0:9000\n  tenant: {{ name: acme, id: 42 }}\n  request_deadline: 1m 30s\n{KEYS}",
        ))
        .unwrap();
        assert_eq!(c.engine.search.rrf_k, 7);
        assert_eq!(c.server.api_bind.port(), 9000);
        assert_eq!(
            (c.server.tenant.name.as_str(), c.server.tenant.id),
            ("acme", 42)
        );
        assert_eq!(c.server.request_deadline, Duration::from_secs(90));
        assert_eq!(c.server.management_key_file, PathBuf::from("m"));
        for bad in [
            "{}",                                                         // no data_dir
            "server:\n  data_dir: d\n  nope: 1\n",                        // unknown key
            "engine:\n  search:\n    rrf_k: 0\nserver:\n  data_dir: d\n", // the engine's own check
            "server:\n  data_dir: d\n  tenant: { name: Acme }\n",
            "server:\n  data_dir: d\n  max_shards_per_collection: 0\n",
            "server:\n  data_dir: d\n  searches_per_search_turn: 0\n",
            "server:\n  data_dir: d\n  request_deadline: 0s\n",
            "server:\n  data_dir: d\n  move_stall_timeout: 0s\n",
            "server:\n  data_dir: d\n  max_batch_documents: 10001\n",
            "server:\n  data_dir: d\n  request_bytes: 1024\n",
            "server:\n  data_dir: d\n  ingest_wait: 1\n", // a duration needs its unit
            "server:\n  data_dir: d\n  ingest_wait: 30s\n", // not shorter than the deadline
            "server:\n  data_dir: d\n  request_deadline: 1s\n", // the default wait is 1s
            "server:\n  data_dir: d\n  cluster_bind: nowhere\n",
            "server:\n  data_dir: d\n  cluster_bind: 0.0.0.0:8082\n", // reached where?
            "server:\n  data_dir: d\n  cluster_address: thoth-0\n",
            "server:\n  data_dir: d\n  cluster_address: :8082\n",
            "server:\n  data_dir: d\n  cluster_address: thoth-0:0\n",
            "server:\n  data_dir: d\n  api_address: thoth-0\n",
            "server:\n  data_dir: d\n  api_address: :8080\n",
            "server:\n  data_dir: d\n  raise_cluster_level: never\n",
            "server:\n  data_dir: d\n  raise_cluster_level: Manual\n",
            "server:\n  data_dir: d\n  search_probe_interval: 0s\n",
            "server:\n  data_dir: d\n  replication_heartbeat: 0s\n",
            "server:\n  data_dir: d\n  replication_heartbeat: 61s\n",
            "server:\n  data_dir: d\n  replication_log_bytes: 4Mi\n",
            // A Confirmation would expire before the next is asked for.
            "server:\n  data_dir: d\n  search_freshness_bound: 1s\n",
            "server:\n  data_dir: d\n  search_freshness_bound: 2s\n  search_clock_margin: 1s\n",
        ] {
            assert!(Config::from_yaml(&format!("{bad}{KEYS}")).is_err(), "{bad}");
        }
        for key_file in ["management_key_file", "document_key_file"] {
            let one = KEYS.lines().filter(|l| !l.contains(key_file));
            let yaml = format!(
                "server:\n  data_dir: d\n{}\n",
                one.collect::<Vec<_>>().join("\n")
            );
            assert!(Config::from_yaml(&yaml).is_err(), "{key_file} is required");
        }
        let c = Config::from_yaml(&format!(
            "server:\n  data_dir: d\n  ingest_wait: 0s\n{KEYS}"
        ))
        .unwrap();
        assert_eq!(c.server.ingest_wait, Duration::ZERO);
        let c = Config::from_yaml(&format!(
            "server:\n  data_dir: d\n  cluster_bind: 0.0.0.0:9002\n  cluster_address: thoth-0.thoth:9002\n{KEYS}"
        ))
        .unwrap();
        assert_eq!(c.server.cluster_address(), "thoth-0.thoth:9002");
        let c = Config::from_yaml(&format!(
            "server:\n  data_dir: d\n  api_address: thoth-0.thoth:8080\n{KEYS}"
        ))
        .unwrap();
        assert_eq!(c.server.api_address, "thoth-0.thoth:8080");
        for (set, raise) in [
            ("auto", RaiseClusterLevel::Auto),
            ("manual", RaiseClusterLevel::Manual),
        ] {
            let yaml = format!("server:\n  data_dir: d\n  raise_cluster_level: {set}\n{KEYS}");
            assert_eq!(
                Config::from_yaml(&yaml).unwrap().server.raise_cluster_level,
                raise
            );
        }
        let err = Config::from_yaml(&format!(
            "server:\n  data_dir: d\n  raise_cluster_level: never\n{KEYS}"
        ));
        let err = err.unwrap_err().to_string();
        assert!(err.contains("auto") && err.contains("manual"), "{err}");
    }
}
