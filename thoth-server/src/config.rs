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
//!   move_stall_timeout: 10m
//!   move_bytes_per_second: 64Mi  # 0: unpaced
//!   replica_lag_timeout: 5s
//!   replica_lease: 4s
//!   replica_lease_drift: 500ms
//!   replica_pin_timeout: 12h
//!   primary_replica_timeout: 10s  # at least 3s, the Catalog's election timeout
//! ```
use crate::catalog::valid_name;
use serde::Deserialize;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use thoth_engine::config::{ConfigError, EngineConfig};
use thoth_format::limits::MAX_BATCH_RECORDS;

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
    /// A Move whose destination copies no file and records no step for this long is abandoned
    /// by a Catalog change the Leader proposes (clustering design section 8).
    #[serde(with = "humantime_serde")]
    pub move_stall_timeout: Duration,
    /// The bytes a Move reads from its source each second, its copy and its catch-up alike, so
    /// that the source's searches and writes keep near their usual latency; 0 reads as fast as
    /// both Nodes go (clustering design section 8).
    #[serde(deserialize_with = "thoth_engine::config::byte_size::deserialize")]
    pub move_bytes_per_second: u64,
    /// A Primary Replica that has had a Batch durable this long that an in-sync Secondary
    /// Replica has not said it holds proposes that Replica's removal from the In-sync set, and
    /// acknowledges without it once the change is committed (clustering design section 9.3);
    /// one it is admitting is admitted no longer. A Secondary Replica serves searches only while
    /// its Primary Replica answered an ask it sent within this long (section 9.4).
    #[serde(with = "humantime_serde")]
    pub replica_lag_timeout: Duration,
    /// How long a lease an in-sync Secondary Replica grants its Primary Replica holds past the
    /// heartbeat that renews it; one is sent to each Node every quarter of it. The Primary
    /// Replica answers gets only while each such lease holds (clustering design section 9.3).
    #[serde(with = "humantime_serde")]
    pub replica_lease: Duration,
    /// How far two Nodes' clocks may drift apart over a lease: a Secondary Replica named the
    /// Primary Replica waits this past the lease it last granted.
    #[serde(with = "humantime_serde")]
    pub replica_lease_drift: Duration,
    /// A Primary Replica holds the log a Secondary Replica outside its In-sync set lacks from
    /// compaction (CL9) at most this long past the commit of the oldest Pack it holds back, then
    /// lets compaction take it. The Replica, back, catches up from the log if it still holds
    /// what it lacks, and is otherwise copied anew from files (clustering design section 9.2,
    /// `thoth-ng-6xc9.20`).
    #[serde(with = "humantime_serde")]
    pub replica_pin_timeout: Duration,
    /// The Leader names another in-sync Replica the Primary Replica of each Shard whose Primary
    /// Replica's Node has been silent this long, by its count, which starts once the Node has
    /// been silent for the Catalog's election timeout, 3 s: shorter would replace a Primary
    /// Replica a new Leader has not heard from yet (clustering design section 9.3). At least
    /// that much.
    #[serde(with = "humantime_serde")]
    pub primary_replica_timeout: Duration,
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
            move_stall_timeout: Duration::from_secs(600),
            move_bytes_per_second: 64 << 20,
            replica_lag_timeout: Duration::from_secs(5),
            replica_lease: Duration::from_secs(4),
            replica_lease_drift: Duration::from_millis(500),
            replica_pin_timeout: Duration::from_secs(12 * 3600),
            primary_replica_timeout: Duration::from_secs(10),
            search_rounds_by_key: false,
            shard_ops_through_transport: false,
            release: None,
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
        if s.replica_lag_timeout.is_zero() {
            return Err(invalid(
                "server.replica_lag_timeout",
                "must be greater than zero",
            ));
        }
        if s.replica_lease.is_zero() {
            return Err(invalid("server.replica_lease", "must be greater than zero"));
        }
        if s.replica_pin_timeout.is_zero() {
            return Err(invalid(
                "server.replica_pin_timeout",
                "must be greater than zero",
            ));
        }
        if s.primary_replica_timeout < crate::raft::DOWN_AFTER {
            return Err(invalid(
                "server.primary_replica_timeout",
                "must be at least 3s, the Catalog's election timeout",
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
        assert_eq!(c.server.replica_lag_timeout, Duration::from_secs(5));
        assert_eq!(c.server.replica_lease, Duration::from_secs(4));
        assert_eq!(c.server.replica_lease_drift, Duration::from_millis(500));
        assert_eq!(c.server.replica_pin_timeout, Duration::from_secs(12 * 3600));
        assert_eq!(c.server.primary_replica_timeout, Duration::from_secs(10));
        assert_eq!(c.server.max_searches_in_flight, 0);
        assert_eq!(c.server.searches_per_search_turn, 4);
        assert_eq!(c.server.raise_cluster_level, RaiseClusterLevel::Auto);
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
            "server:\n  data_dir: d\n  replica_lag_timeout: 0s\n",
            "server:\n  data_dir: d\n  replica_lease: 0s\n",
            "server:\n  data_dir: d\n  replica_pin_timeout: 0s\n",
            "server:\n  data_dir: d\n  primary_replica_timeout: 2s\n", // below the election's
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
