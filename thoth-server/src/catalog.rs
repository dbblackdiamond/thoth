//! The catalog: the versioned record of which Collections exist, with their ids, state, Shards
//! and hash ranges, declared fields and Index definitions.
//!
//! On disk it is `catalog-{version:06}` files in the data directory, each a complete immutable
//! version, written the way the field dictionary writes its versions: to a `.tmp`, synced,
//! renamed into place, directory synced, all through the engine's [`Fs`]. The newest readable
//! version is the catalog; the previous one is kept. Requests read an in-memory snapshot; a
//! change builds the next version, makes it durable, then swaps the snapshot.
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use thoth_engine::fs::{Fs, FsError};
use thoth_engine::log::ShardIdentity;
use thoth_engine::search::{AnalyzerConfig, IndexDefinition};
use uuid::Uuid;

/// The version of the catalog the Server serves (gauge).
pub const CATALOG_VERSION: &str = "thoth_catalog_version";
/// Collections in the state `dropping` (gauge).
pub const COLLECTIONS_DROPPING: &str = "thoth_collections_dropping";

/// Sets the gauges read from the catalog the Server serves.
fn publish(catalog: &Catalog) {
    metrics::gauge!(CATALOG_VERSION).set(catalog.version as f64);
    let dropping = (catalog.collections.iter()).filter(|c| c.state == CollectionState::Dropping);
    metrics::gauge!(COLLECTIONS_DROPPING).set(dropping.count() as f64);
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Catalog {
    pub version: u64,
    pub collections: Vec<Collection>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Collection {
    pub tenant_id: u64,
    /// Unique per Tenant.
    pub name: String,
    /// A UUIDv7, never reused.
    pub id: Uuid,
    pub state: CollectionState,
    pub shards: Vec<ShardRange>,
    pub fields: BTreeMap<String, FieldDecl>,
    /// The names of the fields dropped from it. None can be declared again: the field
    /// dictionary would give it its old id, and the stored documents' bytes with it.
    #[serde(default)]
    pub dropped_fields: BTreeSet<String>,
    /// The catalog version that last changed it.
    pub version: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CollectionState {
    Active,
    Dropping,
}

/// The contiguous range of the 64-bit hash space a Shard owns, both ends included.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardRange {
    pub shard_id: u32,
    pub hash_start: u64,
    pub hash_end: u64,
}

/// A declared field: a text definition, a filter definition, both, a vector definition, a
/// multi-vector definition, or none (stored, not indexed).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct FieldDecl {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<AnalyzerConfig>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub filter: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vector: Option<VectorDecl>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub multi_vector: Option<MultiVectorDecl>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VectorDecl {
    pub dims: u32,
    pub metric: Metric,
}

/// Token vectors (ADR-0013): each document holds 1 to `max_vectors` rows of `dims` values.
/// No first-stage index: a search's rescore reads them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MultiVectorDecl {
    pub dims: u32,
    pub metric: Metric,
    pub max_vectors: u32,
}

/// `thoth_format::Metric` by name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Metric {
    L2,
    InnerProduct,
    Cosine,
}

impl Metric {
    fn format(self) -> thoth_format::Metric {
        match self {
            Metric::L2 => thoth_format::Metric::L2,
            Metric::InnerProduct => thoth_format::Metric::InnerProduct,
            Metric::Cosine => thoth_format::Metric::Cosine,
        }
    }
}

impl MultiVectorDecl {
    pub fn definition(&self, field_id: u16) -> IndexDefinition {
        let (dims, metric) = (self.dims, self.metric.format());
        IndexDefinition::multi_vector(field_id, dims, metric, self.max_vectors)
    }
}

impl FieldDecl {
    /// The field's Index definitions once the field dictionary gave it `field_id`.
    pub fn definitions(&self, field_id: u16) -> Vec<IndexDefinition> {
        let mut defs = Vec::new();
        if let Some(analyzer) = &self.text {
            defs.push(IndexDefinition::text(field_id, analyzer.clone()));
        }
        if self.filter {
            defs.push(IndexDefinition::filter(field_id));
        }
        if let Some(v) = self.vector {
            defs.push(IndexDefinition::vector(field_id, v.dims, v.metric.format()));
        }
        if let Some(m) = self.multi_vector {
            defs.push(m.definition(field_id));
        }
        defs
    }

    /// Whether its values travel in `vectors`, beside the payload: a vector or a multi-vector
    /// field.
    pub fn in_vectors(&self) -> bool {
        self.vector.is_some() || self.multi_vector.is_some()
    }
}

impl Catalog {
    pub fn collection(&self, tenant_id: u64, name: &str) -> Option<&Collection> {
        self.collections
            .iter()
            .find(|c| c.tenant_id == tenant_id && c.name == name)
    }
}

/// The rule for a Collection's name and a Tenant's: lowercase letters, digits, `-` and `_`, at
/// most 63 characters.
pub fn valid_name(name: &str) -> bool {
    (1..=63).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

/// `n` equal ranges covering the hash space, for Shards 1 to `n`. Ranges, not `hash mod n`: a
/// range can later be split without moving any other Shard's documents.
pub fn shard_ranges(n: u32) -> Vec<ShardRange> {
    let start = |i: u32| ((u128::from(i) << 64) / u128::from(n)) as u64;
    (0..n)
        .map(|i| ShardRange {
            shard_id: i + 1,
            hash_start: start(i),
            hash_end: if i + 1 == n {
                u64::MAX
            } else {
                start(i + 1) - 1
            },
        })
        .collect()
}

impl Collection {
    /// The identity of the Shard at `at` in `shards`.
    pub fn identity(&self, at: usize) -> ShardIdentity {
        ShardIdentity {
            tenant_id: self.tenant_id,
            collection_id: self.id.as_u128(),
            shard_id: self.shards[at].shard_id,
        }
    }

    /// Every declared Index definition, once the field dictionary gave the declared fields
    /// `ids`, in the order of `fields`.
    pub fn definitions(&self, ids: &[u16]) -> Vec<IndexDefinition> {
        (self.fields.values().zip(ids))
            .flat_map(|(decl, id)| decl.definitions(*id))
            .collect()
    }

    /// The position in `shards` of the Shard that owns `pk`: the one whose range holds the
    /// first 8 bytes (big-endian) of `BLAKE3(collection id ‖ pk)`. Permanent once data exists.
    pub fn shard_of(&self, pk: &[u8]) -> usize {
        let mut hasher = blake3::Hasher::new();
        hasher.update(self.id.as_bytes()).update(pk);
        let digest = hasher.finalize();
        let hash = u64::from_be_bytes(digest.as_bytes()[..8].try_into().expect("8 bytes"));
        (self.shards.iter())
            .position(|r| (r.hash_start..=r.hash_end).contains(&hash))
            .expect("the ranges cover the hash space")
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error(transparent)]
    Fs(#[from] FsError),
    #[error("{path}: {reason}")]
    Corrupt { path: PathBuf, reason: String },
    /// An earlier commit failed (a failed sync is final): restart the Server.
    #[error("the catalog failed earlier: {0}")]
    Failed(String),
}

fn file_name(version: u64) -> String {
    format!("catalog-{version:06}")
}

fn parse_name(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("catalog-")?;
    digits
        .bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| digits.parse().ok())?
}

/// A line holding the CRC-32C of the rest in hex, then the catalog as JSON.
fn encode(catalog: &Catalog) -> Vec<u8> {
    let json = serde_json::to_vec(catalog).expect("a Catalog always serializes");
    let mut bytes = format!("{:08x}\n", crc32c::crc32c(&json)).into_bytes();
    bytes.extend_from_slice(&json);
    bytes
}

fn decode(bytes: &[u8], version: u64) -> Result<Catalog, String> {
    let (crc, json) = bytes
        .split_at_checked(9)
        .ok_or("shorter than its checksum line")?;
    if crc != format!("{:08x}\n", crc32c::crc32c(json)).as_bytes() {
        return Err("checksum mismatch".into());
    }
    let catalog: Catalog = serde_json::from_slice(json).map_err(|e| e.to_string())?;
    if catalog.version != version {
        return Err(format!("holds version {}", catalog.version));
    }
    Ok(catalog)
}

pub struct CatalogStore {
    fs: Arc<dyn Fs>,
    dir: PathBuf,
    current: Mutex<Arc<Catalog>>,
    /// Held across a commit, so commits are serial and readers never wait on a sync.
    failed: Mutex<Option<String>>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

impl CatalogStore {
    /// Loads the newest readable version in `dir`; none at all is the empty catalog, version 0.
    /// Versions that exist and none of which reads refuse to open: starting empty over existing
    /// Collections would hide them.
    pub fn open(fs: Arc<dyn Fs>, dir: &Path) -> Result<Self, CatalogError> {
        fs.create_dir_all(dir)?;
        let names = fs.list(dir)?;
        let staged: Vec<&String> = names
            .iter()
            .filter(|n| n.starts_with("catalog-") && n.ends_with(".tmp"))
            .collect();
        for n in &staged {
            fs.remove(&dir.join(n))?;
        }
        if !staged.is_empty() {
            fs.sync_dir(dir)?;
        }
        let mut versions: Vec<u64> = names.iter().filter_map(|n| parse_name(n)).collect();
        versions.sort_unstable_by(|a, b| b.cmp(a));
        let mut current = None;
        let mut unreadable = None;
        for version in versions {
            let path = dir.join(file_name(version));
            let file = fs.open(&path)?;
            let mut buf = vec![0u8; file.len() as usize];
            file.read_at(0, &mut buf)?;
            match decode(&buf, version) {
                Ok(catalog) => {
                    current = Some(catalog);
                    break;
                }
                Err(reason) => {
                    tracing::error!(path = %path.display(), reason, "catalog version unreadable, falling back to the one before");
                    unreadable.get_or_insert(CatalogError::Corrupt { path, reason });
                }
            }
        }
        let current = match (current, unreadable) {
            (Some(catalog), _) => catalog,
            (None, Some(e)) => return Err(e),
            (None, None) => Catalog::default(),
        };
        publish(&current);
        Ok(Self {
            fs,
            dir: dir.to_owned(),
            current: Mutex::new(Arc::new(current)),
            failed: Mutex::new(None),
        })
    }

    pub fn snapshot(&self) -> Arc<Catalog> {
        Arc::clone(&lock(&self.current))
    }

    /// Makes `next`, the version after the current one, durable, then swaps the snapshot. The
    /// change is committed when this returns; a failed call leaves the snapshot as it was.
    pub fn commit(&self, next: Catalog) -> Result<(), CatalogError> {
        let mut failed = lock(&self.failed);
        if let Some(e) = &*failed {
            return Err(CatalogError::Failed(e.clone()));
        }
        debug_assert_eq!(next.version, self.snapshot().version + 1);
        if let Err(e) = self.write(&next) {
            *failed = Some(e.to_string());
            return Err(e);
        }
        publish(&next);
        *lock(&self.current) = Arc::new(next);
        Ok(())
    }

    fn write(&self, catalog: &Catalog) -> Result<(), CatalogError> {
        let fs = &*self.fs;
        let path = self.dir.join(file_name(catalog.version));
        let tmp = self.dir.join(format!("{}.tmp", file_name(catalog.version)));
        let mut file = fs.create(&tmp)?;
        file.append(&encode(catalog))?;
        file.sync_data()?;
        drop(file);
        fs.crash_point("catalog.synced")?;
        fs.rename(&tmp, &path)?;
        fs.crash_point("catalog.renamed")?;
        fs.sync_dir(&self.dir)?;
        fs.crash_point("catalog.dir_synced")?;
        // Not needed for correctness: open reads the newest. Keep the previous version. The new
        // one is durable here, so a failure only leaves old files behind and must not fail the
        // commit.
        let names = match fs.list(&self.dir) {
            Ok(names) => names,
            Err(error) => {
                tracing::warn!(%error, "listing old catalog versions failed");
                Vec::new()
            }
        };
        for name in names {
            if parse_name(&name).is_some_and(|v| v + 1 < catalog.version) {
                if let Err(error) = fs.remove(&self.dir.join(&name)) {
                    tracing::warn!(%error, name, "removing an old catalog version failed");
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use thoth_engine::fs::{FaultFs, OpKind, RealFs};

    fn collection(name: &str, version: u64) -> Collection {
        Collection {
            tenant_id: 1,
            name: name.into(),
            id: Uuid::now_v7(),
            state: CollectionState::Active,
            shards: shard_ranges(3),
            fields: BTreeMap::from([("title".to_string(), FieldDecl::default())]),
            dropped_fields: BTreeSet::from(["subtitle".to_string()]),
            version,
        }
    }

    fn next(store: &CatalogStore, name: &str) -> Catalog {
        let mut next = Catalog::clone(&store.snapshot());
        next.version += 1;
        next.collections.push(collection(name, next.version));
        next
    }

    #[test]
    fn ranges_are_equal_contiguous_and_cover_the_hash_space() {
        for n in [1u32, 2, 3, 4, 7, 64, 1000] {
            let r = shard_ranges(n);
            assert_eq!(r.len(), n as usize);
            assert_eq!((r[0].hash_start, r[n as usize - 1].hash_end), (0, u64::MAX));
            for (i, w) in r.windows(2).enumerate() {
                assert_eq!(w[0].shard_id, i as u32 + 1);
                assert_eq!(w[0].hash_end + 1, w[1].hash_start, "{n} shards");
            }
            let sizes: Vec<u64> = r.iter().map(|s| s.hash_end - s.hash_start).collect();
            let (min, max) = (sizes.iter().min().unwrap(), sizes.iter().max().unwrap());
            assert!(max - min <= 1, "{n} shards: {min}..{max}");
        }
    }

    #[test]
    fn a_primary_key_routes_to_the_same_shard_for_ever() {
        let collection = |shards| Collection {
            tenant_id: 1,
            name: "c".into(),
            id: Uuid::from_u128(7),
            state: CollectionState::Active,
            shards: shard_ranges(shards),
            fields: BTreeMap::new(),
            dropped_fields: BTreeSet::new(),
            version: 1,
        };
        let keys = ["", "a", "doc-1", "doc-2", "é", "another key", "k7", "k8"];
        let at = |shards| -> Vec<usize> {
            let c = collection(shards);
            keys.iter().map(|k| c.shard_of(k.as_bytes())).collect()
        };
        // Pinned: another hash, input or byte order would look for stored documents on the
        // wrong Shard.
        assert_eq!(at(4), [1, 3, 2, 3, 2, 1, 3, 0]);
        assert_eq!(at(1), [0; 8]);
    }

    #[test]
    fn names_follow_the_rule() {
        for ok in ["a", "articles", "a-b_c9", &"x".repeat(63)] {
            assert!(valid_name(ok), "{ok}");
        }
        for bad in ["", "Articles", "a b", "a.b", "é", &"x".repeat(64)] {
            assert!(!valid_name(bad), "{bad}");
        }
    }

    #[test]
    fn a_version_written_before_dropped_fields_were_recorded_still_reads() {
        let catalog = Catalog {
            version: 1,
            collections: vec![collection("a", 1)],
        };
        let mut json = serde_json::to_value(&catalog).unwrap();
        let written = json["collections"][0].as_object_mut().unwrap();
        assert!(written.remove("dropped_fields").is_some());
        let read: Catalog = serde_json::from_value(json).unwrap();
        assert!(read.collections[0].dropped_fields.is_empty());
    }

    #[test]
    fn versions_survive_reopen_and_only_the_previous_one_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let store = CatalogStore::open(Arc::new(RealFs), dir.path()).unwrap();
        assert_eq!(*store.snapshot(), Catalog::default());
        for name in ["a", "b", "c"] {
            store.commit(next(&store, name)).unwrap();
        }
        let committed = store.snapshot();
        assert_eq!(committed.version, 3);
        drop(store);
        let store = CatalogStore::open(Arc::new(RealFs), dir.path()).unwrap();
        assert_eq!(store.snapshot(), committed);
        assert_eq!(
            RealFs.list(dir.path()).unwrap(),
            ["catalog-000002", "catalog-000003"]
        );
    }

    #[test]
    fn an_unreadable_newest_version_falls_back_and_none_readable_refuses() {
        let dir = tempfile::tempdir().unwrap();
        let store = CatalogStore::open(Arc::new(RealFs), dir.path()).unwrap();
        store.commit(next(&store, "a")).unwrap();
        let first = store.snapshot();
        store.commit(next(&store, "b")).unwrap();
        drop(store);
        let newest = dir.path().join("catalog-000002");
        let mut bytes = std::fs::read(&newest).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        std::fs::write(&newest, &bytes).unwrap();
        let store = CatalogStore::open(Arc::new(RealFs), dir.path()).unwrap();
        assert_eq!(store.snapshot(), first);
        // The next commit takes the unreadable version's place.
        store.commit(next(&store, "c")).unwrap();
        drop(store);
        let store = CatalogStore::open(Arc::new(RealFs), dir.path()).unwrap();
        assert_eq!(store.snapshot().collections[1].name, "c");
        drop(store);
        for name in ["catalog-000001", "catalog-000002"] {
            std::fs::write(dir.path().join(name), b"").unwrap();
        }
        assert!(matches!(
            CatalogStore::open(Arc::new(RealFs), dir.path()),
            Err(CatalogError::Corrupt { .. })
        ));
    }

    #[test]
    fn a_failed_sync_fails_the_store_until_it_is_reopened() {
        let dir = tempfile::tempdir().unwrap();
        let fault = Arc::new(FaultFs::new(Arc::new(RealFs)));
        let store = CatalogStore::open(fault.clone(), dir.path()).unwrap();
        fault.fail_at(OpKind::SyncData, fault.op_count(OpKind::SyncData) + 1);
        assert!(matches!(
            store.commit(next(&store, "a")),
            Err(CatalogError::Fs(_))
        ));
        assert!(matches!(
            store.commit(next(&store, "a")),
            Err(CatalogError::Failed(_))
        ));
        assert_eq!(store.snapshot().version, 0, "the snapshot did not move");
        let store = CatalogStore::open(Arc::new(RealFs), dir.path()).unwrap();
        store.commit(next(&store, "a")).unwrap();
    }
}
