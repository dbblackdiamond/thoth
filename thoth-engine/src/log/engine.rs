//! An Engine hosts many Shards. They share its ingest budgets (L10) and one fjall Database
//! holding each Shard's Operation and PK directories as keyspaces of their own (ADR-0004,
//! INVARIANTS P7). Memtable budgets and the frozen-memtable valve are engine-wide too (P4), and
//! so are the compaction pool (CC6), the block and `.dir` caches (P6), and the index-build pool
//! the derived workers reserve from (R5).
use super::compaction::CompactionPool;
use super::metrics::{names, Budget};
use super::read::Caches;
use super::shard_copy::ShardImport;
use super::{LogError, Shard, ShardIdentity};
use crate::clock::Clock;
use crate::config::{EngineConfig, Pool};
use crate::cores::Cores;
use crate::fs::Fs;
use crate::manifest::Manifest;
use crate::readers::Readers;
use crate::telemetry::POOL_BYTES;
use fjall::config::PartitioningPolicy;
use fjall::{AbstractTree, Database, Keyspace, KeyspaceCreateOptions, PersistMode};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Instant;

/// Bytes a memtable entry is charged beyond what lsm-tree counts for it (key + value + 64 B)
/// and its key and value bytes counted again. Its crossbeam-skiplist node is 72 B plus 8 B per
/// tower level, two levels on average, which glibc rounds to about 103 B (macOS about 91 B),
/// holding keys and values of at most 20 B; a longer one takes an allocation of its own, about
/// 16-31 B over its length on glibc. Measured on glibc, the charge bounds the heap of every
/// directory's entries: PK 1.32x (1.15x with one Put a group), visibility with a deferred pair
/// 1.11x, Operation 1.06x, a 37-B key 1.08x (thoth-ng-ksji, thoth-ng-8l6b).
pub const MEMTABLE_ENTRY_BYTES: u64 = 16;

/// The heap `m` holds: lsm-tree's size, its key and value bytes again, and
/// [`MEMTABLE_ENTRY_BYTES`] per entry.
fn memtable_heap(m: &lsm_tree::Memtable) -> u64 {
    let entries = m.len() as u64;
    let lsm_entry = std::mem::size_of::<lsm_tree::InternalValue>() as u64;
    let key_values = m.size().saturating_sub(entries * lsm_entry);
    m.size() + key_values + entries * MEMTABLE_ENTRY_BYTES
}

/// Every memtable a [`Self::track`] saw active, for as long as fjall holds it. fjall stops
/// counting a memtable in its write buffer once it is flushed, but keeps it in the keyspace's
/// version history until its next rotation (or the last snapshot reading it closes): on the
/// Mac, filling a memtable while the last flushed one waited held twice its bytes
/// (thoth-ng-ksji).
#[doc(hidden)]
#[derive(Default)]
pub struct Memtables(Mutex<Vec<Weak<lsm_tree::Memtable>>>);

impl Memtables {
    /// Tracks the keyspaces' active memtables, and forgets those fjall dropped.
    pub fn track<'a>(&self, keyspaces: impl IntoIterator<Item = &'a Keyspace>) {
        let active: Vec<_> = keyspaces
            .into_iter()
            .map(|k| k.tree.active_memtable())
            .collect();
        let mut held = self.0.lock().unwrap_or_else(|p| p.into_inner());
        held.retain(|m| m.strong_count() > 0);
        for m in active {
            // A tracked memtable's address is not reused: the Weak keeps its allocation.
            if !held.iter().any(|h| h.as_ptr() == Arc::as_ptr(&m)) {
                held.push(Arc::downgrade(&m));
            }
        }
    }

    /// The heap of every tracked memtable fjall still holds.
    pub fn heap_bytes(&self) -> u64 {
        let held = self.0.lock().unwrap_or_else(|p| p.into_inner());
        held.iter()
            .filter_map(Weak::upgrade)
            .map(|m| memtable_heap(&m))
            .sum()
    }
}

/// Owns what every Shard opened through it shares. Shards keep it alive, so it may be dropped
/// while they are open.
#[derive(Clone)]
pub struct Engine {
    inner: Arc<EngineInner>,
}

/// One open Shard's directory keyspaces.
#[derive(Clone)]
pub(crate) struct Keyspaces {
    pub ops: Keyspace,
    pub pk: Keyspace,
    /// The visibility worker's lagging copy of the PK directory (ds2.8).
    pub vis: Keyspace,
}

pub(crate) struct EngineInner {
    /// The fjall Database's directory, for errors.
    pub path: PathBuf,
    pub config: EngineConfig,
    pub db: Database,
    pub backlog: Budget,
    pub ingest: Budget,
    /// Taken in place of a share of `ingest` by one run of entries to apply at a time
    /// ([`super::Shard::apply_share`]).
    pub spare: Arc<tokio::sync::Semaphore>,
    /// The block and `.dir` caches of every Shard.
    /// Shared with each Shard's Searchers and vector indexes.
    pub caches: Arc<Caches>,
    /// Hands each opened Shard a cache tag never used before in this Engine.
    next_cache_tag: AtomicU64,
    /// Seals' and compactions' buffers, all Shards' (INVARIANTS C2, CC6).
    pub compaction: Arc<CompactionPool>,
    /// The index-build pool every Shard's derived worker and backfill reserves from.
    pub index_build: crate::derived::IndexBuildPool,
    /// Cores every Shard's derived worker builds on together (`cpu.max_indexing_cores`).
    pub indexing: Cores,
    /// Cores searches run on together (`cpu.max_searching_cores`).
    pub searching: Cores,
    /// The threads every search shares its rerank reads with (`cpu.rerank_readers`).
    pub readers: Readers,
    /// Every Collection's vector definitions on this Engine's Shards: their shared Codebook
    /// versions, drift estimates and background trainer (ADR 0015).
    pub trainer: crate::vector::Trainer,
    /// Every Shard's ingest throttle shares its capacity estimate through it (ADR-0007).
    pub backlogged: Arc<super::throttle::Backlogged>,
    /// By identity and Replica generation (0 but for a Shard snapshot's install). Held for no
    /// I/O: every writer reads it for the budgets after each fjall batch (thoth-ng-5eyq.74). A
    /// removal's journal sync still holds every writer's batch commit, on fjall's journal lock.
    open: Mutex<HashMap<(ShardIdentity, u64), Keyspaces>>,
    /// Held across a claim or a removal of keyspaces, syncs and renames included, and only
    /// there: an entry enters `open` only under it, so a claim racing a removal of the same
    /// identity either fails or claims the keyspaces before they can be removed.
    claiming: Mutex<()>,
    /// Identities whose keyspaces were removed, keyed by [`dropped_key`], each [`FOR_GOOD`],
    /// never claimed again, or [`RETIRED`], claimed again by an import only.
    dropped: Keyspace,
    stalled: Mutex<f64>,
    /// Held across a budget rotation: two writers over budget at once would both pick the
    /// largest, and the second, finding it emptied, would flush a small memtable instead.
    rotating: Mutex<()>,
    /// Most frozen PK memtables seen engine-wide right after a batch.
    frozen_peak: AtomicUsize,
    /// Every Shard's PK and visibility memtables fjall still holds: the memtable pool's.
    memtables: Memtables,
    /// Every Shard's Operation memtables fjall still holds: the op cache pool's.
    ops_memtables: Memtables,
}

impl Engine {
    /// Opens or creates the shared fjall Database at `directories`. `config` must already be
    /// validated; every Shard opened through this Engine uses it.
    ///
    /// The budgets' gauges are created here, so wrap this call in a
    /// [`crate::telemetry::Telemetry`] scope too.
    pub fn open(directories: &Path, config: EngineConfig) -> Result<Self, LogError> {
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        start_malloc_trimmer(config.memory.engine_budget_bytes);
        // The op cache budget is split between fjall's block cache, one per Database, and the
        // Operation directories' memtables, engine-wide (see `note_batch`).
        let db = Database::builder(directories)
            .cache_size(config.memory.op_cache_bytes / 2)
            // The Canonical log is the authority: catch-up replays what the directories lost.
            .manual_journal_persist(true)
            .worker_threads(config.log.op_directory_worker_threads as usize)
            .open()?;
        let dropped = db.keyspace("dropped", KeyspaceCreateOptions::default)?;
        Ok(Self {
            inner: Arc::new(EngineInner {
                path: directories.to_owned(),
                backlog: Budget::new(
                    config.log.group_commit_max_backlog_batches.into(),
                    ::metrics::gauge!(names::BACKLOG_BATCHES),
                ),
                ingest: Budget::new(
                    config.memory.ingest_bytes,
                    ::metrics::gauge!(POOL_BYTES, "pool" => Pool::Ingest.name()),
                ),
                spare: Arc::new(tokio::sync::Semaphore::new(1)),
                caches: Arc::new(Caches::new(&config)),
                next_cache_tag: AtomicU64::new(0),
                compaction: Arc::new(CompactionPool::new(
                    config.memory.compaction_bytes,
                    ::metrics::gauge!(POOL_BYTES, "pool" => Pool::Compaction.name()),
                )),
                index_build: crate::derived::IndexBuildPool::of(Budget::new(
                    Pool::IndexBuild.budget_bytes(&config),
                    ::metrics::gauge!(POOL_BYTES, "pool" => Pool::IndexBuild.name()),
                )),
                indexing: Cores::new(config.cpu.indexing_cores(), "indexing"),
                searching: Cores::new(config.cpu.searching_cores(), "searching"),
                readers: Readers::new(config.cpu.rerank_readers()),
                trainer: crate::vector::Trainer::default(),
                backlogged: Arc::default(),
                config,
                db,
                open: Mutex::default(),
                claiming: Mutex::default(),
                dropped,
                stalled: Mutex::new(0.0),
                rotating: Mutex::default(),
                frozen_peak: AtomicUsize::new(0),
                memtables: Memtables::default(),
                ops_memtables: Memtables::default(),
            }),
        })
    }

    /// Opens or creates the Shard at `root` (see [`Shard::open`]). One identity can be open
    /// once per Engine: a second open fails with [`LogError::AlreadyOpen`].
    pub fn open_shard(
        &self,
        fs: Arc<dyn Fs>,
        root: &Path,
        identity: ShardIdentity,
        clock: Arc<dyn Clock>,
    ) -> Result<Shard, LogError> {
        Shard::open_in(
            Arc::clone(&self.inner),
            fs,
            root,
            (identity, 0),
            clock,
            false,
        )
    }

    /// [`Self::open_shard`] for a Shard with a Replication group: it takes Batches only as its
    /// group's committed entries ([`Shard::apply_committed`]), and refuses every other append
    /// with [`super::AppendError::Replicated`] (INVARIANTS.md RS1). The first such open of a
    /// Shard marks its manifest, for good, and is refused with [`LogError::NotReplicated`] if
    /// the Shard holds Batches; [`Self::open_shard`] refuses a marked Shard with
    /// [`LogError::Replicated`].
    pub fn open_replicated_shard(
        &self,
        fs: Arc<dyn Fs>,
        root: &Path,
        identity: ShardIdentity,
        clock: Arc<dyn Clock>,
    ) -> Result<Shard, LogError> {
        self.open_replica_generation(fs, root, (identity, 0), clock)
    }

    /// [`Self::open_replicated_shard`] of Replica generation `generation` of `identity`
    /// (INVARIANTS.md RS7): its directory keyspaces are that generation's own, so two
    /// generations of one Shard can be open at once, one installed beside the other. Generation
    /// 0's keyspaces are those every Shard has, so a Shard that never switches generations keeps
    /// them.
    pub fn open_replica_generation(
        &self,
        fs: Arc<dyn Fs>,
        root: &Path,
        (identity, generation): (ShardIdentity, u64),
        clock: Arc<dyn Clock>,
    ) -> Result<Shard, LogError> {
        let at = (identity, generation);
        Shard::open_in(Arc::clone(&self.inner), fs, root, at, clock, true)
    }

    /// Removes Replica generation `generation` of `identity`'s keyspaces, which are not the
    /// selected one's: an import into it that its Replica never selected, or the one its Replica
    /// switched from. Its files are the caller's. Refused with [`LogError::AlreadyOpen`] while
    /// that generation is open; marks nothing.
    pub fn remove_generation(
        &self,
        identity: ShardIdentity,
        generation: u64,
    ) -> Result<(), LogError> {
        let _claiming = self.inner.lock_claiming();
        if self.inner.lock_open().contains_key(&(identity, generation)) {
            return Err(LogError::AlreadyOpen(identity));
        }
        self.inner.delete_generation(identity, generation)
    }

    /// The Replica generations of `identity` whose keyspaces this Engine holds, open or not.
    pub fn generations(&self, identity: ShardIdentity) -> Vec<u64> {
        let name = identity.keyspace_name("ops");
        let named = |held: &str| match held.strip_prefix(&name)? {
            "" => Some(0),
            rest => rest.strip_prefix(".g")?.parse().ok(),
        };
        let names = self.inner.db.list_keyspace_names();
        let mut held: Vec<u64> = names.iter().filter_map(|n| named(n)).collect();
        held.sort_unstable();
        held
    }

    /// `f` of every item, in their order, as one search: under one turn on
    /// `cpu.max_searching_cores`, on this thread and as many rerank readers as are free. The
    /// searches `f` runs (one per Shard of a Collection) take no turn of their own, so a search
    /// holds one turn whatever its Shards. Blocking.
    pub fn search_each<T, R>(&self, items: Vec<T>, f: impl Fn(&T) -> R + Send + Sync) -> Vec<R>
    where
        T: Send + Sync,
        R: Send,
    {
        let _turn = self.inner.searching.turn();
        self.inner.readers.each(items, f)
    }

    /// Removes a closed Shard's `ops`, `pk` and `vis` keyspaces from the Database, for
    /// dropping it; its files are the caller's. It first marks the identity dropped, durably and
    /// for good: opening or importing it again, in this Engine or after a restart, fails with
    /// [`LogError::Dropped`]. Keyspaces already gone are skipped, so a drop interrupted at any
    /// step can call it again. Refused with [`LogError::AlreadyOpen`] while the identity is open
    /// in this Engine, and then nothing is marked.
    pub fn remove_shard_keyspaces(&self, identity: ShardIdentity) -> Result<(), LogError> {
        self.inner.remove_keyspaces(identity, FOR_GOOD)
    }

    /// [`Self::remove_shard_keyspaces`] for a Replica that leaves this Engine and may be copied
    /// back: its mark refuses an open as a drop's does, until an import claims the identity
    /// again ([`Self::import_shard`]) and clears what a removal cut short left. A mark for good
    /// stays so.
    pub fn retire_shard_keyspaces(&self, identity: ShardIdentity) -> Result<(), LogError> {
        self.inner.remove_keyspaces(identity, RETIRED)
    }

    /// Whether `identity` was retired here ([`Self::retire_shard_keyspaces`]) and no import has
    /// claimed it since: what its removal left is not a Shard.
    pub fn retired(&self, identity: ShardIdentity) -> Result<bool, LogError> {
        self.inner.retired(identity)
    }

    /// Lifts the mark of an identity retired here ([`Self::retire_shard_keyspaces`]), so that
    /// a Shard opens empty in its place: what a removal cut short left of its keyspaces is
    /// removed, then the mark, durably. Its files are the caller's, removed first. A mark for
    /// good stays. Refused with [`LogError::AlreadyOpen`] while the identity is open.
    pub fn unretire_shard(&self, identity: ShardIdentity) -> Result<(), LogError> {
        let _claiming = self.inner.lock_claiming();
        if self.inner.is_open(identity) {
            return Err(LogError::AlreadyOpen(identity));
        }
        if self.inner.retired(identity)? {
            self.inner.delete_keyspaces(identity)?;
            self.inner.unretire(identity)?;
        }
        Ok(())
    }

    /// Bytes of every memtable in the Database, active and frozen, open Shards' or not.
    #[doc(hidden)]
    pub fn write_buffer_bytes(&self) -> u64 {
        self.inner.db.write_buffer_size()
    }

    /// Batches that have queued for a group-commit backlog unit so far, every Shard's. For
    /// tests that order the backlog's waiters.
    #[doc(hidden)]
    pub fn backlog_queued(&self) -> u64 {
        self.inner.backlog.queued()
    }

    /// Starts importing the Shard `manifest` names at `root`, from a [`super::ShardExport`] of
    /// another Engine's Replica of it (clustering design 8.1): see [`ShardImport`].
    pub fn import_shard(
        &self,
        fs: Arc<dyn Fs>,
        root: &Path,
        manifest: Manifest,
        through: u64,
    ) -> Result<ShardImport, LogError> {
        self.import_generation(fs, root, manifest, through, 0)
    }

    /// [`Self::import_shard`] into Replica generation `generation`, whose keyspaces are its own
    /// ([`Self::open_replica_generation`]).
    pub fn import_generation(
        &self,
        fs: Arc<dyn Fs>,
        root: &Path,
        manifest: Manifest,
        through: u64,
        generation: u64,
    ) -> Result<ShardImport, LogError> {
        let engine = Arc::clone(&self.inner);
        ShardImport::begin(engine, fs, root, (manifest, through), generation)
    }

    /// Clears what an import into `root` that did not finish left there ([`ShardImport`]): the
    /// identity's keyspaces, every file under `root`, then the marker, so a Shard opens there
    /// empty. Nothing if no import is marked there. Refused while the identity is open.
    pub fn abandon_import(
        &self,
        fs: Arc<dyn Fs>,
        root: &Path,
        identity: ShardIdentity,
    ) -> Result<(), LogError> {
        super::shard_copy::abandon(Arc::clone(&self.inner), fs, root, (identity, 0))
    }

    /// Undoes an import into `root` that finished, whose Shard its caller refuses once opened and
    /// closed again (a Shard snapshot that does not open at its Replication checkpoint): marked
    /// an import that did not finish, then abandoned ([`Self::abandon_import`]), so nothing of it
    /// opens and a Shard opens there empty. Refused while the identity is open.
    pub fn reject_import(
        &self,
        fs: Arc<dyn Fs>,
        root: &Path,
        identity: ShardIdentity,
    ) -> Result<(), LogError> {
        super::shard_copy::reject(Arc::clone(&self.inner), fs, root, (identity, 0))
    }
}

/// The `dropped` keyspace's mark of an identity a drop removed: never claimed again.
const FOR_GOOD: &[u8] = &[];
/// The mark of an identity a retire removed: claimed again by an import only.
const RETIRED: &[u8] = &[1];

/// `identity`'s key in the Engine's `dropped` keyspace: 28 bytes, big-endian.
fn dropped_key(identity: ShardIdentity) -> Vec<u8> {
    let ShardIdentity {
        tenant_id,
        collection_id,
        shard_id,
    } = identity;
    [
        &tenant_id.to_be_bytes()[..],
        &collection_id.to_be_bytes(),
        &shard_id.to_be_bytes(),
    ]
    .concat()
}

/// How often the process's free glibc heap is handed back to the kernel by default
/// (INVARIANTS P6).
#[cfg(any(all(target_os = "linux", target_env = "gnu"), test))]
const MALLOC_TRIM_EVERY: std::time::Duration = std::time::Duration::from_secs(10);

/// Starts, once per process, a thread `thoth-trim` that calls `malloc_trim(0)` every
/// [`MALLOC_TRIM_EVERY`]. glibc returns an arena's free memory to the kernel only from its top,
/// so memory freed below a live chunk stays resident: on the 3M soak ~0.6 GB of the arenas was
/// free, mostly in 64 KiB-5 MiB chunks, against ~0.4 GB in use (thoth-ng-by8).
///
/// It also pins glibc's mmap and trim thresholds. Left dynamic, each freed mapping of up to
/// 32 MiB raises them to its size and twice that, and `malloc_trim` never trims a thread arena's
/// top: every arena whose top a big buffer once reached kept up to 32-64 MiB resident and free
/// (thoth-ng-165: with Projection chunk merges' 8-16 MiB columns, a 4-Shard 10M soak peaked at
/// 1,532 MB; pinned, 774 MB). Pinned, a chunk of 1 MiB or more is mapped and unmapped when
/// freed, and an arena trims its top past 2 MiB.
///
/// For A/B soaks (thoth-ng-m5g), `THOTH_M_MMAP_THRESHOLD` and `THOTH_M_TRIM_THRESHOLD`, read
/// once here, override either pin in bytes; `0` skips that mallopt call. Setting either one
/// still turns off both dynamic thresholds (glibc), so only both `0` is glibc's default.
/// A tick trims only when the resident size is above `budget`, the first Engine's
/// `memory.engine_budget_bytes`, and counts a skipped one in `thoth_malloc_trim_skipped_total`:
/// on a 10M droplet each trim stalled allocating threads 210-530 ms, about 12 ms of search p99
/// at 300 users, for 4% of resident (thoth-ng-hgf0).
///
/// Likewise (thoth-ng-hgf0) `THOTH_MALLOC_TRIM_EVERY` overrides the interval (humantime, e.g.
/// `30s`; `0` starts no thread, the pins still apply) and `THOTH_MALLOC_TRIM_ABOVE` (bytes or a
/// binary unit, e.g. `8Gi`; `0` trims every tick) the floor. The effective settings are logged
/// once at INFO.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn start_malloc_trimmer(budget: u64) {
    static STARTED: std::sync::Once = std::sync::Once::new();
    STARTED.call_once(|| {
        let mut pins = [0; 2];
        for ((param, var, pinned), pin) in [
            (libc::M_MMAP_THRESHOLD, "THOTH_M_MMAP_THRESHOLD", 1 << 20),
            (libc::M_TRIM_THRESHOLD, "THOTH_M_TRIM_THRESHOLD", 2 << 20),
        ]
        .into_iter()
        .zip(&mut pins)
        {
            let bytes = std::env::var(var).map_or(pinned, |v| {
                v.parse()
                    .unwrap_or_else(|_| panic!("{var}={v}: not a byte count"))
            });
            if bytes > 0 {
                // SAFETY: mallopt only changes glibc's allocation policy; it is thread-safe.
                unsafe { libc::mallopt(param, bytes) };
            }
            *pin = bytes;
        }
        let (every, above) = malloc_trim_settings(
            std::env::var("THOTH_MALLOC_TRIM_EVERY").ok().as_deref(),
            std::env::var("THOTH_MALLOC_TRIM_ABOVE").ok().as_deref(),
            budget,
        );
        tracing::info!(
            every = ?every,
            above_bytes = ?above,
            m_mmap_threshold = pins[0],
            m_trim_threshold = pins[1],
            "malloc trimmer"
        );
        let Some(every) = every else { return };
        std::thread::Builder::new()
            .name("thoth-trim".into())
            .spawn(move || loop {
                std::thread::sleep(every);
                let resident = resident_bytes();
                if resident <= above as i64 {
                    ::metrics::counter!(names::MALLOC_TRIM_SKIPPED).increment(1);
                    continue;
                }
                let (wall, cpu) = (Instant::now(), crate::readers::thread_cpu_ns());
                // SAFETY: malloc_trim only releases free pages of glibc's arenas.
                unsafe { libc::malloc_trim(0) };
                let took = wall.elapsed();
                ::metrics::counter!(names::MALLOC_TRIM_MICROS).increment(took.as_micros() as u64);
                // A trim locks each arena while it walks it (thoth-ng-hgf0): a slow one may
                // stall every thread allocating meanwhile.
                if took >= SLOW_MALLOC_TRIM {
                    tracing::warn!(
                        wall_ms = took.as_millis() as u64,
                        cpu_ms = crate::readers::thread_cpu_ns().saturating_sub(cpu) / 1_000_000,
                        resident_drop_mb = (resident - resident_bytes()) >> 20,
                        "slow malloc_trim"
                    );
                }
            })
            .expect("spawn the malloc trimmer");
    });
}

/// The trimmer's interval (`None`: no trimmer) and resident floor in bytes, from the values of
/// `THOTH_MALLOC_TRIM_EVERY` and `THOTH_MALLOC_TRIM_ABOVE`, the floor `budget` when unset.
/// Panics on a value that does not parse.
#[cfg(any(all(target_os = "linux", target_env = "gnu"), test))]
fn malloc_trim_settings(
    every: Option<&str>,
    above: Option<&str>,
    budget: u64,
) -> (Option<std::time::Duration>, u64) {
    let every = every.map_or(MALLOC_TRIM_EVERY, |v| {
        humantime_serde::re::humantime::parse_duration(v)
            .unwrap_or_else(|e| panic!("THOTH_MALLOC_TRIM_EVERY={v}: {e}"))
    });
    let above = above.map_or(budget, |v| {
        crate::config::byte_size::parse(v)
            .unwrap_or_else(|e| panic!("THOTH_MALLOC_TRIM_ABOVE={v}: {e}"))
    });
    ((!every.is_zero()).then_some(every), above)
}

/// A `malloc_trim` this slow or slower is logged.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
const SLOW_MALLOC_TRIM: std::time::Duration = std::time::Duration::from_millis(100);

/// The process's resident bytes (`/proc/self/statm`, no mmap lock taken), 0 if unreadable.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn resident_bytes() -> i64 {
    let pages = std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|s| s.split_whitespace().nth(1)?.parse::<i64>().ok());
    // SAFETY: sysconf only reads a system constant.
    pages.unwrap_or(0) * unsafe { libc::sysconf(libc::_SC_PAGESIZE) }
}

/// Registers an open Shard's keyspaces with its Engine; dropping it unregisters them.
pub(crate) struct Slot {
    pub engine: Arc<EngineInner>,
    pub identity: ShardIdentity,
    /// The Replica generation whose keyspaces these are.
    pub generation: u64,
    pub keyspaces: Keyspaces,
    /// Leads the Shard's keys in the Engine's caches.
    pub cache_tag: u64,
    /// Run once the identity is released, in order (`Shard::on_close`).
    pub on_close: Mutex<Vec<Box<dyn FnOnce() + Send>>>,
}

impl Slot {
    /// Whether another Replica generation of its identity is open in its Engine.
    pub fn others_open(&self) -> bool {
        let open = self.engine.lock_open();
        let other = |&(identity, generation): &(ShardIdentity, u64)| {
            identity == self.identity && generation != self.generation
        };
        open.keys().any(other)
    }
}

impl Drop for Slot {
    /// The budgets count only open Shards, so a closing Shard's memtables are rotated to flush:
    /// otherwise they would stay resident, uncounted. Errors leave them to fjall's own limits.
    /// Its cache entries go too: no reader can reach them again, as its tag is never reused.
    fn drop(&mut self) {
        self.engine.caches.release(self.cache_tag);
        (self.engine.caches)
            .release_codebooks(self.identity.tenant_id, self.identity.collection_id);
        (self.engine.lock_open()).remove(&(self.identity, self.generation));
        let _ = self.keyspaces.pk.rotate_memtable();
        let _ = self.keyspaces.ops.rotate_memtable();
        let _ = self.keyspaces.vis.rotate_memtable();
        let hooks = std::mem::take(self.on_close.get_mut().unwrap_or_else(|p| p.into_inner()));
        for hook in hooks {
            hook();
        }
    }
}

/// `identity`'s keyspace of `directory` in Replica generation `generation`: generation 0's is
/// [`ShardIdentity::keyspace_name`], every Shard's that never switched generations.
fn keyspace_of(identity: ShardIdentity, generation: u64, directory: &str) -> String {
    match generation {
        0 => identity.keyspace_name(directory),
        g => format!("{}.g{g}", identity.keyspace_name(directory)),
    }
}

impl EngineInner {
    fn lock_open(&self) -> std::sync::MutexGuard<'_, HashMap<(ShardIdentity, u64), Keyspaces>> {
        self.open.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn lock_claiming(&self) -> std::sync::MutexGuard<'_, ()> {
        self.claiming.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Whether any Replica generation of `identity` is open.
    fn is_open(&self, identity: ShardIdentity) -> bool {
        self.lock_open().keys().any(|(i, _)| *i == identity)
    }

    /// Removes the keyspace `name` if it exists.
    fn delete_keyspace(&self, name: &str) -> Result<(), LogError> {
        if self.db.keyspace_exists(name) {
            let handle = self.db.keyspace(name, KeyspaceCreateOptions::default)?;
            self.db.delete_keyspace(handle)?;
        }
        Ok(())
    }

    /// Removes `identity`'s keyspaces, every Replica generation's; those already gone are
    /// skipped.
    fn delete_keyspaces(&self, identity: ShardIdentity) -> Result<(), LogError> {
        for directory in ["ops", "pk", "vis"] {
            let name = identity.keyspace_name(directory);
            let generation = format!("{name}.g");
            for held in self.db.list_keyspace_names() {
                if *held == *name || held.starts_with(&generation) {
                    self.delete_keyspace(&held)?;
                }
            }
        }
        Ok(())
    }

    /// Removes the keyspaces of `identity`'s Replica generation `generation`; those already gone
    /// are skipped.
    fn delete_generation(&self, identity: ShardIdentity, generation: u64) -> Result<(), LogError> {
        for directory in ["ops", "pk", "vis"] {
            self.delete_keyspace(&keyspace_of(identity, generation, directory))?;
        }
        Ok(())
    }

    /// Marks `identity` removed with `mark`, durably, unless it is marked for good already,
    /// then removes its keyspaces; refused while it is open.
    fn remove_keyspaces(&self, identity: ShardIdentity, mark: &[u8]) -> Result<(), LogError> {
        // Held throughout, so a `register` cannot claim the identity between check and removal.
        let _claiming = self.lock_claiming();
        if self.is_open(identity) {
            return Err(LogError::AlreadyOpen(identity));
        }
        let key = dropped_key(identity);
        if mark == FOR_GOOD || self.dropped.get(&key)?.is_none() {
            self.dropped.insert(key, mark)?;
            // The journal is persisted by hand (`manual_journal_persist`): the mark must be on
            // disk before any keyspace goes, or a crash between could let the identity open empty.
            self.db.persist(PersistMode::SyncAll)?;
            // Flushed to a table, so its memtable does not pin old journals.
            let _ = self.dropped.rotate_memtable();
        }
        self.delete_keyspaces(identity)
    }

    /// Whether `identity` is marked [`RETIRED`].
    pub fn retired(&self, identity: ShardIdentity) -> Result<bool, LogError> {
        let mark = self.dropped.get(dropped_key(identity))?;
        Ok(mark.is_some_and(|m| *m == *RETIRED))
    }

    /// Lifts `identity`'s [`RETIRED`] mark, durably: for an import, once the Shard directory's
    /// marker refuses an open in its place. A mark for good stays.
    pub fn unretire(&self, identity: ShardIdentity) -> Result<(), LogError> {
        if self.retired(identity)? {
            self.dropped.remove(dropped_key(identity))?;
            self.db.persist(PersistMode::SyncAll)?;
        }
        Ok(())
    }

    /// Creates or opens the keyspaces of `identity`'s Replica generation `generation` and claims
    /// them for one Shard.
    pub fn register(self: &Arc<Self>, at: (ShardIdentity, u64)) -> Result<Slot, LogError> {
        self.claim(at, false)
    }

    /// [`Self::register`], first removing the generation's keyspaces if `clear`: an import
    /// starts over on what an interrupted one or a retired Replica left, in keyspaces created
    /// empty, and claims a [`RETIRED`] identity, which nothing else claims.
    pub fn claim(
        self: &Arc<Self>,
        (identity, generation): (ShardIdentity, u64),
        clear: bool,
    ) -> Result<Slot, LogError> {
        // Taken before the keyspaces are opened: `remove_shard_keyspaces` holds it too, so an
        // open racing a drop either fails or claims the keyspaces before they can be removed.
        let _claiming = self.lock_claiming();
        let mark = self.dropped.get(dropped_key(identity))?;
        if mark.is_some_and(|m| !(clear && *m == *RETIRED)) {
            return Err(LogError::Dropped(identity));
        }
        if self.lock_open().contains_key(&(identity, generation)) {
            return Err(LogError::AlreadyOpen(identity));
        }
        if clear {
            self.delete_generation(identity, generation)?;
        }
        let ops_memtable = self.config.memory.op_cache_bytes / 2;
        let pk_memtable = self.config.memory.memtable_bytes;
        // Point gets on present keys (rewrites, merges) would otherwise load a table's whole
        // filter and index block past L0/L1 through the small fjall cache: ~3.5k gets/s at
        // 10M keys, against ~130k/s with partitions (thoth-ng-mj8). Fixed at keyspace creation.
        let point_gets = || {
            KeyspaceCreateOptions::default()
                .max_memtable_size(pk_memtable)
                .filter_block_partitioning_policy(PartitioningPolicy::all(true))
                .index_block_partitioning_policy(PartitioningPolicy::all(true))
        };
        let name = |directory| keyspace_of(identity, generation, directory);
        let keyspaces = Keyspaces {
            ops: self.db.keyspace(&name("ops"), || {
                KeyspaceCreateOptions::default().max_memtable_size(ops_memtable)
            })?,
            pk: self.db.keyspace(&name("pk"), point_gets)?,
            vis: self.db.keyspace(&name("vis"), point_gets)?,
        };
        self.lock_open()
            .insert((identity, generation), keyspaces.clone());
        Ok(Slot {
            engine: Arc::clone(self),
            identity,
            generation,
            keyspaces,
            // Relaxed: the tag need only be unique, which the read-modify-write guarantees.
            cache_tag: self.next_cache_tag.fetch_add(1, Ordering::Relaxed),
            on_close: Mutex::default(),
        })
    }

    /// The open Shards' keyspaces, cloned so that no fjall call runs under the lock.
    fn open_keyspaces(&self) -> Vec<Keyspaces> {
        self.lock_open().values().cloned().collect()
    }

    fn frozen_pk_memtables(&self) -> usize {
        self.open_keyspaces()
            .iter()
            .map(|k| k.pk.sealed_memtable_count())
            .sum()
    }

    /// The last-resort valve, before every fjall batch (commits, catch-up and sweeps): waits
    /// while more frozen PK memtables, summed over every Shard, queue for flush than
    /// `pk_directory.memtable_queue_depth`, counting the wait in [`Self::stall_seconds`].
    ///
    /// Fail-stop: a poisoned Database never flushes again (fjall poisons it when a flush or
    /// compaction worker fails), so each poll probes it and returns its error instead.
    pub fn wait_for_room(&self) -> Result<(), LogError> {
        let depth = self.config.pk_directory.memtable_queue_depth as usize;
        let started = Instant::now();
        let mut waited = false;
        let mut result = Ok(());
        while self.frozen_pk_memtables() > depth {
            waited = true;
            // `persist` checks the poison flag first; Buffer only hands the journal to the OS.
            if let Err(error) = self.db.persist(PersistMode::Buffer) {
                result = Err(error.into());
                break;
            }
            std::thread::sleep(self.config.pk_directory.stall_poll_interval);
        }
        if waited {
            *self.stalled.lock().unwrap_or_else(|p| p.into_inner()) +=
                started.elapsed().as_secs_f64();
            tracing::warn!(
                seconds = started.elapsed().as_secs_f64(),
                "PK directory write stall: flushes are behind"
            );
        }
        result
    }

    /// After every fjall batch: keeps the active memtables' heap, summed over every Shard,
    /// within `memory.memtable_bytes` (PK) and half of `memory.op_cache_bytes` (Operation) by
    /// rotating the largest, and records the frozen PK memtables. fjall rotates one keyspace at
    /// its own budget, but its Database-wide write buffer cap is not enforced in 3.1.13.
    pub fn note_batch(&self) {
        let open = self.open_keyspaces();
        // Before rotating: a memtable fjall rotated after this batch held only its writes.
        (self.memtables).track(open.iter().flat_map(|k| [&k.pk, &k.vis]));
        (self.ops_memtables).track(open.iter().map(|k| &k.ops));
        let pk: Vec<_> = open.iter().map(|k| &k.pk).collect();
        let ops: Vec<_> = open.iter().map(|k| &k.ops).collect();
        // The visibility copies are PK directories too: one budget for both.
        let directories: Vec<_> = open.iter().flat_map(|k| [&k.pk, &k.vis]).collect();
        let _rotating = self.rotating.lock().unwrap_or_else(|p| p.into_inner());
        rotate_over_budget(&directories, self.config.memory.memtable_bytes);
        rotate_over_budget(&ops, self.config.memory.op_cache_bytes / 2);
        let frozen = pk.iter().map(|k| k.sealed_memtable_count()).sum();
        // Relaxed: a statistic, orders nothing.
        self.frozen_peak.fetch_max(frozen, Ordering::Relaxed);
    }

    pub fn frozen_peak(&self) -> usize {
        self.frozen_peak.load(Ordering::Relaxed)
    }

    /// Total seconds any Shard's writer spent in [`Self::wait_for_room`].
    pub fn stall_seconds(&self) -> f64 {
        *self.stalled.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The heap of every PK and visibility memtable fjall still holds, active, frozen or
    /// flushed but kept.
    pub fn memtable_bytes(&self) -> u64 {
        self.memtables.heap_bytes()
    }

    /// Whether fjall holds a PK or visibility memtable that is no longer active: frozen, or
    /// flushed and kept until its next rotation (P4).
    pub fn holds_inactive_memtables(&self) -> bool {
        let active: u64 = (self.open_keyspaces().iter())
            .flat_map(|k| [&k.pk, &k.vis])
            .map(|k| memtable_heap(&k.tree.active_memtable()))
            .sum();
        self.memtables.heap_bytes() > active
    }

    /// The op cache pool: fjall's block cache and the heap of every Operation memtable fjall
    /// still holds, active, frozen or flushed but kept.
    pub fn op_cache_bytes(&self) -> u64 {
        self.db.cache_size() + self.ops_memtables.heap_bytes()
    }
}

/// Rotates the largest active memtable until their heap fits `budget`.
fn rotate_over_budget(keyspaces: &[&Keyspace], budget: u64) {
    // One reading per pass decides both "over budget" and "which": fjall also rotates a
    // keyspace at its own limit, so a second reading could find the largest already emptied
    // and rotate a small memtable instead.
    loop {
        let sizes: Vec<u64> = keyspaces
            .iter()
            .map(|k| memtable_heap(&k.tree.active_memtable()))
            .collect();
        if sizes.iter().sum::<u64>() <= budget {
            break;
        }
        let (largest, _) = keyspaces
            .iter()
            .zip(&sizes)
            .max_by_key(|(_, &size)| size)
            .expect("non-empty");
        match largest.rotate_memtable() {
            Ok(true) => {}
            // Nothing to rotate (raced a flush) or fjall failed: the next batch retries, and
            // fjall's own per-keyspace limit still holds.
            Ok(false) => break,
            Err(error) => {
                tracing::warn!(%error, "memtable rotation failed");
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::time::Duration;

    fn chmod_dirs(dir: &Path, mode: u32) {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                chmod_dirs(&entry.path(), mode);
            }
        }
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    #[test]
    fn malloc_trim_settings_default_to_every_10s_above_the_budget() {
        assert_eq!(
            malloc_trim_settings(None, None, 16 << 30),
            (Some(Duration::from_secs(10)), 16 << 30)
        );
    }

    #[test]
    fn malloc_trim_settings_parse_an_interval_and_a_floor() {
        assert_eq!(
            malloc_trim_settings(Some("30s"), Some("8Gi"), 16 << 30),
            (Some(Duration::from_secs(30)), 8 << 30)
        );
        assert_eq!(
            malloc_trim_settings(Some("1m 30s"), Some("123456"), 16 << 30),
            (Some(Duration::from_secs(90)), 123_456)
        );
        assert_eq!(
            malloc_trim_settings(None, Some("0"), 16 << 30),
            (Some(Duration::from_secs(10)), 0)
        );
    }

    #[test]
    fn a_zero_malloc_trim_interval_turns_the_trimmer_off() {
        assert_eq!(
            malloc_trim_settings(Some("0"), None, 1 << 30),
            (None, 1 << 30)
        );
        assert_eq!(
            malloc_trim_settings(Some("0s"), Some("2Gi"), 1 << 30),
            (None, 2 << 30)
        );
    }

    #[test]
    #[should_panic(expected = "THOTH_MALLOC_TRIM_EVERY=soon")]
    fn an_unparsable_malloc_trim_interval_panics() {
        malloc_trim_settings(Some("soon"), None, 1 << 30);
    }

    #[test]
    #[should_panic(expected = "THOTH_MALLOC_TRIM_ABOVE=8G")]
    fn an_unparsable_malloc_trim_floor_panics() {
        malloc_trim_settings(None, Some("8G"), 1 << 30);
    }

    fn identity(shard_id: u32) -> ShardIdentity {
        ShardIdentity {
            tenant_id: 1,
            collection_id: 2,
            shard_id,
        }
    }

    /// Two writers over budget at once must not both rotate: the second would find the first's
    /// Shard emptied and flush the other Shard's small tail instead (thoth-ng-4k9).
    #[test]
    fn concurrent_over_budget_batches_rotate_only_the_largest_memtable() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = EngineConfig::default();
        config.memory.memtable_bytes = 16 * 1024;
        config.validate().unwrap();
        let engine = Engine::open(dir.path(), config).unwrap();
        let (big, small) = (
            engine.inner.register((identity(1), 0)).unwrap(),
            engine.inner.register((identity(2), 0)).unwrap(),
        );
        small.keyspaces.pk.insert("tail", [0u8; 256]).unwrap();
        let stop = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|s| {
            let hammer = s.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    engine.inner.note_batch();
                }
            });
            for _ in 0..400 {
                big.keyspaces.pk.insert("k", vec![0u8; 20 * 1024]).unwrap();
                engine.inner.note_batch();
                if small.keyspaces.pk.sealed_memtable_count() > 0 {
                    break;
                }
            }
            stop.store(true, Ordering::Relaxed);
            hammer.join().unwrap();
        });
        assert_eq!(small.keyspaces.pk.sealed_memtable_count(), 0);
    }

    /// A search of several Shards holds one turn: with one searching core and one reader, a
    /// Shard search inside takes no turn and waits for none, wherever it runs, and concurrent
    /// searches whose Shard searches fan out on the readers again all finish.
    #[test]
    fn a_search_of_several_shards_holds_one_turn_and_nested_fan_outs_finish() {
        use crate::telemetry::{Telemetry, SEARCH_TURN_WAIT_SECONDS};
        let dir = tempfile::tempdir().unwrap();
        let mut config = EngineConfig::default();
        config.cpu.max_searching_cores = 1;
        config.cpu.rerank_readers = 1;
        config.validate().unwrap();
        let telemetry = Telemetry::new();
        let engine = telemetry
            .in_scope(|| Engine::open(dir.path(), config))
            .unwrap();
        let search = |shards: u32| {
            engine.search_each((0..shards).collect(), |&i| {
                let searching = &engine.inner.searching;
                assert!(searching.try_take().is_none(), "the search's turn holds it");
                drop(searching.turn()); // would wait forever if it took the core
                let fanned = engine.inner.readers.map((0..8u32).collect(), |&j| {
                    std::thread::sleep(Duration::from_micros(200));
                    j
                });
                i * 100 + fanned.iter().sum::<u32>()
            })
        };
        assert_eq!(search(4), [28, 128, 228, 328], "in the items' order");
        assert_eq!(search(1), [28]);
        std::thread::scope(|s| {
            for _ in 0..8 {
                s.spawn(|| assert_eq!(search(4), [28, 128, 228, 328]));
            }
        });
        let waits = (telemetry.snapshot())
            .histogram(SEARCH_TURN_WAIT_SECONDS, &[])
            .unwrap();
        assert_eq!(waits.count, 10, "one turn per search");
    }

    #[test]
    fn cache_tags_are_never_reused() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(dir.path(), EngineConfig::default()).unwrap();
        let mut tags = std::collections::HashSet::new();
        for id in [1, 2, 1, 1, 2] {
            let slot = engine.inner.register((identity(id), 0)).unwrap();
            assert!(tags.insert(slot.cache_tag), "tag {} reused", slot.cache_tag);
        }
    }

    /// The op cache pool charges every Operation memtable, the active one and one flushed but
    /// kept; before thoth-ng-8l6b its gauge was never set and the memtable pool left the active
    /// one out.
    #[test]
    fn every_operation_memtable_is_charged_to_the_op_cache_pool() {
        use crate::telemetry::Telemetry;
        use thoth_format::{PayloadEncoding, Put, RecordBody};
        let dir = tempfile::tempdir().unwrap();
        let telemetry = Telemetry::new();
        let engine = telemetry
            .in_scope(|| Engine::open(&dir.path().join("dirs"), EngineConfig::default()))
            .unwrap();
        let clock = Arc::new(crate::clock::ManualClock::new(1_700_000_000_000));
        let shard = telemetry
            .in_scope(|| {
                let fs = Arc::new(crate::fs::RealFs);
                engine.open_shard(fs, &dir.path().join("s"), identity(1), clock)
            })
            .unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let append = |i: usize| {
            let put = RecordBody::Put(Put {
                pk: format!("k{i}").into_bytes(),
                vectors: vec![],
                payload_encoding: PayloadEncoding::Cbor,
                payload: thoth_format::encode_payload(&[]),
            });
            let op = format!("op-{i}-{}", "o".repeat(32)).into_bytes();
            runtime.block_on(shard.append_batch(op, vec![put])).unwrap();
        };
        let op_cache = || telemetry.snapshot().pool_bytes(Pool::OpCache).unwrap_or(0);
        for i in 0..200 {
            append(i);
        }
        let ops = engine.inner.open_keyspaces()[0].ops.clone();
        let full = ops.tree.active_memtable();
        assert!(full.len() >= 200, "{} Operation entries", full.len());
        assert!(op_cache() >= memtable_heap(&full), "the active one");

        ops.rotate_memtable().unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while ops.sealed_memtable_count() > 0 {
            assert!(Instant::now() < deadline, "no flush");
            std::thread::sleep(Duration::from_millis(1));
        }
        append(200);
        let active = memtable_heap(&ops.tree.active_memtable());
        assert!(
            op_cache() >= memtable_heap(&full) + active,
            "the active one and the one flushed but kept"
        );
    }

    /// A Replica generation of a Shard that closes while a later one is open leaves the Shard's
    /// gauges, which that one sets now, as they are; the last to close zeroes them
    /// (INVARIANTS.md RS7).
    #[test]
    fn a_replica_generation_closed_beside_a_later_one_leaves_the_shard_s_gauges_to_it() {
        use crate::telemetry::Telemetry;
        let dir = tempfile::tempdir().unwrap();
        let telemetry = Telemetry::new();
        let engine = telemetry
            .in_scope(|| Engine::open(&dir.path().join("dirs"), EngineConfig::default()))
            .unwrap();
        let clock = Arc::new(crate::clock::ManualClock::new(1_700_000_000_000));
        let open = |generation: u64, root: &str| {
            let (fs, root) = (Arc::new(crate::fs::RealFs), dir.path().join(root));
            let at = (identity(1), generation);
            let opened = || engine.open_replica_generation(fs, &root, at, clock.clone());
            telemetry.in_scope(opened).unwrap()
        };
        let (switched_from, installed) = (open(0, "s"), open(1, "s/gen-1"));
        let label = identity(1).label();
        let segments = || {
            let snapshot = telemetry.snapshot();
            snapshot.gauge("thoth_segments", &[("shard", &label)])
        };
        telemetry.in_scope(|| crate::derived::shard_gauges(&identity(1))[2].set(3.0));
        telemetry.in_scope(|| drop(switched_from));
        assert_eq!(segments(), Some(3.0));
        telemetry.in_scope(|| drop(installed));
        assert_eq!(segments(), Some(0.0));
    }

    #[test]
    fn a_late_read_through_a_closed_shards_state_is_released_with_it() {
        use crate::telemetry::Telemetry;
        use thoth_format::{DocKey, PayloadEncoding, Put, RecordBody};
        let dir = tempfile::tempdir().unwrap();
        let mut config = EngineConfig::default();
        config.pack.block_target_min_bytes = 512;
        config.pack.block_target_max_bytes = 2048;
        config.log.seal_size_bytes = 4096;
        config.compaction.small_pack_max_bytes = 4096;
        config.validate().unwrap();
        let telemetry = Telemetry::new();
        let engine = telemetry.in_scope(|| Engine::open(&dir.path().join("dirs"), config));
        let engine = engine.unwrap();
        let clock = Arc::new(crate::clock::ManualClock::new(1_700_000_000_000));
        let id = identity(1);
        let shard = engine
            .open_shard(
                Arc::new(crate::fs::RealFs),
                &dir.path().join("s"),
                id,
                clock,
            )
            .unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let payload = thoth_format::encode_payload(&[(0, ciborium::Value::Bytes(vec![7; 5000]))]);
        let put = RecordBody::Put(Put {
            pk: b"k".to_vec(),
            vectors: vec![],
            payload_encoding: PayloadEncoding::Cbor,
            payload: payload.clone(),
        });
        let ack = runtime
            .block_on(shard.append_batch(b"op".to_vec(), vec![put]))
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while shard.packs().is_empty() {
            assert!(Instant::now() < deadline, "no seal");
            std::thread::sleep(Duration::from_millis(1));
        }
        let doc_key = DocKey {
            origin_shard_id: id.shard_id,
            put_seq: ack.first_seq + 1,
        };
        let cached = || {
            let snap = telemetry.snapshot();
            snap.pool_bytes(Pool::BlockCache).unwrap()
                + snap.pool_bytes(Pool::BlockDirCache).unwrap()
        };
        // A compactor or Deriver may hold the Shard's state past its close and still read.
        let shared = Arc::clone(&shard.shared);
        assert_eq!(shard.get(b"k").unwrap().unwrap().payload, payload);
        assert!(cached() > 0);
        drop(shard);
        assert_eq!(
            cached(),
            0,
            "the close kept its entries: the state is still alive"
        );
        assert_eq!(shared.read_revision(doc_key).unwrap().payload, payload);
        assert!(
            cached() > 0,
            "the late read cached under the closed Shard's tag"
        );
        drop(shared);
        assert_eq!(
            cached(),
            0,
            "entries under a dead tag outlive the Shard's state"
        );
    }

    #[test]
    fn the_valve_fails_instead_of_waiting_on_a_poisoned_database() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("directories");
        let mut config = EngineConfig::default();
        config.pk_directory.memtable_queue_depth = 1;
        config.validate().unwrap();
        let engine = Engine::open(&path, config).unwrap();
        let slots: Vec<_> = (1..=2)
            .map(|id| engine.inner.register((identity(id), 0)).unwrap())
            .collect();
        for slot in &slots {
            slot.keyspaces.pk.insert("k", "v").unwrap();
        }
        chmod_dirs(&path, 0o555);
        if std::fs::write(path.join("probe"), b"").is_ok() {
            chmod_dirs(&path, 0o755);
            eprintln!("skipped: this process writes to read-only directories");
            return;
        }
        // Two frozen memtables, over the queue depth of 1, that can never flush: the first
        // flush fails to create its table, and the worker's failure poisons the Database.
        for slot in &slots {
            assert!(slot.keyspaces.pk.rotate_memtable().unwrap());
        }
        let inner = Arc::clone(&engine.inner);
        let valve = std::thread::spawn(move || inner.wait_for_room());
        let deadline = Instant::now() + Duration::from_secs(5);
        while !valve.is_finished() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        let finished = valve.is_finished();
        chmod_dirs(&path, 0o755);
        assert!(finished, "the valve waits forever on a poisoned Database");
        match valve.join().unwrap() {
            Err(LogError::OpDirectory(fjall::Error::Poisoned)) => {}
            other => panic!("expected a poisoned Database error, got {other:?}"),
        }
    }
}
