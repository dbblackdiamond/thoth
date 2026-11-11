//! The Engine's Codebook trainer (ADR 0015). A vector definition on the Shards of one
//! Collection open in an Engine is one [`Group`]: one Codebook version, trained from a sample
//! drawn across those Shards and installed in each of their manifests, one training at a time.
//! A background thread runs [`Group::maintain`] for every group each `vector.trainer_interval`:
//! it first installs the newest version any of the Shards holds in those behind it (so a
//! crash part-way through an install converges on the next pass), then trains when no
//! Codebook is installed yet, one was lost, the list-count schedule wants more lists, or new
//! vectors drifted from the installed Codebook's held-out baselines.
//!
//! The seam for a catalog: a Codebook is the Collection's, its file the same bytes in every
//! Shard, so another node could install a version this one trained by `install`; which node
//! trains, and how versions are agreed across nodes, waits for a catalog.
use super::{
    kmeans, rowset_entries, sample_size, scheduled_lists, Definition, Sample, VectorError,
};
use crate::config::VectorConfig;
use crate::log::{SearchView, Shared};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;
use thoth_format::Codebook;

/// New vectors' mean squared errors over the installed Codebook's held-out baselines, the
/// larger of coarse (to the list's centroid) and code (to the decoded code); 0 until
/// `vector.drift_min_vectors` new vectors were built against it (gauge, per `collection` and
/// `definition`).
pub const DRIFT: &str = "thoth_vector_codebook_drift";

/// Why a Codebook was trained.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    /// None was installed yet, and the Shards hold at least `vector.training_sample_vectors`
    /// entries (or Pack records, before any Segment).
    First,
    /// A Shard's installed Codebook is lost or unreadable.
    Lost,
    /// The list-count schedule wants more lists for the largest Shard's entries (ADR-0011).
    Schedule,
    /// New vectors drifted past `vector.drift_retrain_ratio` (ADR 0015).
    Drift,
}

/// What one [`Group::maintain`] pass did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Maintained {
    /// Nothing was due.
    Idle,
    /// Installed `version`, which another Shard of the Collection holds, in `shards` Shards
    /// that held an older one or none.
    Converged { version: u64, shards: usize },
    /// Trained `version` and installed it in `shards` Shards.
    Trained {
        version: u64,
        reason: Reason,
        shards: usize,
    },
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// `(tenant, Collection, definition)`.
type Key = (u64, u128, u64);
type Groups = Arc<Mutex<HashMap<Key, Arc<Group>>>>;

/// The Engine's groups, and its background thread once one is wanted.
#[derive(Default)]
pub(crate) struct Trainer {
    groups: Groups,
    /// Dropped with the Engine, which stops the thread at its next wait.
    stop: Mutex<Option<mpsc::Sender<()>>>,
}

impl Trainer {
    /// The group of `key`, created with its drift gauge (bound to the recorder in scope), and
    /// the background thread started if `interval` is not zero and none runs yet.
    pub fn group(&self, key: Key, interval: Duration) -> Arc<Group> {
        let group = Arc::clone(lock(&self.groups).entry(key).or_insert_with(|| {
            let (tenant, collection, definition) = key;
            Arc::new(Group::new(::metrics::gauge!(
                DRIFT,
                "collection" => format!("{tenant}-{collection}"),
                "definition" => definition.to_string()
            )))
        }));
        let mut stop = lock(&self.stop);
        if !interval.is_zero() && stop.is_none() {
            let (tx, stopped) = mpsc::channel();
            let groups = Arc::clone(&self.groups);
            std::thread::Builder::new()
                .name("thoth-trainer".into())
                .spawn(move || background(&groups, &stopped, interval))
                .expect("spawn the Codebook trainer");
            *stop = Some(tx);
        }
        group
    }
}

/// Maintains every group each `interval` until the Engine drops. It holds no Shard between
/// passes, and none through k-means (see [`Group::maintain`]), so it never keeps an Engine or
/// a closed Shard's state alive past a pass.
fn background(groups: &Groups, stopped: &mpsc::Receiver<()>, interval: Duration) {
    while let Err(mpsc::RecvTimeoutError::Timeout) = stopped.recv_timeout(interval) {
        let all: Vec<Arc<Group>> = {
            let mut groups = lock(groups);
            groups.retain(|_, g| !g.members().is_empty() || Arc::strong_count(g) > 1);
            groups.values().cloned().collect()
        };
        for group in all {
            match group.maintain() {
                Ok(_) | Err(VectorError::BackedOff | VectorError::NotEnoughVectors { .. }) => {}
                Err(error) => tracing::warn!(%error, "the Codebook trainer failed"),
            }
        }
    }
}

/// One vector definition on the Shards of one Collection in this Engine.
pub(crate) struct Group {
    members: Mutex<Vec<Weak<Definition>>>,
    /// Held across a pass: one convergence or training at a time per Collection.
    turn: Mutex<()>,
    drift: Mutex<Drift>,
    gauge: ::metrics::Gauge,
    /// The Shards' entries when a first training last sampled too few vectors: the next
    /// waits for twice as many, so a Collection with few vectors is not read every pass.
    starved: AtomicU64,
}

/// New vectors' errors against one Codebook version.
#[derive(Default)]
struct Drift {
    version: u64,
    sums: [f64; 2],
    n: u64,
    /// Vectors measured against `version` in all, never halved.
    seen: u64,
}

impl Drift {
    fn ratio(&self, cb: &Codebook, min: u64) -> Option<f64> {
        let (coarse, code) = cb.baselines()?;
        if self.version != cb.version() || self.n < min.max(1) {
            return None;
        }
        let n = self.n as f64;
        [(self.sums[0], coarse), (self.sums[1], code)]
            .into_iter()
            .filter(|(_, b)| *b > 0.0)
            .map(|(s, b)| s / n / f64::from(b))
            .reduce(f64::max)
    }
}

/// A Shard of the group: its definition handle and its open state.
type Member = (Arc<Definition>, Arc<Shared>);

impl Group {
    pub fn new(gauge: ::metrics::Gauge) -> Self {
        Self {
            members: Mutex::default(),
            turn: Mutex::default(),
            drift: Mutex::default(),
            gauge,
            starved: AtomicU64::new(0),
        }
    }

    pub fn join(&self, d: &Arc<Definition>) {
        let mut members = lock(&self.members);
        members.retain(|m| m.strong_count() > 0);
        members.push(Arc::downgrade(d));
    }

    /// The open Shards' handles, one per Shard (handles of one Shard share its manifest), in
    /// Shard id order.
    fn members(&self) -> Vec<Member> {
        let mut v: Vec<Member> = (lock(&self.members).iter())
            .filter_map(|w| {
                let d = w.upgrade()?;
                let shared = d.files.shared.upgrade()?;
                d.store.pin()?;
                Some((d, shared))
            })
            .collect();
        v.sort_by_key(|(d, _)| (d.shard_header.origin_shard_id, d.tag));
        v.dedup_by_key(|(d, _)| d.tag);
        v
    }

    /// Adds a new Segment's `n` vectors' summed errors against `cb` to the estimate, and
    /// reports the ratio. Builds of an older version than the estimate's are left out; a newer
    /// one starts it afresh. Once it holds `2 × drift_min_vectors` its sums halve, so it
    /// weighs the latest vectors most.
    pub fn measured(&self, cb: &Codebook, sums: [f64; 2], n: u64, v: &VectorConfig) {
        let mut d = lock(&self.drift);
        if cb.version() < d.version {
            return;
        }
        if cb.version() > d.version {
            *d = Drift {
                version: cb.version(),
                ..Drift::default()
            };
        }
        let min = u64::from(v.drift_min_vectors);
        d.sums = [d.sums[0] + sums[0], d.sums[1] + sums[1]];
        (d.n, d.seen) = (d.n + n, d.seen + n);
        if d.n >= 2 * min {
            d.sums = d.sums.map(|s| s / 2.0);
            d.n /= 2;
        }
        self.gauge.set(d.ratio(cb, min).unwrap_or(0.0));
    }

    pub fn drift(&self, cb: &Codebook, v: &VectorConfig) -> Option<f64> {
        lock(&self.drift).ratio(cb, v.drift_min_vectors.into())
    }

    /// Whether new vectors drifted from `cb`: their ratio exceeds `vector.drift_retrain_ratio`
    /// and they number at least a quarter of the largest Shard's entries. A retrain samples
    /// every entry, so it fits new vectors only once they are a fair share of them; and a
    /// retrain rebuilds every Segment's lists, so a quarter bounds the rebuilds a drifting
    /// stream causes to about four per entry.
    fn drifted(&self, cb: &Codebook, entries: u64, v: &VectorConfig) -> bool {
        let d = lock(&self.drift);
        d.seen >= entries / 4
            && d.ratio(cb, v.drift_min_vectors.into())
                .is_some_and(|r| r > v.drift_retrain_ratio)
    }

    /// One trainer pass ([`super::VectorIndex::maintain`]).
    pub fn maintain(&self) -> Result<Maintained, VectorError> {
        let _turn = lock(&self.turn);
        let members = self.members();
        let Some((lead, _)) = members.first() else {
            return Ok(Maintained::Idle);
        };
        let (lead, def) = (Arc::clone(lead), lead.def.definition_id);
        let v = &lead.config.vector;
        let manifests: Vec<_> = members.iter().map(|(d, _)| d.store.current()).collect();
        let floor = |i: usize| {
            manifests[i]
                .as_ref()
                .map_or(0, |m| m.codebook_version_floor(def))
        };
        let installed: Vec<Option<Arc<Codebook>>> = (members.iter())
            .map(|(d, _)| {
                d.latest().unwrap_or_else(|error| {
                    tracing::warn!(%error, "an installed Codebook is unreadable");
                    None
                })
            })
            .collect();
        let newest = installed
            .iter()
            .flatten()
            .max_by_key(|c| c.version())
            .cloned();
        // Convergence: a crash part-way through an install left some Shards on the older
        // version, or a Shard opened since holds an older one or none.
        if let Some(cb) = &newest {
            let behind: Vec<usize> = (0..members.len())
                .filter(|&i| floor(i) < cb.version())
                .collect();
            for &i in &behind {
                let (d, shared) = &members[i];
                d.install_in(shared, Codebook::clone(cb))?;
            }
            if !behind.is_empty() {
                tracing::info!(
                    version = cb.version(),
                    shards = behind.len(),
                    definition = def,
                    "installed the Collection's Codebook in Shards behind it"
                );
                return Ok(Maintained::Converged {
                    version: cb.version(),
                    shards: behind.len(),
                });
            }
        }
        let entries: Vec<u64> = (manifests.iter())
            .map(|m| m.as_deref().map_or(0, rowset_entries))
            .collect();
        let largest = entries.iter().copied().max().unwrap_or(0);
        let reason = match &newest {
            None if (0..members.len()).all(|i| floor(i) == 0) => {
                // Before any Segment, the sealed Packs' records stand for the vectors.
                let held: u64 = (manifests.iter().flatten())
                    .map(|m| match rowset_entries(m) {
                        0 => m.packs.iter().map(|p| p.record_count).sum(),
                        e => e,
                    })
                    .sum();
                let starved = self.starved.load(Ordering::Relaxed);
                (held >= u64::from(v.training_sample_vectors) && held > 2 * starved)
                    .then_some((Reason::First, held))
            }
            None => Some((Reason::Lost, 0)),
            Some(_) if installed.iter().any(Option::is_none) => Some((Reason::Lost, 0)),
            Some(cb) if cb.nlist() < scheduled_lists(largest, v) => Some((Reason::Schedule, 0)),
            Some(cb) => self.drifted(cb, largest, v).then_some((Reason::Drift, 0)),
        };
        let Some((reason, held)) = reason else {
            return Ok(Maintained::Idle);
        };
        let nlist = scheduled_lists(largest, v) as usize;
        let rows = sample_size(v.training_sample_vectors);
        let engine = &members[0].1.engine;
        let cores = engine.indexing.clone();
        let _reservation = lead.reserve(&engine.index_build, nlist, rows[0] + rows[1])?;
        let version = (0..members.len()).map(floor).max().unwrap_or(0) + 1;
        let started = std::time::Instant::now();
        let mut rng = kmeans::Rng::new(def ^ version.rotate_left(32));
        let mut sample = Sample::new(lead.def.dims as usize);
        // Each Shard's share of the sample follows its share of the entries; before any
        // Segment, equal shares of the Packs' first vectors.
        let total: u64 = entries.iter().sum();
        for ((d, shared), &e) in members.iter().zip(&entries) {
            let want = rows.map(|r| match total {
                0 => r.div_ceil(members.len()),
                _ => (r as u64 * e).div_ceil(total) as usize,
            });
            let Some(pin) = shared.manifests.pin() else {
                continue;
            };
            let view = SearchView::of(shared, pin, false);
            d.sample_into(shared, &view, want, &mut rng, &mut sample)?;
        }
        // No Shard is held through k-means: an Engine closing meanwhile closes at once, and
        // the install below finds its Shards gone.
        drop((members, manifests, installed, newest));
        let cb = match lead.fit(&cores, version, nlist, sample, &mut rng) {
            Err(e @ VectorError::NotEnoughVectors { .. }) if reason == Reason::First => {
                self.starved.store(held, Ordering::Relaxed);
                return Err(e);
            }
            cb => cb?,
        };
        let members = self.members();
        for (d, shared) in &members {
            d.install_in(shared, cb.clone())?;
        }
        tracing::info!(
            version,
            lists = nlist,
            ?reason,
            shards = members.len(),
            seconds = started.elapsed().as_secs_f64(),
            definition = def,
            "trained and installed the Collection's Codebook"
        );
        Ok(Maintained::Trained {
            version,
            reason,
            shards: members.len(),
        })
    }
}
