//! The Engine's Codebook trainer (ADR 0015). A vector definition on the Shards of one
//! Collection open in an Engine is one [`Group`]: one Codebook version, trained from a sample
//! drawn across those Shards and installed in each of their manifests, one training at a time.
//! A background thread runs [`Group::maintain`] for every group each `vector.trainer_interval`:
//! it first installs the newest version any of the Shards holds in those behind it (so a
//! crash part-way through an install converges on the next pass), then trains when no
//! Codebook is installed yet, one was lost, the list-count schedule wants more lists, or new
//! vectors drifted from the installed Codebook's held-out baselines.
//!
//! The seam for a Catalog: a Codebook is the Collection's, its file the same bytes in every
//! Shard. A pass trains a version from a sample into a file and its BLAKE3 hash without
//! touching a Shard, then installs that version, file and hash in each Shard as one named
//! from outside: the halves `VectorIndex::train_version` and `VectorIndex::install_version`
//! give a trainer on another Node, which samples each Shard by `VectorIndex::sample`. Which
//! Node trains, and how versions are agreed across Nodes, is the Catalog's (thoth-ng-yyyx.22).
use super::{
    kmeans, rowset_entries, sample_size, sample_weight, scheduled_lists, Definition, Sample,
    VectorError,
};
use crate::config::VectorConfig;
use crate::log::{SearchView, Shared};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};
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
    /// The Shards hold different Codebooks of one version: a pass over some of them trained
    /// it while another, closed then, held that version already.
    Diverged,
    /// The list-count schedule wants more lists for the Shards' entries together (ADR-0011,
    /// amended by thoth-ng-s2ev.1).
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
    /// the background thread started at nice `nice` if `interval` is not zero and none runs yet.
    pub fn group(&self, key: Key, interval: Duration, nice: u32) -> Arc<Group> {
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
                .spawn(move || {
                    crate::cores::lower_priority(nice);
                    background(&groups, &stopped, interval)
                })
                .expect("spawn the Codebook trainer");
            *stop = Some(tx);
        }
        group
    }
}

/// Maintains every group each `interval` until the Engine drops. It holds no Shard between
/// passes, and none through k-means (see [`Group::maintain`]), so it never keeps an Engine or
/// a closed Shard's state alive past a pass; a k-means whose Shards all closed stops.
fn background(groups: &Groups, stopped: &mpsc::Receiver<()>, interval: Duration) {
    while let Err(mpsc::RecvTimeoutError::Timeout) = stopped.recv_timeout(interval) {
        let all: Vec<Arc<Group>> = {
            let mut groups = lock(groups);
            groups.retain(|_, g| !g.members().is_empty() || Arc::strong_count(g) > 1);
            groups.values().cloned().collect()
        };
        for group in all {
            match group.maintain() {
                Ok(_)
                | Err(
                    VectorError::BackedOff
                    | VectorError::Waiting(_)
                    | VectorError::Stopped
                    | VectorError::NotEnoughVectors { .. },
                ) => {}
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
    /// Trainings failed in a row after sampling, and when the next may sample: each failure
    /// doubles the wait, from `vector.trainer_interval` (at least 1 s) up to 64 times it.
    failures: Mutex<(u32, Option<Instant>)>,
    /// Trainings from samples gathered elsewhere gathering now ([`Self::gathering`]).
    gathering: AtomicUsize,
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
            failures: Mutex::default(),
            gathering: AtomicUsize::default(),
        }
    }

    /// Runs `gather`, a training's gathering of samples under the share it holds: a sample this
    /// Engine's Shards draw for it meanwhile is in that share already ([`Self::gathering`]).
    pub fn gather<T>(&self, gather: impl FnOnce() -> T) -> T {
        self.gathering.fetch_add(1, Ordering::Relaxed);
        let gathered = gather();
        self.gathering.fetch_sub(1, Ordering::Relaxed);
        gathered
    }

    /// Whether a training of this group gathers samples on this Engine now.
    pub fn gathering(&self) -> bool {
        self.gathering.load(Ordering::Relaxed) > 0
    }

    pub fn join(&self, d: &Arc<Definition>) {
        let mut members = lock(&self.members);
        members.retain(|m| m.strong_count() > 0);
        members.push(Arc::downgrade(d));
    }

    /// The open Shards' handles, one per Shard (handles of one Shard share its manifest), in
    /// Shard id order, less those where the definition was dropped (SC5): a retired
    /// `VectorIndex` a caller still holds trains no more.
    fn members(&self) -> Vec<Member> {
        let mut v: Vec<Member> = (lock(&self.members).iter())
            .filter_map(|w| {
                let d = w.upgrade()?;
                let shared = d.files.shared.upgrade()?;
                let dropped = (d.store.current()).is_some_and(|m| m.dropped(d.def.definition_id));
                (!d.store.is_closed() && !dropped).then_some((d, shared))
            })
            .collect();
        v.sort_by_key(|(d, _)| (d.shard_header.origin_shard_id, d.tag));
        v.dedup_by_key(|(d, _)| d.tag);
        v
    }

    /// The open Shards' Rowset entries (dead included) together, which schedule the list
    /// count: every Shard probes the same lists of the one Codebook.
    pub fn entries(&self) -> u64 {
        (self.members().iter())
            .map(|(d, _)| d.store.current().map_or(0, |m| rowset_entries(&m)))
            .sum()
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
    /// and they number at least a quarter of the Shards' entries together (the vectors are
    /// measured across the Shards too). A retrain samples every entry, so it fits new vectors
    /// only once they are a fair share of them; and a retrain rebuilds every Segment's lists,
    /// so a quarter bounds the rebuilds a drifting stream causes to about four per entry.
    pub fn drifted(&self, cb: &Codebook, entries: u64, v: &VectorConfig) -> bool {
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
        let total: u64 = entries.iter().sum();
        // What each Shard can give a sample: its entries, or before any Segment its sealed
        // Packs' records, which stand for its vectors.
        let weights: Vec<u64> = (manifests.iter().zip(&entries))
            .map(|(m, &e)| m.as_deref().map_or(e, |m| sample_weight(m, e)))
            .collect();
        let held: u64 = weights.iter().sum();
        let crcs = || installed.iter().flatten().map(|c| c.crc());
        let reason = match &newest {
            None if (0..members.len()).all(|i| floor(i) == 0) => {
                (held >= u64::from(v.training_sample_vectors)).then_some(Reason::First)
            }
            None => Some(Reason::Lost),
            Some(_) if installed.iter().any(Option::is_none) => Some(Reason::Lost),
            // Every Shard is at the newest version here, so a second CRC is a second Codebook.
            Some(cb) if crcs().any(|c| c != cb.crc()) => Some(Reason::Diverged),
            Some(cb) if cb.nlist() < scheduled_lists(total, v) => Some(Reason::Schedule),
            Some(cb) => self.drifted(cb, total, v).then_some(Reason::Drift),
        };
        let Some(reason) = reason else {
            return Ok(Maintained::Idle);
        };
        self.waiting()?;
        let nlist = scheduled_lists(total, v) as usize;
        let rows = sample_size(v.training_sample_vectors);
        let engine = &members[0].1.engine;
        let cores = engine.indexing.clone();
        // Waiting for a share is not a failure: the next pass queues again.
        let reservation = lead.reserve(&engine.index_build, nlist, rows[0] + rows[1])?;
        let trained = self.train(
            (members, manifests),
            (&lead, &cores, reason, nlist),
            (&weights, held),
        );
        drop(reservation);
        self.tried(&trained, v.trainer_interval);
        trained
    }

    /// `Waiting` until the wait a failed training set ends ([`Self::tried`]).
    pub fn waiting(&self) -> Result<(), VectorError> {
        match *lock(&self.failures) {
            (_, Some(at)) => match at.checked_duration_since(Instant::now()) {
                Some(wait) => Err(VectorError::Waiting(wait)),
                None => Ok(()),
            },
            _ => Ok(()),
        }
    }

    /// Counts how a training that held its share ended: a failure makes the next wait
    /// `interval`, the trainer's (at least 1 s), doubled for each failure in a row up to 64
    /// times it; a success ends the waits; a stop changes nothing.
    pub fn tried<T>(&self, trained: &Result<T, VectorError>, interval: Duration) {
        let mut failures = lock(&self.failures);
        *failures = match trained {
            Ok(_) => (0, None),
            Err(VectorError::Stopped) => *failures,
            Err(_) => {
                let n = failures.0 + 1;
                let base = interval.max(Duration::from_secs(1));
                (n, Some(Instant::now() + base * (1 << (n - 1).min(6))))
            }
        };
    }

    /// Samples `members` by `weights`, trains version `max floor + 1` and installs it in every
    /// Shard still open: the part of a pass that backs off when it fails. The training touches
    /// no Shard and each install checks the file's hash, as across Nodes.
    fn train(
        &self,
        (members, manifests): (Vec<Member>, Vec<Option<Arc<crate::manifest::Manifest>>>),
        (lead, cores, reason, nlist): (&Definition, &crate::cores::Cores, Reason, usize),
        (weights, total): (&[u64], u64),
    ) -> Result<Maintained, VectorError> {
        let def = lead.def.definition_id;
        let rows = sample_size(lead.config.vector.training_sample_vectors);
        let floor = |m: &Option<Arc<crate::manifest::Manifest>>| {
            m.as_ref().map_or(0, |m| m.codebook_version_floor(def))
        };
        let version = manifests.iter().map(floor).max().unwrap_or(0) + 1;
        let started = Instant::now();
        let mut rng = kmeans::Rng::new(def ^ version.rotate_left(32));
        let mut sample = Sample::new(lead.def.dims as usize);
        // Each Shard's share of the sample follows its share of the weights.
        for ((d, shared), &w) in members.iter().zip(weights) {
            let want = rows.map(|r| match total {
                0 => r.div_ceil(members.len()),
                _ => (r as u64 * w).div_ceil(total) as usize,
            });
            let Some(pin) = shared.manifests.pin() else {
                continue;
            };
            let view = SearchView::of(shared, pin, false);
            let pool = &shared.engine.index_build;
            d.sample_into((shared, pool), &view, want, &mut rng, &mut sample)?;
        }
        // No Shard is held through k-means: an Engine closing meanwhile closes at once. Once
        // every Shard sampled closed, k-means stops within each thread's next 1,024 rows, and the pass
        // gives its share back (thoth-ng-4lg).
        let stores: Vec<_> = members.iter().map(|(d, _)| Arc::clone(&d.store)).collect();
        drop((members, manifests));
        let stop = || stores.iter().all(|s| s.is_closed());
        let (file, hash) = lead.train_version(cores, version, nlist, sample, &mut rng, &stop)?;
        let members = self.members();
        for (d, shared) in &members {
            d.install_version(shared, version, &hash, &file)?;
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
