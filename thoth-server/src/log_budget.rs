//! One disk budget for the Replication WALs of a Node (`server.replication_log_bytes`;
//! INVARIANTS.md RS5, `docs/design/replication-wal-design.md` section 9, "Backpressure"). Each
//! Replica keeps its last entries for one that falls behind (`group::ENTRIES_KEPT`), up to a
//! Batch's frames each, so by entries alone a Node of many Shards under large Batches fills its
//! disk. Once a second ([`keep`]) this adds up what its Replicas' logs take, and, over the budget,
//! cuts the largest to one level: the small and the idle keep all they have. So it does by
//! entries past [`ENTRIES`], for the memory each takes.
use crate::catalog::CatalogStore;
use crate::groups::Backoff;
use crate::slowing::Slowing;
use futures_util::StreamExt;
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use thoth_engine::fs::Fs;
use thoth_engine::log::ShardIdentity;
use thoth_replication::group::{Replica, LOG_BYTES_KEPT};
use thoth_replication::SEGMENT_BYTES;
use tokio::task::JoinSet;
use uuid::Uuid;

/// The bytes the Replication WALs of this Node take on its disk.
pub const LOG_BYTES: &str = "thoth_replication_log_bytes";
/// The most they are to take.
pub const LOG_BUDGET_BYTES: &str = "thoth_replication_log_budget_bytes";
/// The Shard snapshots this Node gave up sending, as their Shards' Replication WALs took their
/// shares of that first.
pub const SNAPSHOTS_GIVEN_UP: &str = "thoth_replication_snapshots_given_up_total";

/// How often they are added up.
const EVERY: Duration = Duration::from_secs(1);

/// At most this many are cut at each look, the largest first, [`AT_ONCE`] at a time: a cut behind
/// no snapshot publishes a manifest, and every one syncs. So where `n` are over the level at once,
/// the budget is overshot by what is written in `n / CUTS + 1` seconds, or in as long as the disk
/// takes for `n` cuts, if longer; no more, as a cut takes a log to the level however far over it is.
const CUTS: usize = 100;
const AT_ONCE: usize = 4;
/// A cut that takes longer is left, to be made again at a later look: no other Shard's is made
/// meanwhile, and one of a Raft that answers nothing would stop them all. Twice what it waits for a
/// snapshot to cut behind.
const CUT_WITHIN: Duration = Duration::from_secs(10);

/// A cut gives back whole segments, so they are a quarter of a Shard's equal share of the budget,
/// within these and [`SEGMENT_BYTES`]. No Shard is cut far below that share, so each keeps three or
/// more.
const LEAST_SEGMENT: u64 = 2 << 20;

/// The budget where the setting is 0 and the disk's size does not read.
const UNREAD_DISK: u64 = 10 << 30;

/// The entries the logs of a Node may hold: each takes some 130 bytes of memory
/// (`Replica::log_entries`), so 520 MB, beside the Engine's budget, and 10 more until its segment
/// has an index, 40 MB where none has. Every Shard's `ENTRIES_KEPT` up to some 40 Shards of small
/// writes; past that, one level as for the bytes.
///
/// So much is in use once the logs are open. A start takes up to 256 MiB more while it reads their
/// segments (`groups::OPENING`). And more may stay resident, as glibc keeps freed pages: about
/// twice what was in use in a heap test that wrote every log over, until a `malloc_trim`, which the
/// Engine runs only above its budget. Seen in that test, not in a Server.
///
/// shortcut: the same on a Node of any memory; store where an entry lies in some 24 bytes, not in a
/// `BTreeMap`, if 520 MB is too much for one (thoth-ng-5eyq.26.4).
const ENTRIES: u64 = 4_000_000;

/// How long the logs are over the budget before it is told: a burst's cuts take less.
const OVER_FOR: Duration = Duration::from_secs(60);

/// `server.replication_log_bytes`, and the directory on the disk it is a budget of; and for how long
/// writes may be slowed for a Node's transfers to fit it ([`crate::slowing::ALLOWANCE`], or a test's).
#[derive(Clone)]
pub(crate) struct LogBudget {
    pub(crate) set: u64,
    pub(crate) dir: PathBuf,
    pub(crate) slowing: Duration,
}

impl LogBudget {
    /// The budget while the logs take `held` bytes of a disk of `size`, `free` of them free: as
    /// set, or a tenth of the disk, and never more than half of what it has for them, so that the
    /// logs give room back as it fills.
    fn bytes(&self, disk: Option<(u64, u64)>, held: u64) -> u64 {
        let Some((free, size)) = disk else {
            return if self.set > 0 { self.set } else { UNREAD_DISK };
        };
        let asked = if self.set > 0 { self.set } else { size / 10 };
        asked.min((free + held) / 2)
    }
}

/// The most each log of `sizes` may take for all to take `total`, the smaller ones whole.
pub(crate) fn level(mut sizes: Vec<u64>, total: u64) -> u64 {
    sizes.sort_unstable();
    let (mut left, mut logs) = (total, sizes.len() as u64);
    for size in sizes {
        let share = left / logs;
        if size > share {
            return share;
        }
        (left, logs) = (left - size, logs - 1);
    }
    u64::MAX
}

/// What each log may take for all to be an eighth under `most`, so that the next second's writes do
/// not ask for the next cut; `None` where they take no more than `most`.
fn cut_to(sizes: &[u64], most: u64) -> Option<u64> {
    (sizes.iter().sum::<u64>() > most).then(|| level(sizes.to_vec(), most / 8 * 7))
}

/// Those of `cuts` to make now, each with its log's size: [`CUTS`] at most, the largest first.
fn due<T>(mut cuts: Vec<(u64, T)>) -> Vec<(u64, T)> {
    cuts.sort_by_key(|(size, _)| std::cmp::Reverse(*size));
    cuts.truncate(CUTS);
    cuts
}

/// Since when the logs are over the budget, and whether it was told.
#[derive(Default)]
struct Over(Option<(Instant, bool)>);

impl Over {
    /// Whether to tell it now: once, as they have been `over` for [`OVER_FOR`], and not again until
    /// they were within it.
    fn told(&mut self, over: bool, now: Instant) -> bool {
        if !over {
            self.0 = None;
            return false;
        }
        let (since, told) = self.0.get_or_insert((now, false));
        let tell = !*told && now.duration_since(*since) >= OVER_FOR;
        *told |= tell;
        tell
    }
}

/// Keeps the logs of `replicas`, asked for at each look, within `budget`, until it gives `None`:
/// their writes slowed where a transfer to a Data Replica needs it ([`Slowing::look`]), which has the
/// id of a Node that `catalog` lists, as a Search-only Replica, an incarnation's, never has.
pub(crate) async fn keep(
    budget: LogBudget,
    fs: Arc<dyn Fs>,
    catalog: Weak<CatalogStore>,
    replicas: impl Fn() -> Option<Vec<(ShardIdentity, Arc<Replica>)>>,
) {
    let (taken, allowed) = (
        metrics::gauge!(LOG_BYTES),
        metrics::gauge!(LOG_BUDGET_BYTES),
    );
    let mut every = tokio::time::interval(EVERY);
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let (mut unread, mut over) = (Backoff::default(), Over::default());
    let (mut slowing, mut cutting) = (Slowing::new(budget.slowing), JoinSet::new());
    loop {
        every.tick().await;
        let (fs, dir) = (Arc::clone(&fs), budget.dir.clone());
        // Off the runtime: a disk that hangs answers neither.
        let read =
            move || Ok::<_, thoth_engine::fs::FsError>((fs.available(&dir)?, fs.size(&dir)?));
        let disk = match tokio::task::spawn_blocking(read).await {
            Ok(Ok(disk)) => Some(disk),
            Ok(Err(e)) => {
                if unread.failed() {
                    tracing::warn!(error = %e, "the data disk's size does not read: the Replication WALs are kept to server.replication_log_bytes, or 10 GiB where it is 0");
                }
                None
            }
            Err(_) => return,
        };
        // Held for no wait: a cut's own hold, which its Raft's end ends, is of its Replica alone, so
        // one stopped lets go of its Shard.
        let Some(replicas) = replicas() else {
            return;
        };
        let sizes: Vec<u64> = replicas.iter().map(|(_, r)| r.log_bytes()).collect();
        let counts: Vec<u64> = replicas.iter().map(|(_, r)| r.log_entries()).collect();
        let (held, shards) = (sizes.iter().sum::<u64>(), sizes.len() as u64);
        let bytes = budget.bytes(disk, held);
        taken.set(held as f64);
        allowed.set(bytes as f64);
        let segment = (bytes / shards.max(1) / 4).clamp(LEAST_SEGMENT, SEGMENT_BYTES);
        for (_, replica) in &replicas {
            replica.set_segment_bytes(segment);
        }
        let Some(catalog) = catalog.upgrade().map(|store| store.snapshot()) else {
            return;
        };
        let data = |id| catalog.nodes.contains_key(&Uuid::from_u128(id));
        let logs = ([&sizes[..], &counts[..]], [bytes, ENTRIES]);
        slowing.look(Instant::now(), &replicas, logs, data);
        let (to_bytes, to_entries) = (cut_to(&sizes, bytes), cut_to(&counts, ENTRIES));
        let is_over = to_bytes.is_some() || to_entries.is_some();
        if over.told(is_over, Instant::now()) {
            let (least, entries) = (shards * LOG_BYTES_KEPT, counts.iter().sum::<u64>());
            tracing::warn!(held, budget = bytes, entries, shards, least, "the Replication WALs take more than their budget (server.replication_log_bytes) or 4,000,000 entries, and no more of them can go: each Shard keeps 8 MiB (`least` in all), and what its Engine has not made durable yet");
        }
        if !is_over {
            continue;
        }
        let largest = if to_bytes.is_some() { &sizes } else { &counts };
        let to = (to_bytes.unwrap_or(u64::MAX), to_entries.unwrap_or(u64::MAX));
        for (_, replica) in &replicas {
            replica.give_up_transfers(to.0, to.1);
        }
        // Cuts wait for the disk: neither the looks nor what is given up at them wait for those.
        while cutting.try_join_next().is_some() {}
        if !cutting.is_empty() {
            continue;
        }
        let cuts = (largest.iter().zip(&replicas)).filter_map(|(size, (_, r))| {
            Some((*size, (Arc::downgrade(r), r.log_cut(to.0, to.1)?)))
        });
        let cuts = futures_util::stream::iter(due(cuts.collect()));
        let cut = |(_, (replica, through)): (u64, (Weak<Replica>, u64))| async move {
            if let Some(replica) = replica.upgrade() {
                let _ = tokio::time::timeout(CUT_WITHIN, replica.cut_log(through)).await;
            }
        };
        cutting.spawn(cuts.for_each_concurrent(AT_ONCE, cut));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1 << 30;

    /// The setting, or a tenth of the disk, and never more than half of what is free plus what the
    /// logs take; 10 GiB where neither is known.
    #[test]
    fn the_budget_is_the_setting_or_a_tenth_of_the_disk_and_half_of_the_room_at_most() {
        let budget = |set, disk, held| {
            let dir = PathBuf::new();
            let slowing = Duration::ZERO;
            LogBudget { set, dir, slowing }.bytes(disk, held)
        };
        assert_eq!(budget(0, Some((500 * GIB, 1_000 * GIB)), 0), 100 * GIB);
        assert_eq!(budget(7 * GIB, Some((500 * GIB, 1_000 * GIB)), 0), 7 * GIB);
        // A disk that fills: what the logs take counts as room, so the budget does not fall
        // because of them.
        assert_eq!(budget(0, Some((20 * GIB, 1_000 * GIB)), 80 * GIB), 50 * GIB);
        assert_eq!(budget(99 * GIB, Some((GIB, 1_000 * GIB)), 3 * GIB), 2 * GIB);
        assert_eq!(budget(0, None, 50 * GIB), 10 * GIB);
        assert_eq!(budget(99 * GIB, None, 0), 99 * GIB);
    }

    /// Cut to the level, the logs make the total and no less, the smaller ones whole; under the
    /// total none is cut.
    #[test]
    fn the_largest_logs_are_cut_to_one_level_and_the_smaller_ones_keep_all_they_have() {
        for (sizes, total, at) in [
            (vec![10, 20, 30], 60, u64::MAX),
            (vec![30, 1_000, 10, 600], 240, 100),
            (vec![100; 10], 500, 50),
            (vec![1_000, 0, 0], 10, 10),
            (Vec::new(), 10, u64::MAX),
        ] {
            let found = level(sizes.clone(), total);
            assert_eq!(found, at, "{sizes:?} to {total}");
            let cut = sizes.iter().map(|s| s.min(&found)).sum::<u64>();
            assert!(cut <= total && (found == u64::MAX || cut + 4 > total));
        }
    }

    /// Nothing is cut until the whole is over; then to an eighth under it: a thousand Shards of
    /// 10,000 entries to 3,500 each, where one of 100,000 beside two small ones keeps them all.
    #[test]
    fn logs_are_cut_once_they_are_over_what_they_may_take_in_all_and_to_an_eighth_under() {
        assert_eq!(cut_to(&[100_000; 40], ENTRIES), None);
        assert_eq!(cut_to(&[100_000; 41], ENTRIES), Some(3_500_000 / 41));
        assert_eq!(cut_to(&[10_000; 1_000], ENTRIES), Some(3_500));
        assert_eq!(cut_to(&[100_000, 1_000, 1_000], ENTRIES), None);
        assert_eq!(cut_to(&[], 0), None);
    }

    /// A thousand logs over the level are cut a hundred at a look, the largest first.
    #[test]
    fn the_largest_logs_are_cut_first_and_no_more_than_a_hundred_at_a_look() {
        let logs = (0..1_000u64).map(|i| (i * 7_919 % 1_000, i)).collect();
        let sizes: Vec<u64> = due(logs).into_iter().map(|(size, _)| size).collect();
        assert_eq!(sizes, (900..1_000).rev().collect::<Vec<_>>());
    }

    /// Logs that stay over the budget are told of once, a minute after they went over it, not each
    /// second, and again only once they were within it.
    #[test]
    fn logs_that_stay_over_the_budget_are_told_of_once() {
        let (start, mut over) = (Instant::now(), Over::default());
        let mut told = |from: u64, to: u64, is: bool| {
            let at = |s: u64| start + Duration::from_secs(s);
            (from..to)
                .filter(|&s| over.told(is, at(s)))
                .collect::<Vec<_>>()
        };
        assert_eq!(told(0, 500, true), [60]);
        assert!(told(500, 501, false).is_empty());
        assert!(told(501, 550, true).is_empty(), "a burst");
        assert!(told(550, 551, false).is_empty());
        assert_eq!(told(551, 700, true), [611]);
    }
}
