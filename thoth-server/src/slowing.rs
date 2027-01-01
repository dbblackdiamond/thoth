//! How much a Shard's writes are slowed while it sends a Data Replica a Shard snapshot, so that its
//! Replication WAL does not take its share of its Node's budget first ([`crate::log_budget`];
//! INVARIANTS.md RS5, `docs/design/replication-wal-design.md` section 9, "Backpressure"): the
//! transfer would be given up then, and its group stay one Data Replica short for as long as it is
//! written so fast. Decided once a second, from what the last ones showed: so for none whose writes
//! fill the share in a few seconds.
use crate::log_budget::level;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::log::ShardIdentity;
use thoth_replication::group::{NodeId, Replica, Writes, LEAST_ENTRIES, LOG_BYTES_KEPT};
use uuid::Uuid;

/// The Shards some of whose writes waited in the last second for a Shard snapshot in transfer.
pub const SHARDS_SLOWED: &str = "thoth_replication_shards_slowed";

/// How far back a transfer's speed is measured, from the first look that finds a chunk answered: what
/// passed before is its receiver's start. Before that much of it is known, it is trusted less
/// ([`SLACK`]), as a small share is full by then; and at that first look it has none: nothing is
/// slowed.
const SPEED_OVER: Duration = Duration::from_secs(10);

/// What a transfer takes past its files' last byte: its last frames and its install, which do not
/// grow with its Shard. One that takes longer is taken to last as long again as it already has. No
/// more, as writes are slowed for none whose Shard fills its share in ten times this at a tenth of
/// its rate.
const END: Duration = Duration::from_secs(3);

/// The part of its share a log may take while the transfer lasts: the rest is for the writes that
/// come, at full speed, while the Replica catches up after it.
const DURING: f64 = 0.75;

/// Writes are slowed to no less than this part of what they were: a transfer that needs more slows
/// none, and is given up as they fill the share.
const LEAST: f64 = 0.1;

/// A transfer begins to slow writes only where it would end in time however much longer it took, up
/// to this, squared before [`SPEED_OVER`] of its speed is known: in what is left of the allowance,
/// and in [`DURING`] of the share. It lets go, for good, once it would not at all, by the whole
/// share, at every look for [`SPEED_OVER`]. So one whose speed wavers does not slow writes and let go
/// by turns, nor spend the allowance and then be given up all the same.
const SLACK: f64 = 1.25;

/// How long a Node may slow writes for the transfers to one other Node, in all: a Node that stays
/// slow costs its cluster's clients no more.
pub(crate) const ALLOWANCE: Duration = Duration::from_secs(3_600);
/// It is refilled by as much as passes over this: 6 minutes an hour.
const REFILL: u32 = 10;

/// What is left of [`ALLOWANCE`] for one Node. In memory alone: a Primary Replica elected on another
/// Node has one of its own.
pub(crate) struct Allowance {
    most: Duration,
    left: Duration,
    at: Instant,
}

impl Allowance {
    pub(crate) fn new(most: Duration, now: Instant) -> Self {
        let left = most;
        Self {
            most,
            left,
            at: now,
        }
    }

    /// What is left `now`, writes having waited since the last look for a transfer to that Node if
    /// `slowed`, however many Shards' at once.
    pub(crate) fn look(&mut self, now: Instant, slowed: bool) -> Duration {
        let passed = now.saturating_duration_since(self.at);
        self.at = now;
        let spent = if slowed { passed } else { Duration::ZERO };
        let refilled = self.left + passed / REFILL;
        self.left = refilled.min(self.most).saturating_sub(spent);
        self.left
    }
}

/// A Shard snapshot in transfer to a Data Replica, as the looks at it showed it.
pub(crate) struct Transfer {
    /// The bytes answered by each look, back to the newest [`SPEED_OVER`] ago or longer, or to the
    /// first that found any.
    marks: VecDeque<(Instant, u64)>,
    /// Since when its files are sent whole.
    ending: Option<Instant>,
    /// Since when it would not end in time.
    late: Option<Instant>,
    slows: Slows,
    /// Whether it slows no write for want of the allowance alone.
    short: bool,
}

/// Whether a transfer slows its Shard's writes: begun once at the most, as [`SLACK`] says.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Slows {
    NotYet,
    Now,
    /// It let go: it would not end in time however much they were slowed, or the allowance is too
    /// far spent.
    NoMore,
}

impl Transfer {
    fn new() -> Self {
        Self {
            marks: VecDeque::new(),
            ending: None,
            late: None,
            slows: Slows::NotYet,
            short: false,
        }
    }

    /// What its Shard's writes may add to its Replication WAL a second from `now` on, for the log to
    /// take [`DURING`] of its share by the transfer's end; `None` to leave them be. `sent` of the
    /// `files` bytes of its files are answered. The writes added `wrote` a second before they were
    /// slowed; the log holds `kept` of its `share` that no cut may take; `allowed` is what is left of
    /// its Node's allowance.
    pub(crate) fn look(
        &mut self,
        now: Instant,
        (sent, files): (u64, u64),
        wrote: Writes,
        (kept, share): (Writes, Writes),
        allowed: Duration,
    ) -> Option<Writes> {
        if self.marks.front().is_some_and(|(_, sent)| *sent == 0) {
            self.marks.clear();
        }
        self.marks.push_back((now, sent));
        while (self.marks.get(1)).is_some_and(|(at, _)| now.duration_since(*at) >= SPEED_OVER) {
            self.marks.pop_front();
        }
        let (since, before) = self.marks[0];
        let speed = (sent - before) as f64 / now.duration_since(since).as_secs_f64();
        if sent >= files {
            self.ending.get_or_insert(now);
        }
        let time = match self.ending {
            Some(since) => now.duration_since(since).max(END).as_secs_f64(),
            None if speed > 0.0 => (files - sent) as f64 / speed + END.as_secs_f64(),
            None => f64::INFINITY,
        };
        let room = |of: f64| Writes {
            bytes: share.bytes * of - kept.bytes,
            entries: share.entries * of - kept.entries,
        };
        let least = Writes {
            bytes: wrote.bytes * LEAST,
            entries: wrote.entries * LEAST,
        };
        let fits = |time: f64, room: Writes| {
            least.bytes * time <= room.bytes && least.entries * time <= room.entries
        };
        // What is left is refilled meanwhile.
        let spared = |time: f64| time <= allowed.as_secs_f64() + time / f64::from(REFILL);
        let slack = match now.duration_since(since) < SPEED_OVER {
            true => SLACK * SLACK,
            false => SLACK,
        };
        self.late = match fits(time, room(1.0)) && spared(time) {
            true => None,
            false => self.late.or(Some(now)),
        };
        let late = (self.late).is_some_and(|since| now.duration_since(since) >= SPEED_OVER);
        self.slows = match self.slows {
            Slows::NotYet if fits(time * slack, room(DURING)) && spared(time * slack) => Slows::Now,
            Slows::Now if late => Slows::NoMore,
            as_it_was => as_it_was,
        };
        self.short = self.slows != Slows::Now && fits(time, room(1.0)) && !spared(time);
        let room = room(DURING);
        // Never so little that one write is a wait of minutes.
        (self.slows == Slows::Now).then(|| Writes {
            bytes: (room.bytes / time).max(least.bytes).max(65_536.0),
            entries: (room.entries / time).max(least.entries).max(1.0),
        })
    }
}

/// How long no write waits for a transfer to a Node before its operator is told that none does.
const OVER_AFTER: Duration = Duration::from_secs(60);

/// A Node this one sends Shard snapshots to, and what its operator was told of it.
struct Slow {
    allowance: Allowance,
    /// Since when writes are slowed for it, and when one last waited, until it is told it is over.
    slowed: Option<(Instant, Instant)>,
    /// When it was last told that too little is left of the allowance.
    short: Option<Instant>,
}

impl Slow {
    /// Tells the operator, once each, that writes are slowed for `node`, and that none is any more;
    /// and, once an hour at most, that the allowance is too `short` for a transfer to it.
    fn tell(&mut self, node: Uuid, now: Instant, slowed: bool, short: bool) {
        let left = self.allowance.left.as_secs() / 60;
        match &mut self.slowed {
            Some((_, last)) if slowed => *last = now,
            Some((since, last)) if now.duration_since(*last) >= OVER_AFTER => {
                let lasted = last.duration_since(*since);
                tracing::info!(%node, ?lasted, minutes_left = left, "writes are no longer slowed for the Shard snapshots this Node sends Node `node`");
                self.slowed = None;
            }
            None if slowed => {
                tracing::warn!(%node, minutes_left = left, "writes are slowed so that the Shard snapshots this Node sends Node `node` fit the budget for the Replication WALs (server.replication_log_bytes): clients may be answered 429");
                self.slowed = Some((now, now));
            }
            _ => {}
        }
        let again = |at: Instant| now.duration_since(at) >= ALLOWANCE;
        if short && self.short.is_none_or(again) {
            tracing::warn!(%node, minutes_left = left, "too little is left of the hour writes may be slowed for Node `node`: the Shard snapshots this Node sends it that do not fit server.replication_log_bytes are given up; it is refilled by 6 minutes an hour");
            self.short = Some(now);
        }
    }
}

/// A transfer, by its Shard, its Replica and when it began.
type Key = (ShardIdentity, NodeId, Instant);

/// What a Node's looks at its Shards' writes and transfers tell each other.
pub(crate) struct Slowing {
    /// [`ALLOWANCE`], or a test's.
    most: Duration,
    /// What each Shard's log had taken by the last look, and a second in its fastest one lately, but
    /// for those in which a write waited.
    wrote: HashMap<ShardIdentity, (Writes, Writes)>,
    at: Instant,
    transfers: HashMap<Key, Transfer>,
    nodes: HashMap<NodeId, Slow>,
}

impl Slowing {
    pub(crate) fn new(most: Duration) -> Self {
        Self {
            most,
            wrote: HashMap::new(),
            at: Instant::now(),
            transfers: HashMap::new(),
            nodes: HashMap::new(),
        }
    }

    /// Slows the writes to each of `replicas` that sends a Data Replica a Shard snapshot they would
    /// outrun, and lets go of the others': their logs hold `held` bytes and entries each, of `most`
    /// in all. `data` tells a Data Replica, one being added among them, from a Search-only one.
    pub(crate) fn look(
        &mut self,
        now: Instant,
        replicas: &[(ShardIdentity, Arc<Replica>)],
        (held, most): ([&[u64]; 2], [u64; 2]),
        data: impl Fn(NodeId) -> bool,
    ) {
        let secs = now
            .duration_since(std::mem::replace(&mut self.at, now))
            .as_secs_f64();
        let (before, mut sending) = (std::mem::take(&mut self.wrote), Vec::new());
        let mut waited = HashSet::new();
        for (i, (shard, replica)) in replicas.iter().enumerate() {
            let (written, held_back) = replica.written();
            waited.extend(held_back.then_some(*shard));
            let known = before.get(shard);
            let fastest = known.map_or(Writes::default(), |(was, fastest)| match held_back {
                true => *fastest,
                false => Writes {
                    bytes: ((written.bytes - was.bytes) / secs).max(fastest.bytes * 0.9),
                    entries: ((written.entries - was.entries) / secs).max(fastest.entries * 0.9),
                },
            });
            self.wrote.insert(*shard, (written, fastest));
            // How fast it is written is known from the second look on.
            let to_data = replica
                .sending()
                .into_iter()
                .filter(|s| known.is_some() && data(s.to));
            sending.extend(to_data.map(|s| (i, (*shard, s.to, s.began), s)));
        }
        self.transfers
            .retain(|key, _| sending.iter().any(|(_, k, _)| k == key));
        let share = |of: usize, least: u64| {
            let mut sizes = held[of].to_vec();
            sending.iter().for_each(|(i, ..)| sizes[*i] = u64::MAX);
            level(sizes, most[of] / 8 * 7).max(least) as f64
        };
        let share = Writes {
            bytes: share(0, LOG_BYTES_KEPT),
            entries: share(1, LEAST_ENTRIES),
        };
        for (_, (_, to, _), _) in &sending {
            self.nodes.entry(*to).or_insert_with(|| Slow {
                allowance: Allowance::new(self.most, now),
                slowed: None,
                short: None,
            });
        }
        let mut rates = HashMap::<usize, Writes>::new();
        for (to, node) in &mut self.nodes {
            let slows = |(key, t): (&Key, &Transfer)| {
                key.1 == *to && t.slows == Slows::Now && waited.contains(&key.0)
            };
            let slowed = self.transfers.iter().any(slows);
            let (left, mut short) = (node.allowance.look(now, slowed), false);
            for (i, key, s) in sending.iter().filter(|(_, key, _)| key.1 == *to) {
                let transfer = self.transfers.entry(*key);
                let transfer = transfer.or_insert_with(Transfer::new);
                let logs = (replicas[*i].1.kept_since(s.entry), share);
                let rate = transfer.look(now, (s.sent, s.files), self.wrote[&key.0].1, logs, left);
                short |= transfer.short;
                if let Some(rate) = rate {
                    let least = rates.entry(*i).or_insert(rate);
                    least.bytes = least.bytes.min(rate.bytes);
                    least.entries = least.entries.min(rate.entries);
                }
            }
            node.tell(Uuid::from_u128(*to), now, slowed, short);
        }
        for (i, (_, replica)) in replicas.iter().enumerate() {
            replica.slow_writes(rates.get(&i).copied());
        }
        metrics::gauge!(SHARDS_SLOWED).set(waited.len() as f64);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MB: f64 = 1e6;
    const GB: f64 = 1e9;

    /// What became of a transfer simulated second by second ([`run`]).
    #[derive(Debug)]
    struct Ended {
        installed: bool,
        /// How long it lasted, and for how much of that its Shard's writes were slowed.
        lasted: u64,
        slowed: u64,
        /// How many times they began to be.
        begun: u64,
        /// The part of its share its log took at the most, and the least rate writes were given, as
        /// a part of theirs.
        filled: f64,
        least: f64,
    }

    /// A transfer of `files` bytes that answers `speed(second)` of them each second, then 4 s for
    /// its end, while clients write `wrote` a second, or what they may; given up once the log takes
    /// its `share`, `allowed` left at its start.
    fn run(
        files: f64,
        speed: impl Fn(u64) -> f64,
        wrote: Writes,
        share: Writes,
        allowed: Duration,
    ) -> Ended {
        let began = Instant::now();
        let mut transfer = Transfer::new();
        let mut allowance = Allowance::new(ALLOWANCE, began);
        allowance.left = allowed;
        let (mut sent, mut kept, mut end) = (0.0, Writes::default(), 0);
        let mut ended = Ended {
            installed: false,
            lasted: 0,
            slowed: 0,
            begun: 0,
            filled: 0.0,
            least: 1.0,
        };
        let (mut slowed, mut was) = (false, false);
        for s in 1..1_000_000 {
            let now = began + Duration::from_secs(s);
            sent = (sent + speed(s)).min(files);
            let left = allowance.look(now, slowed);
            let counts = (sent as u64, files as u64);
            let rate = transfer.look(now, counts, wrote, (kept, share), left);
            let part = rate.map_or(1.0, |r| {
                (r.bytes / wrote.bytes)
                    .min(r.entries / wrote.entries)
                    .min(1.0)
            });
            slowed = part < 1.0;
            ended.begun += u64::from(rate.is_some() && !was);
            was = rate.is_some();
            ended.slowed += u64::from(slowed);
            ended.least = ended.least.min(part);
            kept.bytes += wrote.bytes * part;
            kept.entries += wrote.entries * part;
            ended.filled = (kept.bytes / share.bytes).max(kept.entries / share.entries);
            ended.lasted = s;
            end += u64::from(sent >= files);
            ended.installed = end >= 5;
            if ended.installed || ended.filled > 1.0 {
                return ended;
            }
        }
        panic!("without an end: {ended:?}");
    }

    /// Bytes alone: entries far from their bound.
    fn of(bytes: f64) -> Writes {
        Writes {
            bytes,
            entries: bytes / 290_000.0,
        }
    }

    fn share(bytes: f64) -> Writes {
        Writes {
            bytes,
            entries: 4e6,
        }
    }

    /// A speed that wavers by up to `part` of `mean`, another way for each `seed`.
    fn wavers(mean: f64, part: f64, seed: u64) -> impl Fn(u64) -> f64 {
        move |s| {
            let mut x = (s ^ (seed << 32)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            x = (x ^ (x >> 31)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            mean * (1.0 + part * ((x >> 33) as f64 / (1u64 << 30) as f64 - 1.0))
        }
    }

    /// Writes that fit are left alone; those that do not are slowed by as much as they must be and
    /// no more, and the transfer ends with a quarter of the share left for what follows; those that
    /// would have to be slowed past a tenth, or for longer than the allowance, are not at all, and
    /// the transfer is given up.
    #[test]
    fn writes_are_slowed_by_what_a_transfer_needs_or_not_at_all() {
        let alone = run(
            10.0 * GB,
            |_| 250.0 * MB,
            of(75.0 * MB),
            share(10.0 * GB),
            ALLOWANCE,
        );
        assert!(alone.installed && alone.slowed == 0, "{alone:?}");
        // 100 GB at 250 MB/s is 400 s, in which 75 MB/s would be 30 GB.
        let slowed = run(
            100.0 * GB,
            |_| 250.0 * MB,
            of(75.0 * MB),
            share(10.0 * GB),
            ALLOWANCE,
        );
        assert!(slowed.installed && slowed.begun == 1, "{slowed:?}");
        assert!((0.6..0.8).contains(&slowed.filled), "{slowed:?}");
        assert!((LEAST..0.3).contains(&slowed.least), "{slowed:?}");
        // To 3 GB, a twentieth.
        let hopeless = run(
            100.0 * GB,
            |_| 250.0 * MB,
            of(75.0 * MB),
            share(2.0 * GB),
            ALLOWANCE,
        );
        assert!(!hopeless.installed && hopeless.slowed == 0, "{hopeless:?}");
        // 100 GB at 20 MB/s is 83 minutes.
        let long = run(
            100.0 * GB,
            |_| 20.0 * MB,
            of(4.0 * MB),
            share(10.0 * GB),
            ALLOWANCE,
        );
        assert!(!long.installed && long.slowed == 0, "{long:?}");
        // By entries, each of some 400 bytes, 20,000 a second against a share of 500,000.
        let small = Writes {
            bytes: 8.0 * MB,
            entries: 20_000.0,
        };
        let few = Writes {
            bytes: 10.0 * GB,
            entries: 500_000.0,
        };
        let entries = run(20.0 * GB, |_| 250.0 * MB, small, few, ALLOWANCE);
        assert!(entries.installed && entries.slowed > 60, "{entries:?}");
        assert!(entries.filled < 0.8, "{entries:?}");
    }

    /// A transfer whose speed wavers by a third, a tenth of its writes' rate about what it needs, or
    /// its time about what is left of the allowance: whatever it begins, it slows them once and is
    /// installed. Fails where it begins and lets go at the same point: by turns, then given up.
    #[test]
    fn a_transfer_about_to_need_too_much_begins_once_and_ends_or_does_not_begin() {
        let (mut begun, mut not) = (0, 0);
        for seed in 0..2_000u64 {
            let speed = || wavers(250.0 * MB, 0.33, seed);
            let near = 0.8 + (seed % 20) as f64 * 0.03;
            // 410 s at 7.5 MB/s, a tenth, in three quarters of it, and what it has in hand.
            let by_rate = share(near * 410.0 * 7.5 * MB / DURING * SLACK);
            let rate = run(100.0 * GB, speed(), of(75.0 * MB), by_rate, ALLOWANCE);
            let allowed = Duration::from_secs_f64(near * 410.0 * SLACK);
            let time = run(
                100.0 * GB,
                speed(),
                of(75.0 * MB),
                share(10.0 * GB),
                allowed,
            );
            for ended in [rate, time] {
                assert!(ended.begun <= 1, "seed {seed}: {ended:?}");
                assert!(
                    ended.installed || ended.slowed == 0,
                    "seed {seed}: {ended:?}"
                );
                match ended.begun {
                    0 => not += 1,
                    _ => begun += 1,
                }
            }
        }
        assert!(begun > 1_000 && not > 500, "{begun} begun, {not} not");
    }

    /// A receiver whose speed halves midway is waited for, its Shard's writes slowed further: what a
    /// transfer has in hand as it begins is worth that. One four times slower is not, where there is
    /// no room for it or the allowance is short: its transfer lets go of the writes once, and spends
    /// no more of the allowance before it is given up.
    #[test]
    fn a_receiver_half_as_fast_midway_is_waited_for_and_a_quarter_as_fast_let_go_of_for_good() {
        let slower = |by: f64| move |s| 250.0 * MB / if s < 200 { 1.0 } else { by };
        let short = Duration::from_secs(660);
        for (share, allowed) in [(share(7.0 * GB), ALLOWANCE), (share(20.0 * GB), short)] {
            let half = run(100.0 * GB, slower(2.0), of(75.0 * MB), share, allowed);
            assert!(half.installed && half.begun == 1, "{half:?}");
            assert!(half.least > 0.099, "{half:?}");
            let quarter = run(100.0 * GB, slower(4.0), of(75.0 * MB), share, allowed);
            assert!(!quarter.installed && quarter.begun == 1, "{quarter:?}");
            assert!(quarter.slowed < 225, "slowed on: {quarter:?}");
        }
    }

    /// One that stops answering is let go of within 20 s; one whose install lasts a minute, every
    /// byte sent, is waited for.
    #[test]
    fn a_transfer_that_dies_is_let_go_of_and_one_slow_to_install_is_not() {
        let dies = |s| if s < 100 { 250.0 * MB } else { 0.0 };
        let died = run(100.0 * GB, dies, of(75.0 * MB), share(10.0 * GB), ALLOWANCE);
        assert!(!died.installed && died.slowed <= 120, "{died:?}");
        let (mut now, mut kept) = (Instant::now(), 0.0);
        let mut transfer = Transfer::new();
        for s in 1..=70 {
            now += Duration::from_secs(1);
            let sent = (s * 250).min(2_500) * 1_000_000;
            let held = (of(kept), share(2.0 * GB));
            let rate = transfer.look(now, (sent, 2_500_000_000), of(50.0 * MB), held, ALLOWANCE);
            kept += rate.map_or(50.0 * MB, |r| r.bytes.min(50.0 * MB));
        }
        assert!(kept < 2.0 * GB && transfer.slows == Slows::Now, "{kept}");
    }

    /// An hour in all, spent by the second whichever Shards were slowed, back by 6 minutes an hour
    /// and never past the hour.
    #[test]
    fn an_allowance_is_spent_while_writes_wait_and_refilled_by_six_minutes_an_hour() {
        let start = Instant::now();
        let mut allowance = Allowance::new(ALLOWANCE, start);
        let minutes = |d: Duration| (d.as_secs_f64() / 60.0).round();
        let mut now = start;
        let mut pass = |of: u64, slowed| {
            let mut left = Duration::ZERO;
            for _ in 0..of {
                now += Duration::from_secs(1);
                left = allowance.look(now, slowed);
            }
            minutes(left)
        };
        assert_eq!(pass(3_600, false), 60.0);
        assert_eq!(pass(1_800, true), 33.0, "30 spent, 3 back");
        assert_eq!(pass(3_600, true), 0.0);
        assert_eq!(pass(3_601, false), 6.0);
        assert_eq!(pass(100 * 3_600, false), 60.0);
    }
}
