//! How much a Shard's writes are slowed while it sends a Data Replica a Shard snapshot, so that its
//! Replication WAL does not take its share of its Node's budget first ([`crate::log_budget`];
//! INVARIANTS.md RS5, `docs/design/replication-wal-design.md` section 9, "Backpressure"): the
//! transfer would be given up then, and its group stay one Data Replica short for as long as it is
//! written so fast. Decided once a second, from what the last ones showed: so for none whose writes
//! fill the share in a few seconds.
//!
//! A transfer's first seconds are slow, and all of them are while writes go at full speed: judged by
//! them, it begins to slow writes too late, when only a tenth of their rate is left to them, or never.
//! So in its first ten it begins by its last second, where that was faster, and with nothing in hand
//! ([`BEGINS_WITHIN`]). Where that second was a burst, of a transfer too slow for good, writes are held
//! for nothing for 10 to 20 s: it then lets go, slows none again, and is given up as its Shard fills the
//! share. One that misses by little may hold them to its end.
use crate::log_budget::level;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::log::ShardIdentity;
use thoth_replication::group::{NodeId, Replica, Writes, LEAST_ENTRIES, LOG_BYTES_KEPT};
use thoth_replication::snapshot::Progress;
use uuid::Uuid;

/// The Shards some of whose writes waited in the last second for a Shard snapshot in transfer.
pub const SHARDS_SLOWED: &str = "thoth_replication_shards_slowed";

/// How far back a transfer's speed is measured, from the first look that finds a chunk answered: what
/// passed before is its receiver's start. At that first look it has none: nothing is slowed.
const SPEED_OVER: Duration = Duration::from_secs(10);

/// Before that much of it is known, its last second's speed counts where it is faster, for the begin
/// alone, since a look as long ago as this at the least. The rate and the letting go are by what is
/// known, which a burst sways for no longer than [`SPEED_OVER`]. What writes add a second is measured
/// over no less either.
const LAST: Duration = Duration::from_millis(500);

/// A transfer that its Shard's writes outrun begins to slow them at once, but for its first seconds: so
/// long it waits while it would still fit at their end, even if it took [`SLACK`] squared as long, as
/// one with room for them all looks as if it had none until it is at speed.
const BEGINS_WITHIN: Duration = Duration::from_secs(5);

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

/// A transfer begins to slow writes only where it would end in time even if it took so much longer, in
/// what is left of the allowance and in [`DURING`] of the share; before [`SPEED_OVER`] of its speed is
/// known, where it would if it took no longer, as it is then faster than it looks. It lets go, for good,
/// once it would not at all, by the whole share, at every look for [`SPEED_OVER`] since it began. So
/// one whose speed wavers does not slow writes and let go by turns, nor spend the allowance and then
/// be given up all the same.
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

/// Whether a transfer slows its Shard's writes: begun, where they outrun it, once at the most, as
/// [`SLACK`] says.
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
    /// take [`DURING`] of its share by the transfer's end; `None` to leave them be, as where they add
    /// less already. `sent` of the `files` bytes of its files are answered. The writes added `wrote` a
    /// second before they were slowed; the log holds `kept` of its `share` that no cut may take;
    /// `allowed` is what is left of its Node's allowance.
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
        let past = |(at, _): &(Instant, u64)| now.duration_since(*at);
        let speed = |mark: &(Instant, u64)| (sent - mark.1) as f64 / past(mark).as_secs_f64();
        let (known, mean) = (past(&self.marks[0]), speed(&self.marks[0]));
        // Two looks may come closer than a second, after a disk slow to answer how full it is.
        let last = self
            .marks
            .iter()
            .rev()
            .find(|m| past(m) >= LAST)
            .map_or(0.0, speed);
        if sent >= files {
            self.ending.get_or_insert(now);
        }
        let time_at = |speed: f64| match self.ending {
            Some(since) => now.duration_since(since).max(END).as_secs_f64(),
            None if speed > 0.0 => (files - sent) as f64 / speed + END.as_secs_f64(),
            None => f64::INFINITY,
        };
        let time = time_at(mean);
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
        // Looked at again a second on: writes that come back at once outrun it for that long.
        let most = |time: f64| Writes {
            bytes: room(DURING).bytes / time,
            entries: room(DURING).entries / time,
        };
        let outrun =
            |time: f64| most(time).bytes < wrote.bytes || most(time).entries < wrote.entries;
        let begun = self.slows == Slows::Now;
        self.late = match begun && outrun(time) && !(fits(time, room(1.0)) && spared(time)) {
            true => self.late.or(Some(now)),
            false => None,
        };
        let late = (self.late).is_some_and(|since| now.duration_since(since) >= SPEED_OVER);
        let (time_then, slack) = match known < SPEED_OVER {
            true => (time_at(mean.max(last)), 1.0),
            false => (time, SLACK),
        };
        let waiting = BEGINS_WITHIN.saturating_sub(known).as_secs_f64();
        let room_then = Writes {
            bytes: room(DURING).bytes - wrote.bytes * waiting,
            entries: room(DURING).entries - wrote.entries * waiting,
        };
        let waits = waiting > 0.0 && fits(time_then * SLACK * SLACK, room_then);
        let in_time = fits(time_then * slack, room(DURING)) && spared(time_then * slack);
        self.slows = match self.slows {
            Slows::NotYet if outrun(time_then) && in_time && !waits => Slows::Now,
            Slows::Now if late => Slows::NoMore,
            as_it_was => as_it_was,
        };
        let only_short = fits(time_then, room(1.0)) && !spared(time_then);
        self.short = self.slows != Slows::Now && outrun(time_then) && only_short;
        // Never so little that small writes stop.
        (self.slows == Slows::Now && outrun(time)).then(|| Writes {
            bytes: most(time).bytes.max(least.bytes).max(65_536.0),
            entries: most(time).entries.max(least.entries).max(1.0),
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

/// What writes add a second in their fastest one `lately`, which the last one, `added`, may be; not
/// where one `waited` in it, as it then says what they were held to.
fn fastest(lately: Writes, added: Writes, waited: bool) -> Writes {
    match waited {
        true => lately,
        false => Writes {
            bytes: added.bytes.max(lately.bytes * 0.9),
            entries: added.entries.max(lately.entries * 0.9),
        },
    }
}

/// A transfer, by its Shard, its Replica and when it began.
type Key = (ShardIdentity, NodeId, Instant);

/// What a look finds of a Shard's Replica.
struct Seen {
    shard: ShardIdentity,
    /// What its log took since it opened, and whether a write waited since the last look.
    written: (Writes, bool),
    /// The Shard snapshots it sends Data Replicas, each with what its log holds meanwhile that no cut
    /// may take.
    sending: Vec<(Progress, Writes)>,
}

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
        logs: ([&[u64]; 2], [u64; 2]),
        data: impl Fn(NodeId) -> bool,
    ) {
        let see = |(shard, replica): &(ShardIdentity, Arc<Replica>)| Seen {
            shard: *shard,
            written: replica.written(),
            sending: (replica.sending().into_iter().filter(|s| data(s.to)))
                .map(|s| (s, replica.kept_since(s.entry)))
                .collect(),
        };
        let seen: Vec<Seen> = replicas.iter().map(see).collect();
        let waited = seen.iter().filter(|s| s.written.1).count();
        metrics::gauge!(SHARDS_SLOWED).set(waited as f64);
        for ((_, replica), rate) in replicas.iter().zip(self.decide(now, &seen, logs)) {
            replica.slow_writes(rate);
        }
    }

    /// What the writes to each Shard `seen` are held to until the next look, if to anything.
    fn decide(
        &mut self,
        now: Instant,
        seen: &[Seen],
        (held, most): ([&[u64]; 2], [u64; 2]),
    ) -> Vec<Option<Writes>> {
        let secs = now
            .duration_since(std::mem::replace(&mut self.at, now))
            .max(LAST)
            .as_secs_f64();
        let (before, mut sending) = (std::mem::take(&mut self.wrote), Vec::new());
        let mut waited = HashSet::new();
        for (i, s) in seen.iter().enumerate() {
            let (written, held_back) = s.written;
            waited.extend(held_back.then_some(s.shard));
            let known = before.get(&s.shard);
            let wrote = known.map_or(Writes::default(), |(was, lately)| {
                let added = Writes {
                    bytes: (written.bytes - was.bytes) / secs,
                    entries: (written.entries - was.entries) / secs,
                };
                fastest(*lately, added, held_back)
            });
            self.wrote.insert(s.shard, (written, wrote));
            // How fast it is written is known from the second look on.
            let known = s.sending.iter().filter(|_| known.is_some());
            sending.extend(known.map(|(p, kept)| (i, (s.shard, p.to, p.began), p, *kept)));
        }
        self.transfers
            .retain(|key, _| sending.iter().any(|(_, k, ..)| k == key));
        let share = |of: usize, least: u64| {
            let mut sizes = held[of].to_vec();
            sending.iter().for_each(|(i, ..)| sizes[*i] = u64::MAX);
            level(sizes, most[of] / 8 * 7).max(least) as f64
        };
        let share = Writes {
            bytes: share(0, LOG_BYTES_KEPT),
            entries: share(1, LEAST_ENTRIES),
        };
        for (_, (_, to, _), ..) in &sending {
            self.nodes.entry(*to).or_insert_with(|| Slow {
                allowance: Allowance::new(self.most, now),
                slowed: None,
                short: None,
            });
        }
        let mut rates = vec![None::<Writes>; seen.len()];
        for (to, node) in &mut self.nodes {
            let slows = |(key, t): (&Key, &Transfer)| {
                key.1 == *to && t.slows == Slows::Now && waited.contains(&key.0)
            };
            let slowed = self.transfers.iter().any(slows);
            let (left, mut short) = (node.allowance.look(now, slowed), false);
            for (i, key, p, kept) in sending.iter().filter(|(_, key, ..)| key.1 == *to) {
                let transfer = self.transfers.entry(*key);
                let transfer = transfer.or_insert_with(Transfer::new);
                let (sent, wrote) = ((p.sent, p.files), self.wrote[&key.0].1);
                let rate = transfer.look(now, sent, wrote, (*kept, share), left);
                short |= transfer.short;
                if let Some(rate) = rate {
                    let least = rates[*i].get_or_insert(rate);
                    least.bytes = least.bytes.min(rate.bytes);
                    least.entries = least.entries.min(rate.entries);
                }
            }
            node.tell(Uuid::from_u128(*to), now, slowed, short);
        }
        rates
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MB: f64 = 1e6;
    const GB: f64 = 1e9;

    /// What became of a transfer simulated second by second ([`run`]).
    #[derive(Debug, Default)]
    struct Ended {
        installed: bool,
        /// How long it lasted, for how much of that its Shard's writes were held to a rate, however
        /// high, and for how much some waited.
        lasted: u64,
        held: u64,
        waited: u64,
        /// How many times it began to slow them, and when last.
        begun: u64,
        since: u64,
        /// The part of its share its log took at the most, and the least rate writes were given, as
        /// a part of what they asked.
        filled: f64,
        least: f64,
        /// Whether the operator was told anything.
        told: bool,
    }

    /// A transfer of `files` bytes that answers `speed(second)` of them each second, then 4 s for
    /// its end, while clients write `wants(second)`, or what they may; given up once the log takes
    /// its `share`, `allowed` left at its start. Each second's rate is [`Slowing::decide`]'s, and
    /// the allowance is spent by the seconds in which a write waited, and by no other.
    fn run(
        files: f64,
        speed: impl Fn(u64) -> f64,
        wants: impl Fn(u64) -> Writes,
        share: Writes,
        allowed: Duration,
    ) -> Ended {
        run_by(files, |s, _| speed(s), wants, share, allowed)
    }

    /// [`run`], the speed told whether writes are held too.
    fn run_by(
        files: f64,
        speed: impl Fn(u64, bool) -> f64,
        wants: impl Fn(u64) -> Writes,
        share: Writes,
        allowed: Duration,
    ) -> Ended {
        const TO: NodeId = 7;
        let began = Instant::now();
        let shard = ShardIdentity {
            tenant_id: 1,
            collection_id: 1,
            shard_id: 0,
        };
        let mut slowing = Slowing::new(ALLOWANCE);
        let mut allowance = Allowance::new(ALLOWANCE, began);
        allowance.left = allowed;
        slowing.nodes.insert(
            TO,
            Slow {
                allowance,
                slowed: None,
                short: None,
            },
        );
        // An eighth is for what is written until the next cut.
        let budget = [share.bytes, share.entries].map(|of| (of / 7.0 * 8.0) as u64);
        let look = |slowing: &mut Slowing, now, written, sending| {
            let seen = Seen {
                shard,
                written,
                sending,
            };
            slowing.decide(now, &[seen], ([&[0], &[0]], budget))[0]
        };
        assert_eq!(look(&mut slowing, began, Default::default(), vec![]), None);
        let (mut sent, mut kept, mut end) = (0.0, Writes::default(), 0);
        let (mut rate, mut slows) = (None::<Writes>, Slows::NotYet);
        let mut left = allowed.as_secs_f64();
        let mut ended = Ended {
            least: 1.0,
            ..Default::default()
        };
        for s in 1..1_000_000 {
            let (now, asked) = (began + Duration::from_secs(s), wants(s));
            let part = rate.map_or(1.0, |r| {
                let part = (r.bytes / asked.bytes).min(r.entries / asked.entries);
                part.min(1.0)
            });
            let waited = part < 1.0;
            kept.bytes += asked.bytes * part;
            kept.entries += asked.entries * part;
            ended.held += u64::from(rate.is_some());
            ended.waited += u64::from(waited);
            ended.least = ended.least.min(part);
            ended.filled = (kept.bytes / share.bytes).max(kept.entries / share.entries);
            ended.lasted = s;
            end += u64::from(sent >= files);
            ended.installed = end >= 5;
            if ended.installed || ended.filled > 1.0 {
                return ended;
            }
            sent = (sent + speed(s, rate.is_some())).min(files);
            let progress = Progress {
                to: TO,
                began,
                entry: 0,
                files: files as u64,
                sent: sent as u64,
            };
            rate = look(&mut slowing, now, (kept, waited), vec![(progress, kept)]);
            let node = &slowing.nodes[&TO];
            left = (left + 0.1).min(3_600.0) - f64::from(u8::from(waited));
            left = left.max(0.0);
            let found = node.allowance.left.as_secs_f64();
            assert!((found - left).abs() < 0.01, "{found} s left: {ended:?}");
            ended.told |= node.slowed.is_some() || node.short.is_some();
            let transfer = slowing.transfers.values().next().unwrap();
            if slows != Slows::Now && transfer.slows == Slows::Now {
                (ended.begun, ended.since) = (ended.begun + 1, s);
            }
            slows = transfer.slows;
        }
        panic!("without an end: {ended:?}");
    }

    /// Bytes alone, entries far from their bound: each second, by [`steady`].
    fn of(bytes: f64) -> Writes {
        Writes {
            bytes,
            entries: bytes / 290_000.0,
        }
    }

    fn steady(writes: Writes) -> impl Fn(u64) -> Writes {
        move |_| writes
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
            steady(of(75.0 * MB)),
            share(10.0 * GB),
            ALLOWANCE,
        );
        assert!(alone.installed && alone.held == 0, "{alone:?}");
        // 100 GB at 250 MB/s is 400 s, in which 75 MB/s would be 30 GB.
        let slowed = run(
            100.0 * GB,
            |_| 250.0 * MB,
            steady(of(75.0 * MB)),
            share(10.0 * GB),
            ALLOWANCE,
        );
        assert!(slowed.installed && slowed.begun == 1, "{slowed:?}");
        assert!(slowed.told, "{slowed:?}");
        assert!((0.6..0.8).contains(&slowed.filled), "{slowed:?}");
        assert!((LEAST..0.3).contains(&slowed.least), "{slowed:?}");
        // To 3 GB, a twentieth.
        let hopeless = run(
            100.0 * GB,
            |_| 250.0 * MB,
            steady(of(75.0 * MB)),
            share(2.0 * GB),
            ALLOWANCE,
        );
        assert!(!hopeless.installed && hopeless.held == 0, "{hopeless:?}");
        // 100 GB at 20 MB/s is 83 minutes.
        let long = run(
            100.0 * GB,
            |_| 20.0 * MB,
            steady(of(4.0 * MB)),
            share(10.0 * GB),
            ALLOWANCE,
        );
        assert!(!long.installed && long.held == 0, "{long:?}");
        assert!(long.told, "that too little is left: {long:?}");
        // By entries, each of some 400 bytes, 20,000 a second against a share of 500,000.
        let small = Writes {
            bytes: 8.0 * MB,
            entries: 20_000.0,
        };
        let few = Writes {
            bytes: 10.0 * GB,
            entries: 500_000.0,
        };
        let entries = run(20.0 * GB, |_| 250.0 * MB, steady(small), few, ALLOWANCE);
        assert!(entries.installed && entries.waited > 60, "{entries:?}");
        assert!(entries.filled < 0.8, "{entries:?}");
    }

    /// A transfer with room for all its Shard is written holds no write to a rate, however high, and
    /// the operator is told nothing; nor where little is left of the allowance, and the transfer lasts
    /// for hours. Fails with writes held as soon as the transfer fits, and with a short allowance
    /// told of whatever the writes.
    #[test]
    fn a_transfer_with_room_for_the_writes_holds_none_spends_nothing_and_tells_nothing() {
        let minute = Duration::from_secs(60);
        for (files, speed, writes, allowed) in [
            (10.0 * GB, 250.0 * MB, 75.0 * MB, ALLOWANCE),
            (1.0 * GB, 250.0 * MB, 75.0 * MB, ALLOWANCE),
            (100.0 * GB, 10.0 * MB, 0.5 * MB, minute),
            (100.0 * GB, 250.0 * MB, 0.0, minute),
        ] {
            let ample = run(
                files,
                |_| speed,
                steady(of(writes)),
                share(10.0 * GB),
                allowed,
            );
            assert!(ample.installed && ample.held == 0, "{ample:?}");
            assert!(!ample.told, "{ample:?}");
        }
        // Nor where its first seconds are slow, in which it looks as if it had none: single documents on
        // a host that writes 3,000 a second, 1 in 100 held at the most.
        let mut held = 0;
        for seed in 0..1_000 {
            let (start, then) = (wavers(30.0 * MB, 0.66, seed), wavers(85.0 * MB, 0.33, seed));
            let speed = |s| if s <= seed % 5 { start(s) } else { then(s) };
            let writes = steady(of(6.4 * MB));
            let ended = run(3.4 * GB, speed, writes, share(560.0 * MB), ALLOWANCE);
            held += u64::from(ended.held > 0);
        }
        assert!(held <= 10, "{held} of 1,000 held for nothing");
    }

    /// Clients that write for some seconds, then none or a tenth for some: each burst is unheld for
    /// the second it takes to be seen, and the log takes no more than its share for that, the
    /// transfer always installed. And ones that ease for good while they are held are let go of as they
    /// have room, not at the transfer's end.
    #[test]
    fn writes_that_come_and_go_do_not_outrun_a_transfer_between_two_looks() {
        for seed in 0..500u64 {
            let (on, off) = (1 + seed % 7, 1 + seed % 31);
            let quiet = if seed % 2 == 0 { 0.0 } else { 7.5 * MB };
            let bursts = move |s: u64| match s % (on + off) < on {
                true => of(75.0 * MB),
                false => of(quiet),
            };
            // 83 s, in which 75 MB/s would be 6.2 GB.
            let speed = wavers(250.0 * MB, 0.2, seed);
            let ended = run(20.0 * GB, speed, bursts, share(3.0 * GB), ALLOWANCE);
            assert!(
                ended.installed && ended.begun <= 1,
                "seed {seed}: {ended:?}"
            );
        }
        let eases = |s| of(if s < 20 { 75.0 * MB } else { 5.0 * MB });
        let eased = run(20.0 * GB, |_| 250.0 * MB, eases, share(3.0 * GB), ALLOWANCE);
        assert!(eased.installed && eased.begun == 1, "{eased:?}");
        assert!(eased.held < 40 && eased.lasted > 80, "{eased:?}");
    }

    /// A transfer whose speed wavers by a third, slow for up to its first 8 seconds, a tenth of its
    /// writes' rate about what it needs, or its time about what is left of the allowance; and a short
    /// one: whatever it begins, it slows them once and is installed. Fails where it begins and lets go
    /// at the same point, by turns, then given up; and where those first seconds count against it once
    /// it has begun.
    #[test]
    fn a_transfer_about_to_need_too_much_begins_once_and_ends_or_does_not_begin() {
        let (mut begun, mut not) = (0, 0);
        for seed in 0..2_000u64 {
            let speed = |mean| {
                let wavers = wavers(mean, 0.33, seed);
                let (slow, part) = (seed % 9, 0.05 + (seed % 7) as f64 * 0.05);
                move |s| wavers(s) * if s <= slow { part } else { 1.0 }
            };
            let near = 0.8 + (seed % 20) as f64 * 0.03;
            // 410 s at 7.5 MB/s, a tenth, in three quarters of it, and what it has in hand.
            let by_rate = share(near * 410.0 * 7.5 * MB / DURING * SLACK);
            let rate = run(
                100.0 * GB,
                speed(250.0 * MB),
                steady(of(75.0 * MB)),
                by_rate,
                ALLOWANCE,
            );
            let allowed = Duration::from_secs_f64(near * 410.0 * SLACK);
            let time = run(
                100.0 * GB,
                speed(250.0 * MB),
                steady(of(75.0 * MB)),
                share(10.0 * GB),
                allowed,
            );
            let short = run(
                3.4 * GB,
                speed(150.0 * MB),
                steady(of(34.0 * MB)),
                share((300.0 + (seed % 31) as f64 * 10.0) * MB),
                ALLOWANCE,
            );
            for ended in [rate, time, short] {
                assert!(ended.begun <= 1, "seed {seed}: {ended:?}");
                assert!(ended.installed || ended.held == 0, "seed {seed}: {ended:?}");
                match ended.begun {
                    0 => not += 1,
                    _ => begun += 1,
                }
            }
        }
        assert!(begun > 1_000 && not > 500, "{begun} begun, {not} not");
    }

    /// A transfer slow in its first seconds, as three seen on one machine were, is installed.
    #[test]
    fn a_transfer_slow_to_start_slows_writes_before_it_is_too_late() {
        for seen in [
            &[4.0, 34.0, 156.0][..],
            &[4.0, 33.0, 50.0][..],
            &[4.0, 27.0, 36.0, 104.0][..],
        ] {
            let speed = |s: u64| MB * seen.get(s as usize - 1).unwrap_or(&150.0);
            let writes = steady(of(34.0 * MB));
            let ended = run(3.4 * GB, speed, writes, share(420.0 * MB), ALLOWANCE);
            assert!(ended.installed && ended.begun == 1, "{seen:?}: {ended:?}");
        }
    }

    /// One whose writes fill the share in 6 to 10 s, which are held before there is no room left: it is
    /// installed wherever a tenth of them from its 6th second on would leave it the room. Fails where it
    /// waits for as long as it would fit if it began at once.
    #[test]
    fn a_transfer_whose_share_fills_in_seconds_does_not_wait_until_it_is_full() {
        let writes = Writes {
            bytes: 75.0 * MB,
            entries: 5_000.0,
        };
        let share = |bytes: f64, entries: f64| Writes {
            bytes: bytes * writes.bytes,
            entries: entries * writes.entries,
        };
        let (mut savable, mut lost) = (0, Vec::new());
        for lasts in 4..=30 {
            for fills in 12..=20 {
                let (lasts, fills) = (f64::from(lasts), f64::from(fills) / 2.0);
                if 6.0 + 0.1 * (lasts + 3.0 - 6.0).max(0.0) > fills {
                    continue;
                }
                savable += 1;
                // By bytes, then by entries.
                for share in [share(fills, 1e3), share(1e3, fills)] {
                    let files = lasts * 250.0 * MB;
                    let ended = run(files, |_| 250.0 * MB, steady(writes), share, ALLOWANCE);
                    lost.extend((!ended.installed).then_some((lasts, share)));
                }
            }
        }
        assert!(
            savable > 100 && lost.is_empty(),
            "{savable}, lost: {lost:?}"
        );
    }

    /// One slow for as long as writes go at full speed, and some three times faster once they are held,
    /// as on another machine, where the begin fell 2 to 22 s on and at 22 s left the writes a tenth:
    /// whatever its speed and theirs waver by, it begins within 10 s, nearly always within 7, and is
    /// installed. Fails by its speed since it began alone, and with a begin that has time in hand.
    #[test]
    fn a_transfer_slow_while_writes_go_at_full_speed_begins_to_slow_them_within_seconds() {
        for (slow, of_300) in [(20.0, 290), (30.0, 300), (45.0, 300)] {
            let (mut installed, mut soon) = (0, 0);
            for seed in 0..300 {
                let free = wavers(slow * MB, 0.5, seed);
                let held = wavers(95.0 * MB, 0.33, seed);
                let writes = wavers(30.0 * MB, 0.35, seed + 777);
                let speed = |s, is_held| match is_held {
                    true => held(s),
                    false => free(s),
                };
                // 1 GiB, and the eighth it is cut to less.
                let share = share(939.5 * MB);
                let ended = run_by(3.4 * GB, speed, |s| of(writes(s)), share, ALLOWANCE);
                assert!(ended.since <= 10, "{slow} MB/s, seed {seed}: {ended:?}");
                installed += u64::from(ended.installed);
                soon += u64::from(ended.begun == 1 && ended.since <= 7);
            }
            assert!(installed >= of_300, "{slow} MB/s: {installed} of 300");
            assert!(soon >= 270, "{slow} MB/s: {soon} of 300 within 7 s");
        }
    }

    /// What that costs where the second was a burst, of a transfer too slow for good: it holds writes
    /// for 20 s at the most, 10 in which the burst counts in its speed and 10 of looks that say it is
    /// late, and no more after; and past its first ten seconds one second alone begins nothing. Fails
    /// where it never lets go, and where the last second counts for good.
    #[test]
    fn a_burst_of_a_transfer_too_slow_for_good_holds_writes_for_20_s_at_the_most_and_once() {
        let mut for_nothing = Vec::new();
        for slow in [2.0, 5.0, 10.0, 15.0, 20.0, 30.0] {
            for at in 2..=14 {
                for burst in [100.0, 200.0, 500.0, 1_000.0] {
                    let speed = |s| MB * if s == at { burst } else { slow };
                    let writes = steady(of(34.0 * MB));
                    let ended = run(3.4 * GB, speed, writes, share(420.0 * MB), ALLOWANCE);
                    assert!(ended.begun <= 1, "{ended:?}");
                    if !ended.installed && ended.begun == 1 {
                        for_nothing.push(ended.held);
                    }
                }
            }
        }
        let most = for_nothing.iter().max();
        assert!(
            for_nothing.len() > 50 && most <= Some(&20),
            "{for_nothing:?}"
        );
        let speed = |s| MB * if s == 20 { 150.0 } else { 30.0 };
        let writes = steady(of(34.0 * MB));
        let later = run(34.0 * GB, speed, writes, share(4.2 * GB), ALLOWANCE);
        assert!(later.begun == 0, "{later:?}");
    }

    /// Two looks may come close to each other, where the disk was slow to say how full it is: a chunk
    /// answered between them is no speed. Fails with the last second taken from the last look, and with
    /// what was written measured over no time.
    #[test]
    fn a_chunk_answered_between_two_looks_close_to_each_other_is_no_speed() {
        let (began, mut transfer) = (Instant::now(), Transfer::new());
        for (at, sent) in (1..=8).map(|s| (s * 1_000, 2 + 2 * s)).chain([(8_010, 19)]) {
            let (now, sent) = (began + Duration::from_millis(at), sent * MB as u64);
            let logs = (of(70.0 * MB), share(420.0 * MB));
            let files = (3.4 * GB) as u64;
            let rate = transfer.look(now, (sent, files), of(34.0 * MB), logs, ALLOWANCE);
            assert!(rate.is_none(), "{at} ms: {rate:?}");
        }
        // Nor is what was written between them: at one instant, a speed without end, kept for good.
        let (mut slowing, now) = (Slowing::new(ALLOWANCE), Instant::now());
        let shard = ShardIdentity {
            tenant_id: 1,
            collection_id: 1,
            shard_id: 0,
        };
        for written in [of(0.0), of(MB)] {
            let (written, sending) = ((written, false), Vec::new());
            let seen = Seen {
                shard,
                written,
                sending,
            };
            slowing.decide(now, &[seen], ([&[0], &[0]], [1, 1]));
        }
        assert!(slowing.wrote[&shard].1.bytes <= 2.0 * MB);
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
            let half = run(
                100.0 * GB,
                slower(2.0),
                steady(of(75.0 * MB)),
                share,
                allowed,
            );
            assert!(half.installed && half.begun == 1, "{half:?}");
            assert!(half.least > 0.099, "{half:?}");
            let quarter = run(
                100.0 * GB,
                slower(4.0),
                steady(of(75.0 * MB)),
                share,
                allowed,
            );
            assert!(!quarter.installed && quarter.begun == 1, "{quarter:?}");
            assert!(quarter.held < 225, "slowed on: {quarter:?}");
        }
    }

    /// One that stops answering is let go of within 20 s; one whose install lasts a minute, every
    /// byte sent, is waited for.
    #[test]
    fn a_transfer_that_dies_is_let_go_of_and_one_slow_to_install_is_not() {
        let dies = |s| if s < 100 { 250.0 * MB } else { 0.0 };
        let died = run(
            100.0 * GB,
            dies,
            steady(of(75.0 * MB)),
            share(10.0 * GB),
            ALLOWANCE,
        );
        assert!(!died.installed && died.held <= 120, "{died:?}");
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
