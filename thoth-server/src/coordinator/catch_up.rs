//! A Move's catch-up (clustering design section 8, step 3). Once the Catalog records the copy
//! and the destination's Replica is open, the source ships its Canonical log from where the copy
//! ends, and the destination appends the frames as they are, at the Seqs they carry (CL10). The
//! source sends them as its log stores them, unparsed (`Shard::ship_frames`); the destination
//! decodes each, its CRCs and content checked, before it appends them. The
//! destination asks for the log past the Seq its Replica holds ([`ShardRequest::ShipLog`]), a
//! part at a time, each asked before the one before is checked and appended, and names the Seq
//! it holds durably: the source moves the Move's retention pin to follow it (CL9), off the ask's
//! path, so compaction waits only for what is not shipped yet. The source takes the Shard's
//! writes throughout, and ships nothing while the Move's releases refuse it, but the tail of a
//! source fenced (`hand_over::waits_for_release`, `thoth-ng-yyyx.137`). The hand-over
//! (`hand_over.rs`) starts once the destination holds the log to within a part of the source's
//! end, or once [`GAINLESS_PARTS`] parts in a row leave it no closer to that end than it came, as
//! when the source is written faster than the destination appends; then it ships the tail the
//! source committed before its fence, which ends.
//!
//! The parts go at the Move's pace, as its copy does (`bootstrap.rs`, `thoth-ng-93ez`), but for
//! the tail, which the Shard's writes wait for: each part takes its bytes once here. A paced part
//! that leaves the destination no closer than it came means that the source is written faster
//! than the pace lets it read, so the rest goes unpaced, as an unpaced catch-up from there, and
//! the pace never keeps a destination from catching up on writes an unpaced one keeps up with.
//!
//! [`ShardRequest::ShipLog`]: crate::shard_service::ShardRequest::ShipLog
use super::hand_over::waits_for_release;
use super::route::{fenced, locate};
use super::{lock, ApiError, Coordinator};
use crate::catalog::MoveStep;
use crate::file_copy::{self, CALL_WAIT};
use crate::shard_service::ShardClient;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thoth_engine::log::{Shard, ShardIdentity, ShipTimes};
use thoth_format::LogRecord;

/// The bytes of Puts past which the source ships no more Batches in a part of its log: a file
/// copy's chunk. Small in tests, so that a destination behind by more than a few writes catches
/// up in several parts.
pub(super) const PART_BYTES: u64 = if cfg!(test) {
    4 << 10
} else {
    file_copy::CHUNK_BYTES as u64
};

/// The parts of the log in a row, each leaving the destination no closer to the source's end
/// than it came, after which it hands over though more than a part behind: the source's writes
/// outrun its appends, and only the fence stops them.
const GAINLESS_PARTS: u32 = 8;

/// How close a catch-up has come to its source's end, part after part.
#[derive(Debug, PartialEq)]
struct Closing {
    /// Whether the next part goes at the Move's pace.
    paced: bool,
    /// The fewest Seqs a part left the destination behind that end, and the parts in a row
    /// since that left it no closer.
    closest: u64,
    gainless: u32,
}

impl Closing {
    fn new(paced: bool) -> Self {
        Self {
            paced,
            closest: u64::MAX,
            gainless: 0,
        }
    }

    /// Counts a part that left the destination `behind` the source's end: whether the catch-up
    /// ends, within a part of that end or [`GAINLESS_PARTS`] parts in a row no closer. A paced
    /// part no closer means the source's writes outrun the pace: the rest goes unpaced, counted
    /// afresh, as an unpaced catch-up from there would.
    fn part(&mut self, behind: u64) -> bool {
        if self.paced && behind >= self.closest {
            *self = Self::new(false);
        }
        (self.closest, self.gainless) = match behind < self.closest {
            true => (behind, 0),
            false => (self.closest, self.gainless + 1),
        };
        behind == 0 || self.gainless == GAINLESS_PARTS
    }
}

/// A retention pin followed off its asks' path ([`Coordinator::follow_pin`]): the Collection
/// and Shard of the Replica holding it, and its holder.
pub(super) type PinKey = (u128, u32, String);

/// Takes a pin out of [`Coordinator::pins`] if its thread panics. Its every other end takes it
/// out under the lock it decided under, so that an ask meanwhile either raises the Seq the
/// thread follows next or starts another: a removal on any end could take out the next one's.
struct Unwinding<'a>(&'a Mutex<BTreeMap<PinKey, u64>>, PinKey);

impl Drop for Unwinding<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            lock(self.0).remove(&self.1);
        }
    }
}

/// The frames one after the other in `bytes`.
pub(super) fn records(mut bytes: &[u8]) -> Result<Vec<LogRecord>, String> {
    let mut records = Vec::new();
    while !bytes.is_empty() {
        let (r, len) = LogRecord::decode(bytes).map_err(|e| format!("a frame shipped: {e}"))?;
        records.push(r);
        bytes = &bytes[len..];
    }
    Ok(records)
}

impl Coordinator {
    /// The source's side of Move `move_id`'s catch-up of Shard `identity`
    /// ([`ShardRequest::ShipLog`]): the frames of its log from Seq `from`, whole Batches up to
    /// about a part's bytes, as its log stores them (`Shard::ship_frames`), and its committed Seq
    /// before it read them. The destination, which decodes and checks them, holds the
    /// log through `held` durably, so the Move's pin follows it there, never past `from - 1`,
    /// once they are read and off the ask's path ([`Self::follow_pin`]). Refused naming this
    /// Node's Catalog version unless it lists the Move from here at its catch-up, so a source an
    /// abort made the Primary Replica again ships nothing more; and, not fenced yet,
    /// [`ApiError::MoveRefused`] while the Move's releases refuse it ([`waits_for_release`]):
    /// a source fenced ships the tail whatever they are, as the Shard's writes wait on it.
    /// Blocking.
    ///
    /// [`ShardRequest::ShipLog`]: crate::shard_service::ShardRequest::ShipLog
    pub(super) fn ship_log(
        self: &Arc<Self>,
        identity: ShardIdentity,
        move_id: u64,
        (from, held): (u64, u64),
    ) -> Result<(Vec<u8>, u64), ApiError> {
        let catalog = self.catalog.snapshot();
        let misrouted = || ApiError::Misrouted(catalog.version);
        let (c, at) = locate(&catalog, identity).ok_or_else(misrouted)?;
        let m = (c.shards[at].moving.as_ref()).filter(|m| {
            m.id == move_id && m.source == self.node_id() && m.step == MoveStep::CatchUp
        });
        let m = m.ok_or_else(misrouted)?;
        let host = self.service.shard(identity)?;
        if !fenced(&host, c.shards[at].primary_term) {
            if let Some(why) = waits_for_release(&catalog, m, self.release()) {
                return Err(ApiError::MoveRefused(why));
            }
        }
        let failed =
            |e: String| ApiError::Internal(format!("shipping the log for Move {move_id}: {e}"));
        // Its committed Seq, which a copy under the outside commit commits through (CL6): the
        // durable one but under an outside commit, whose In-sync set may lack the rest yet.
        let end = host.shard.committed_seq();
        let frames = host.shard.ship_frames(from, PART_BYTES);
        let held = held.min(from.saturating_sub(1));
        self.follow_pin((identity, &host.shard), m.holder(), held);
        Ok((frames.map_err(|e| failed(e.to_string()))?, end))
    }

    /// Moves `holder`'s pin on `shard`, the Replica here of Shard `identity`, a Move's or a
    /// Secondary Replica's, onto the Seq `held` the Replica it is held for holds durably
    /// (`Shard::follow_retention_pin`, CL9), on a thread of its own, so that no ask waits on its
    /// publish (thoth-ng-yyyx.98). One publish at a time per pin: the asks meanwhile only raise
    /// the Seq the next follows, so the pin trails the newest `held` an ask named by at most the
    /// parts asked during one publish. An ask that finds none under way starts one only if the
    /// pin would rise (`Shard::retention_pin_rises`): most parts end inside a Pack
    /// (thoth-ng-yyyx.123). The thread holds this Coordinator, which is not dropped before it
    /// ends, and the Replica only across a publish, taken from its host each time: none starts
    /// on a Replica the retire or [`Self::close`] took out, and both wait for the one under way.
    /// A publish that lands after the pin's release, at an abort, is refused. Whatever ends the
    /// thread, a panic too, takes the pin out of `pins`, so the next ask starts another and
    /// `close` does not wait on it.
    pub(super) fn follow_pin(
        self: &Arc<Self>,
        (identity, shard): (ShardIdentity, &Shard),
        holder: String,
        held: u64,
    ) {
        let key: PinKey = (identity.collection_id, identity.shard_id, holder.clone());
        let mut pins = lock(&self.pins);
        if let Some(next) = pins.get_mut(&key) {
            *next = held.max(*next);
            return;
        }
        if !shard.retention_pin_rises(&holder, held) {
            return;
        }
        pins.insert(key.clone(), held);
        drop(pins);
        let this = Arc::clone(self);
        let follow = move || {
            let _unwinding = Unwinding(&this.pins, key.clone());
            loop {
                let held = lock(&this.pins)[&key];
                let Ok(host) = this.service.shard(identity) else {
                    lock(&this.pins).remove(&key);
                    return;
                };
                let followed = host.shard.follow_retention_pin(&holder, held);
                drop(host);
                let cut = followed.map_err(|e| e.to_string()).and_then(|f| match f {
                    Some(_) => {
                        (this.fs.crash_point("move.pin_followed")).map_err(|e| e.to_string())
                    }
                    None => Ok(()),
                });
                let mut pins = lock(&this.pins);
                if cut.is_ok() && pins[&key] > held {
                    continue;
                }
                pins.remove(&key);
                if let Err(cause) = cut {
                    tracing::warn!(
                        shard = identity.shard_id,
                        holder,
                        cause,
                        "a retention pin was not moved onto what the Replica it is held for holds"
                    );
                }
                return;
            }
        };
        let thread = std::thread::Builder::new().name("thoth-move-pin".into());
        thread.spawn(follow).expect("a thread for a retention pin");
    }

    /// The destination's side of Move `move_id`'s catch-up of Shard `identity`: appends the log
    /// of the source `client` reaches past the Seq the Replica here holds, part after part, each
    /// asked before the one before is checked and appended, until that Replica holds it through
    /// `through`; or, with none, through the source's end when it last answered, or as close to it
    /// as [`GAINLESS_PARTS`] parts in a row bring it, or as far as it came when the source refuses
    /// a part for the Move's releases; then the Seq it holds. Raises the Move's progress at each
    /// part appended. The Replica is held only while a part is appended, never across a call to
    /// the source alone: a reconcile removing it here would wait on it. Logs,
    /// once caught up, where its parts' time went: the asks, the decoding, each step of the
    /// appends (`ShipTimes`), and the time an append done waited for the next part.
    pub(super) fn catch_up(
        &self,
        rt: &tokio::runtime::Runtime,
        client: &ShardClient,
        identity: ShardIdentity,
        move_id: u64,
        through: Option<u64>,
    ) -> Result<u64, String> {
        let replica = || self.service.shard(identity).map_err(|e| e.to_string());
        let mut held = replica()?.shard.durable_seq();
        if through.is_some_and(|t| held >= t) {
            return Ok(held);
        }
        let pace = &*self.pace(move_id);
        // The part from Seq `from`, the Replica here holding the log through `held` durably,
        // its bytes taken from the pace if `paced`.
        let ask = |from: u64, held: u64, paced: bool| async move {
            let asking = Instant::now();
            let asked = client.ship_log(identity, move_id, (from, held));
            let asked = tokio::time::timeout(CALL_WAIT, asked).await;
            let asked = asked.map_err(|_| format!("no part of the log within {CALL_WAIT:?}"))?;
            let (bytes, end) = match asked {
                // Refused for the Move's releases: nothing more for now. The source refuses its
                // hand-over alike, where the Move waits (`hand_over.rs`).
                Err(ApiError::MoveRefused(_)) => (Vec::new(), 0),
                asked => asked.map_err(|e| format!("the source's log: {e}"))?,
            };
            let asked = asking.elapsed();
            if paced {
                pace.take(bytes.len() as u64).await;
            }
            let decoding = Instant::now();
            let records = records(&bytes)?;
            Ok::<_, String>((records, end, bytes.len(), (asked, decoding.elapsed())))
        };
        // Never the tail, which the Shard's writes wait for.
        let mut closing = Closing::new(through.is_none() && pace.paces());
        let mut part = rt.block_on(ask(held + 1, held, closing.paced));
        let (started, first, mut parts, mut shipped) = (Instant::now(), held, 0, 0);
        // Each part's append, where it spent its time; the asks' round trips and the parts'
        // decoding; the time an append done waited for the next part.
        let (mut times, mut waited) = (Vec::new(), Duration::ZERO);
        let (mut asked, mut decoded) = (Duration::ZERO, Duration::ZERO);
        loop {
            if self.stopping().is_some() {
                return Err("the Node stops".into());
            }
            let (records, end, bytes, (asking, decoding)) = part?;
            (asked, decoded) = (asked + asking, decoded + decoding);
            let Some(last) = records.last().map(|r| r.seq) else {
                let Some(t) = through else {
                    // Its log all here, a copy under the outside commit commits what its source
                    // committed since its last part, not at the next write's (CL6).
                    let shard = replica()?;
                    let to = end.min(held);
                    if shard.shard.replica().outside_commit && to > shard.shard.committed_seq() {
                        let committed = rt.block_on(shard.shard.commit_through(to));
                        committed.map_err(|e| format!("committing it: {e}"))?;
                    }
                    return Ok(held);
                };
                return Err(format!("the source's log ends at Seq {held}, before {t}"));
            };
            let ends = match through {
                Some(t) => last >= t,
                None => closing.part(end.saturating_sub(last)),
            };
            let shard = replica()?;
            // Let go once appended, though the next part may still be on its way.
            let append = async move {
                let appended = shard.shard.append_shipped_timed(records).await;
                let appended = appended.map_err(|e| format!("appending the source's log: {e}"));
                // A copy under the outside commit commits what its source did, which its
                // source's In-sync set holds (CL6).
                let committing = shard.shard.replica().outside_commit;
                let appended = match appended {
                    Ok((seq, took)) if committing && end.min(seq) > shard.shard.committed_seq() => {
                        let committed = shard.shard.commit_through(end.min(seq)).await;
                        let committed = committed.map_err(|e| format!("committing it: {e}"));
                        committed.map(|_| (seq, took))
                    }
                    appended => appended,
                };
                (appended, Instant::now())
            };
            let ((appended, done), next_at);
            ((appended, done), (part, next_at)) = match ends {
                true => {
                    let (appended, done) = rt.block_on(append);
                    let none = Ok((Vec::new(), end, 0, Default::default()));
                    ((appended, done), (none, done))
                }
                false => {
                    let next = ask(last + 1, held, closing.paced);
                    let next = async { (next.await, Instant::now()) };
                    // The ask goes out first, before this part's checks hold the thread.
                    let (next, appended) =
                        rt.block_on(async { tokio::join!(biased; next, append) });
                    (appended, next)
                }
            };
            let (seq, took) = appended?;
            (held, waited) = (seq, waited + next_at.saturating_duration_since(done));
            times.push(took);
            self.progressed(move_id);
            self.appended(move_id);
            (parts, shipped) = (parts + 1, shipped + bytes);
            if ends {
                // Once per backlog, the tail's too, not at each look of a hand-over that waits.
                if parts > 1 {
                    let (seqs, seconds) = (held - first, started.elapsed().as_secs_f64());
                    let ms = |of: fn(&ShipTimes) -> Duration| {
                        times.iter().map(of).sum::<Duration>().as_secs_f64() * 1e3
                    };
                    // Summed over the parts, in milliseconds: where the appends spent them.
                    tracing::info!(
                        shard = identity.shard_id,
                        move_id,
                        tail = through.is_some(),
                        parts,
                        seqs,
                        bytes = shipped,
                        seconds,
                        asked_ms = asked.as_secs_f64() * 1e3,
                        decode_ms = decoded.as_secs_f64() * 1e3,
                        checks_ms = ms(|t| t.checks),
                        queued_ms = ms(|t| t.queued),
                        write_ms = ms(|t| t.write),
                        sync_ms = ms(|t| t.sync),
                        room_ms = ms(|t| t.room),
                        ops_ms = ms(|t| t.ops),
                        pk_ms = ms(|t| t.pk),
                        commit_ms = ms(|t| t.commit),
                        waited_ms = waited.as_secs_f64() * 1e3,
                        "a Move's destination caught up on its source's log"
                    );
                }
                return Ok(held);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Counts a part `behind` the source's end for each of `behind`: whether each ends the
    /// catch-up, and whether the part after it goes paced.
    fn parts(closing: &mut Closing, behind: &[u64]) -> Vec<(bool, bool)> {
        (behind.iter())
            .map(|&b| (closing.part(b), closing.paced))
            .collect()
    }

    #[test]
    fn a_paced_catch_up_stays_paced_while_each_part_gains_and_once_outrun_goes_on_as_an_unpaced_one(
    ) {
        // Each part closer: paced until within a part of the source's end.
        let mut closing = Closing::new(true);
        let ended = parts(&mut closing, &[90, 60, 30, 0]);
        assert_eq!(
            ended,
            [(false, true), (false, true), (false, true), (true, true)]
        );
        // A paced part no closer: the source's writes outrun the pace. The rest goes unpaced,
        // and ends as a catch-up unpaced from that part would: within a part of the end, ...
        let (mut outrun, mut unpaced) = (Closing::new(true), Closing::new(false));
        assert_eq!(
            parts(&mut outrun, &[90, 95]),
            [(false, true), (false, false)]
        );
        parts(&mut unpaced, &[95]);
        assert_eq!(outrun, unpaced);
        let tail = [97, 96, 80, 85, 40, 0];
        let ended = parts(&mut outrun, &tail);
        assert_eq!(ended, parts(&mut unpaced, &tail));
        assert_eq!(ended.last(), Some(&(true, false)));
        // ... or once GAINLESS_PARTS parts in a row bring it no closer: counted from the part
        // that left it unpaced, so the pace never hands over a Move further behind.
        let mut outrun = Closing::new(true);
        parts(&mut outrun, &[90, 95]);
        let behind: Vec<u64> = (1..=u64::from(GAINLESS_PARTS)).map(|i| 95 + i).collect();
        let ended = parts(&mut outrun, &behind);
        let last = ended.len() - 1;
        assert!(
            ended[..last].iter().all(|e| *e == (false, false)),
            "{ended:?}"
        );
        assert_eq!(ended[last], (true, false));
        // Unpaced, it never turns paced.
        let mut unpaced = Closing::new(false);
        assert!(parts(&mut unpaced, &[90, 60, 95, 30]).iter().all(|e| !e.1));
    }
}
