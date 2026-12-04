//! A Move's catch-up (clustering design section 8, step 3). Once the Catalog records the copy
//! and the destination's Replica is open, the source ships its Canonical log from where the copy
//! ends, and the destination appends the frames as they are, at the Seqs they carry (CL10). The
//! destination asks for the log past the Seq its Replica holds ([`ShardRequest::ShipLog`]), a
//! part at a time, each asked while the one before is appended, and names the Seq it holds
//! durably: the source moves the Move's retention pin to follow it (CL9), so compaction waits
//! only for what is not shipped yet. The source takes the Shard's writes throughout. The
//! hand-over (`hand_over.rs`) starts once the destination holds the log to within a part of the
//! source's end, or once [`GAINLESS_PARTS`] parts in a row leave it no closer to that end than it
//! came, as when the source is written faster than the destination appends; then it ships the
//! tail the source committed before its fence, which ends.
//!
//! [`ShardRequest::ShipLog`]: crate::shard_service::ShardRequest::ShipLog
use super::route::locate;
use super::{ApiError, Coordinator};
use crate::catalog::MoveStep;
use crate::file_copy::{self, CALL_WAIT};
use crate::shard_service::ShardClient;
use std::time::Instant;
use thoth_engine::log::ShardIdentity;
use thoth_format::LogRecord;

/// The bytes of Puts past which the source ships no more Batches in a part of its log: a file
/// copy's chunk. Small in tests, so that a destination behind by more than a few writes catches
/// up in several parts.
const PART_BYTES: u64 = if cfg!(test) {
    4 << 10
} else {
    file_copy::CHUNK_BYTES as u64
};

/// The parts of the log in a row, each leaving the destination no closer to the source's end
/// than it came, after which it hands over though more than a part behind: the source's writes
/// outrun its appends, and only the fence stops them.
const GAINLESS_PARTS: u32 = 8;

/// The frames one after the other in `bytes`.
fn records(mut bytes: &[u8]) -> Result<Vec<LogRecord>, String> {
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
    /// about a part's bytes, and its committed Seq before it read them. The destination holds the
    /// log through `held` durably, so the Move's pin follows it there first, never past
    /// `from - 1`. Refused naming this Node's Catalog version unless it lists the Move from here
    /// at its catch-up, so a source an abort made the Primary Replica again ships nothing more.
    /// Blocking.
    ///
    /// [`ShardRequest::ShipLog`]: crate::shard_service::ShardRequest::ShipLog
    pub(super) fn ship_log(
        &self,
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
        let holder = m.ok_or_else(misrouted)?.holder();
        let host = self.service.shard(identity)?;
        let failed =
            |e: String| ApiError::Internal(format!("shipping the log for Move {move_id}: {e}"));
        let held = held.min(from.saturating_sub(1));
        let followed = host.shard.follow_retention_pin(&holder, held);
        if followed.map_err(|e| failed(e.to_string()))?.is_some() {
            let cut = self.fs.crash_point("move.pin_followed");
            cut.map_err(|e| failed(e.to_string()))?;
        }
        let end = host.shard.committed_seq();
        let shipped = host.shard.ship_log(from, PART_BYTES);
        let mut out = Vec::new();
        for r in shipped.map_err(|e| failed(e.to_string()))? {
            r.encode(&mut out).map_err(|e| failed(e.to_string()))?;
        }
        Ok((out, end))
    }

    /// The destination's side of Move `move_id`'s catch-up of Shard `identity`: appends the log
    /// of the source `client` reaches past the Seq the Replica here holds, part after part, each
    /// asked while the one before is appended, until that Replica holds it through `through`;
    /// or, with none, through the source's end when it last answered, or as close to it as
    /// [`GAINLESS_PARTS`] parts in a row bring it; then the Seq it holds. Raises the Move's
    /// progress at each part appended. The Replica is held only while a part is appended, never
    /// across a call to the source alone: a reconcile removing it here would wait on it.
    pub(super) fn catch_up(
        &self,
        rt: &tokio::runtime::Runtime,
        client: &ShardClient,
        identity: ShardIdentity,
        move_id: u64,
        through: Option<u64>,
    ) -> Result<u64, String> {
        let replica = || self.service.shard(identity).map_err(|e| e.to_string());
        let mut held = replica()?.shard.committed_seq();
        if through.is_some_and(|t| held >= t) {
            return Ok(held);
        }
        // The part from Seq `from`, the Replica here holding the log through `held` durably.
        let ask = |from: u64, held: u64| async move {
            let asked = client.ship_log(identity, move_id, (from, held));
            let asked = tokio::time::timeout(CALL_WAIT, asked).await;
            let asked = asked.map_err(|_| format!("no part of the log within {CALL_WAIT:?}"))?;
            let (bytes, end) = asked.map_err(|e| format!("the source's log: {e}"))?;
            Ok::<_, String>((records(&bytes)?, end, bytes.len()))
        };
        let mut part = rt.block_on(ask(held + 1, held));
        let (mut closest, mut gainless) = (u64::MAX, 0);
        let (started, first, mut parts, mut shipped) = (Instant::now(), held, 0, 0);
        loop {
            if self.stopping().is_some() {
                return Err("the Node stops".into());
            }
            let (records, end, bytes) = part?;
            let Some(last) = records.last().map(|r| r.seq) else {
                return match through {
                    Some(t) => Err(format!("the source's log ends at Seq {held}, before {t}")),
                    None => Ok(held),
                };
            };
            let ends = match through {
                Some(t) => last >= t,
                None => {
                    let behind = end.saturating_sub(last);
                    (closest, gainless) = match behind < closest {
                        true => (behind, 0),
                        false => (closest, gainless + 1),
                    };
                    behind == 0 || gainless == GAINLESS_PARTS
                }
            };
            let shard = replica()?;
            // Let go once appended, though the next part may still be on its way.
            let append = async move {
                let appended = shard.shard.append_shipped(records).await;
                appended.map_err(|e| format!("appending the source's log: {e}"))
            };
            let appended;
            (appended, part) = match ends {
                true => (rt.block_on(append), Ok((Vec::new(), end, 0))),
                false => rt.block_on(async { tokio::join!(append, ask(last + 1, held)) }),
            };
            held = appended?;
            self.progressed(move_id);
            self.appended(move_id);
            (parts, shipped) = (parts + 1, shipped + bytes);
            if ends {
                // Once per backlog, not at each look of a hand-over that waits.
                if through.is_none() && parts > 1 {
                    let (seqs, seconds) = (held - first, started.elapsed().as_secs_f64());
                    tracing::info!(
                        shard = identity.shard_id,
                        move_id,
                        parts,
                        seqs,
                        bytes = shipped,
                        seconds,
                        "a Move's destination caught up on its source's log"
                    );
                }
                return Ok(held);
            }
        }
    }
}
