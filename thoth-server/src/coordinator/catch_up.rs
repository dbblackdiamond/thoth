//! A Move's catch-up (clustering design section 8, step 3). Once the Catalog records the copy
//! and the destination's Replica is open, the source ships its Canonical log from where the copy
//! ends, and the destination appends the frames as they are, at the Seqs they carry (CL10). The
//! destination asks for the log past the Seq its Replica holds ([`ShardRequest::ShipLog`]), a
//! part at a time, which tells the source how far it holds the log durably: the source moves the
//! Move's retention pin to follow it (CL9), so compaction waits only for what is not shipped
//! yet. The source takes the Shard's writes throughout. The hand-over (`hand_over.rs`) starts
//! once the destination holds the log to within a part of the source's end, and ships the tail
//! the source committed before its fence.
//!
//! [`ShardRequest::ShipLog`]: crate::shard_service::ShardRequest::ShipLog
use super::route::locate;
use super::{ApiError, Coordinator};
use crate::catalog::MoveStep;
use crate::file_copy::{self, CALL_WAIT};
use crate::shard_service::ShardClient;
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
    /// log through `from - 1` durably, so the Move's pin follows it there first. Refused naming
    /// this Node's Catalog version unless it lists the Move from here at its catch-up, so a
    /// source an abort made the Primary Replica again ships nothing more. Blocking.
    ///
    /// [`ShardRequest::ShipLog`]: crate::shard_service::ShardRequest::ShipLog
    pub(super) fn ship_log(
        &self,
        identity: ShardIdentity,
        move_id: u64,
        from: u64,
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
        let followed = host
            .shard
            .follow_retention_pin(&holder, from.saturating_sub(1));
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
    /// of the source `client` reaches past the Seq the Replica here holds, part after part, until
    /// that Replica holds it through `through`, or, with none, through the source's end when it
    /// last answered; then the Seq it holds. Raises the Move's progress at each part appended.
    /// The Replica is not held across a call to the source: a reconcile removing it here would
    /// wait on it.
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
        loop {
            if through.is_some_and(|t| held >= t) {
                return Ok(held);
            }
            if self.stopping().is_some() {
                return Err("the Node stops".into());
            }
            let asked = client.ship_log(identity, move_id, held + 1);
            let asked = rt.block_on(async { tokio::time::timeout(CALL_WAIT, asked).await });
            let asked = asked.map_err(|_| format!("no part of the log within {CALL_WAIT:?}"))?;
            let (bytes, end) = asked.map_err(|e| format!("the source's log: {e}"))?;
            let records = records(&bytes)?;
            if records.is_empty() {
                return match through {
                    Some(t) => Err(format!("the source's log ends at Seq {held}, before {t}")),
                    None => Ok(held),
                };
            }
            let appended = rt.block_on(replica()?.shard.append_shipped(records));
            held = appended.map_err(|e| format!("appending the source's log: {e}"))?;
            self.progressed(move_id);
            if through.is_none() && held >= end {
                return Ok(held);
            }
        }
    }
}
