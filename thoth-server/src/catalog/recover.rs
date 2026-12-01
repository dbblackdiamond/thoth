//! The recovery call (clustering design section 13): when voters are lost for good and the ones
//! left are no majority, one surviving Node is made the only voter of the cluster, holding the
//! Catalog it holds. The lost Nodes leave the membership; every other Node stays as a non-voter,
//! follows it and drops a change it lacks; the Leader then seats voters as usual.
//!
//! Openraft has no call that changes a membership without a Leader, so the recovery writes the
//! state of a Leader of one under a new term ([`raft::recovery`]): its snapshot is the Catalog
//! this Node holds, its whole log applied, with the membership changed, at a term and a log index
//! above any the cluster used: those of its `k`th recovery start at `k << 40`
//! (`raft::RECOVERY_SHIFT`). So:
//!
//! - The Node elects itself at its restart: it is the only voter of the membership it holds.
//! - Every other Node follows it by openraft's own rules: its vote is the higher, so they take
//!   it as their Leader, and its snapshot is above every log id they hold, committed or not, in
//!   term and in index, so they install it in place of theirs.
//! - A Node refuses whatever is sent under an earlier recovery's term, or carries a log of an
//!   earlier recovery than its term's (`raft::of_this_recovery`), so a lost voter that returns,
//!   alone or with others it could elect a Leader with, never draws a Node that holds the
//!   recovered Catalog back to the Catalog of before.
//!
//! Its writes, with the group stopped, and what a cut at each leaves ([`raft::write_recovery`]):
//! the vote first, then the snapshot. A cut before the vote is durable changes nothing. One
//! before the snapshot is durable leaves the Node as it was under a vote of the next recovery: it
//! refuses the Nodes of before, has no Leader still, and the call made again recovers it, one
//! recovery further. Once the snapshot is durable the Node starts recovered, and openraft purges
//! its log, all of it below the snapshot's index.
use super::*;
use crate::raft::NodeId;
use openraft::async_runtime::WatchReceiver;
use std::time::Duration;

/// How long the call listens for a Leader before it takes the cluster to have none. A Leader
/// sends to every Node several times a second.
const LEADER_WAIT: Duration = Duration::from_secs(1);

/// What a recovery makes, or would.
#[derive(Debug, Clone)]
pub struct Recovery {
    /// The Catalog version this Node holds: its own, with every change its log holds applied.
    pub held: u64,
    /// The Catalog the recovery makes: this Node the only voter, the lost Nodes gone.
    pub catalog: Arc<Catalog>,
    /// Whether it is made, rather than only reported.
    pub made: bool,
}

fn refused(why: impl Display) -> CatalogError {
    CatalogError::RecoveryRefused(why.to_string())
}

impl CatalogStore {
    /// Makes this Node the only voter of its cluster, with the Catalog it holds; the Nodes of
    /// `lost` leave it, and every other Node follows this one as a non-voter. Unless `confirm`,
    /// changes nothing and reports what it would make. Refused, with nothing changed, while
    /// this Node leads or hears from a Leader, while a join is under way, when a Node of `lost`
    /// is this one or not in its Catalog, and when the voters left without `lost` could elect a
    /// Leader. Returns once this Node leads. Blocking.
    pub fn make_only_voter(
        &self,
        lost: &BTreeSet<Uuid>,
        confirm: bool,
    ) -> Result<Recovery, CatalogError> {
        let (fs, dir, id) = (&*self.local.fs, &self.local.dir, self.local.id.as_u128());
        if fs.list(dir)?.iter().any(|n| n == join::JOIN) {
            return Err(refused(
                "a join is under way: it finishes at the next call or start",
            ));
        }
        let raft = self.raft();
        self.local.block_on(no_leader(&raft))?;
        let lost: BTreeSet<NodeId> = lost.iter().map(Uuid::as_u128).collect();
        let (report, _) = recovery(fs, dir, id, &lost)?;
        if !confirm {
            return Ok(report);
        }
        // Stopped, so what is read is what is replaced.
        self.local.block_on(raft.shutdown()).map_err(raft_error)?;
        let (report, recovered) = match recovery(fs, dir, id, &lost) {
            Ok(made) => made,
            Err(e) => {
                *lock(&self.group) = self.local.start()?;
                return Err(e);
            }
        };
        raft::write_recovery(fs, dir, &recovered)?;
        *lock(&self.group) = self.local.start()?;
        let raft = self.raft();
        let leads = |m: &openraft::RaftMetrics<raft::Types>| m.current_leader == Some(m.id);
        let wait = raft.wait(Some(WAIT));
        let led = self
            .local
            .block_on(wait.metrics(leads, "the recovered Node leads"));
        led.map_err(raft_error)?;
        tracing::warn!(
            node = %self.local.id,
            held = report.held,
            lost = ?lost.iter().map(|n| Uuid::from_u128(*n)).collect::<Vec<_>>(),
            "the Node is the cluster's only voter: a change the lost Nodes held and it lacked is gone"
        );
        Ok(Recovery {
            made: true,
            ..report
        })
    }
}

/// Refused while `raft` leads, or hears from a Leader within [`LEADER_WAIT`].
async fn no_leader(raft: &Raft) -> Result<(), CatalogError> {
    let m = raft.metrics().borrow_watched().clone();
    if m.current_leader == Some(m.id) {
        return Err(refused("this Node is the Leader"));
    }
    let before = m.last_leader_contact;
    let heard = move |m: &openraft::RaftMetrics<raft::Types>| {
        let contact = m.last_leader_contact;
        m.current_leader == Some(m.id) || (contact.is_some() && contact != before)
    };
    let wait = raft.wait(Some(LEADER_WAIT));
    match wait.metrics(heard, "a Leader").await {
        Ok(_) => Err(refused(
            "this Node hears from a Leader: the cluster needs no recovery",
        )),
        Err(_) => Ok(()),
    }
}

/// What a recovery of the data directory `dir` of Node `id` makes, the Nodes `lost` leaving, and
/// the state it writes; refused as [`CatalogStore::make_only_voter`] says.
fn recovery(
    fs: &dyn Fs,
    dir: &Path,
    id: NodeId,
    lost: &BTreeSet<NodeId>,
) -> Result<(Recovery, Applied), CatalogError> {
    let (held, term) = raft::held(fs, dir)?;
    let membership = held.membership.membership();
    if membership.get_node(&id).is_none() {
        return Err(refused("this Node is not a member of a cluster"));
    }
    if let Some(n) = (lost.iter()).find(|n| **n == id || membership.get_node(n).is_none()) {
        let n = Uuid::from_u128(*n);
        return Err(refused(format!(
            "{n} is this Node, or no Node of its Catalog"
        )));
    }
    // A Leader needs a majority of every config of a joint membership.
    let configs = membership.get_joint_config();
    if configs
        .iter()
        .all(|c| 2 * c.difference(lost).count() > c.len())
    {
        return Err(refused(
            "the voters left without the lost Nodes are a majority, and can elect a Leader",
        ));
    }
    let recovered = raft::recovery(&held, term, id, lost);
    let report = Recovery {
        held: held.catalog.version,
        catalog: Arc::clone(&recovered.catalog),
        made: false,
    };
    Ok((report, recovered))
}
