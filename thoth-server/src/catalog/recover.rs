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
//! A recovery is an election that needs every Node not named lost (INVARIANTS RG2), so that no
//! second one is made beside it: each such Node promises it, holding a durable vote for this
//! Node at its term (`raft::promise`), and refuses while it leads, hears from a Leader, is the
//! only voter of its Catalog (a recovery it made), has its group stopped (a recovery it makes),
//! or holds a vote at that term or later for another Node. A Node named lost is taken as lost
//! only when no connection to its cluster address can be made, over a new one, so that a
//! connection made before its host stopped is not taken for it running: one reached runs, and
//! refuses the call, whether it answers, answers a status, or does not answer within the wait.
//! Two calls at once each stop their group before they ask, so each refuses the other.
//!
//! A recovery never draws a Node back to an older Catalog (INVARIANTS RG1): each answer reports
//! the last entry the Node holds, and the call is refused when one is after this Node's
//! (`raft::order`), as from a Node that follows a recovery made since that this survivor has not
//! caught up with, the Node that made it named lost; or from one that holds changes a majority
//! took while this survivor, cut off, led and counted up versions of its own. A Node of a release
//! before 0.0.4 reports its recovery count and its Catalog version alone (`raft::lineage`), and
//! those are compared.
//!
//! Its steps, and what a cut at each leaves ([`CatalogStore::make_only_voter`]):
//!
//! 1. Ask every other Node of the Catalog whether it would promise, writing nothing: the
//!    recovery's term is above every vote they report, and no Node holds a later Catalog. The
//!    dry run ends here.
//! 2. Stop the group: from here on this Node promises no other recovery.
//! 3. Write its own vote at the recovery's term. A cut before it is durable changes nothing; one
//!    after leaves the Node as it was under a vote of the next recovery: it refuses the Nodes of
//!    before, has no Leader still, and the call made again recovers it, one recovery further.
//! 4. Ask every Node not named lost for its promise. A refusal, or a cut, leaves the Nodes that
//!    promised under that vote too, refusing the Nodes of before as this one does; the call made
//!    again, here or on another survivor, goes past it.
//! 5. Write the snapshot, once every promise is durable. Once it is, the Node starts recovered,
//!    and openraft purges its log, all of it below the snapshot's index.
use super::*;
use crate::raft::NodeId;
use crate::transport::CallError;
use std::collections::BTreeMap;

/// What a recovery makes, or would.
#[derive(Debug, Clone)]
pub struct Recovery {
    /// The Catalog version this Node holds: its own, with every change its log holds applied.
    pub held: u64,
    /// The count of the cluster's recoveries that Catalog follows: 0 before the first.
    pub held_recovery: u64,
    /// The last entry this Node holds. Of two survivors, the one whose own is after the other's
    /// holds the later Catalog ([`raft::order`]).
    pub last_entry: raft::LogId,
    /// The Catalog the recovery makes: this Node the only voter, the lost Nodes gone.
    pub catalog: Arc<Catalog>,
    /// Whether it is made, rather than only reported.
    pub made: bool,
    /// The Shards it leaves unavailable, placed on lost Nodes only.
    pub unavailable: Vec<Unavailable>,
}

/// A Shard of an active Collection placed on no Node of the cluster: it went with the Nodes a
/// recovery named lost, and no Node serves it, its calls answering 503 `shard_unavailable`,
/// until it is reset onto a Node of the cluster or its Collection is dropped (clustering design
/// section 13.4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Unavailable {
    pub collection_id: Uuid,
    pub collection: String,
    pub shard_id: u32,
    /// The Nodes it is placed on, all lost.
    pub placement: BTreeSet<Uuid>,
}

/// The Shards of `catalog`'s active Collections whose Placement, a Move's destination included,
/// names no Node of its cluster, as the reset call takes a Node out of the cluster to be lost
/// (`coordinator/reset.rs`): after a recovery, those placed only on Nodes it named lost, or one
/// before it did, not reset since.
fn unavailable(catalog: &Catalog) -> Vec<Unavailable> {
    let mut unavailable = Vec::new();
    for c in (catalog.collections.iter()).filter(|c| c.state == CollectionState::Active) {
        for s in &c.shards {
            if !s.placement.iter().any(|n| catalog.nodes.contains_key(n)) {
                unavailable.push(Unavailable {
                    collection_id: c.id,
                    collection: c.name.clone(),
                    shard_id: s.shard_id,
                    placement: s.placement.clone(),
                });
            }
        }
    }
    unavailable
}

fn refused(why: impl Display) -> CatalogError {
    CatalogError::RecoveryRefused(why.to_string())
}

impl CatalogStore {
    /// Makes this Node the only voter of its cluster, with the Catalog it holds; the Nodes of
    /// `lost` leave it, and every other Node follows this one as a non-voter. Unless `confirm`,
    /// changes nothing and reports what it would make. Refused, with nothing changed, while
    /// this Node leads or hears from a Leader, while a join is under way, when a Node of `lost`
    /// is this one or not in its Catalog, when the voters left without `lost` could elect a
    /// Leader, when a Node not named lost does not promise it, or would not, when a Node that
    /// answers holds a later Catalog than this one, and when a Node named lost runs. Returns
    /// once this Node leads. Blocking.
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
        self.local
            .block_on(raft::no_leader(&raft))
            .map_err(refused)?;
        let lost: BTreeSet<NodeId> = lost.iter().map(Uuid::as_u128).collect();
        let (report, recovered, nodes) = recovery(fs, dir, id, &lost, 0)?;
        let seen = self.promises(&nodes, &lost, &recovered, &report, false)?;
        if !confirm {
            return Ok(report);
        }
        // Stopped, so what is read is what is replaced, and this Node promises nothing else.
        self.local.block_on(raft.shutdown()).map_err(raft_error)?;
        let (report, recovered, nodes) = match recovery(fs, dir, id, &lost, seen) {
            Ok(made) => made,
            Err(e) => {
                *lock(&self.group) = self.local.start()?;
                return Err(e);
            }
        };
        raft::write_recovery_vote(fs, dir, &recovered)?;
        if let Err(e) = self.promises(&nodes, &lost, &recovered, &report, true) {
            *lock(&self.group) = self.local.start()?;
            return Err(e);
        }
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
            held_recovery = report.held_recovery,
            lost = ?lost.iter().map(|n| Uuid::from_u128(*n)).collect::<Vec<_>>(),
            "the Node is the cluster's only voter: a change the lost Nodes held and it lacked is gone"
        );
        Ok(Recovery {
            made: true,
            ..report
        })
    }

    /// Asks every Node of `nodes` but this one, all at once, to promise the recovery `recovered`
    /// ([`raft::ask_promise`]), or with `keep` false whether it would; returns the highest term
    /// their votes hold. Refused, naming each, unless every Node not in `lost` promises, and no
    /// Node of `lost` runs: a connection made to its address, whatever comes of it but another
    /// Node answering there, is that Node running. Refused too, naming each, when a Node that
    /// answers holds a later Catalog than this Node's, `report`'s ([`raft::order`]): it would be
    /// drawn back, as one that follows a recovery this Node has not caught up with.
    fn promises(
        &self,
        nodes: &BTreeMap<NodeId, NodeAddr>,
        lost: &BTreeSet<NodeId>,
        recovered: &Applied,
        report: &Recovery,
        keep: bool,
    ) -> Result<u64, CatalogError> {
        let (id, transport) = (self.local.id.as_u128(), self.transport());
        let asks = (nodes.iter().filter(|(n, _)| **n != id)).map(|(n, addr)| {
            let transport = &*transport;
            async move {
                let answer = match &addr.cluster {
                    Some(to) => raft::ask_promise(transport, to, *n, recovered, keep).await,
                    None => Err(CallError::Unreachable(format!(
                        "{} (it has no cluster address)",
                        Uuid::from_u128(*n)
                    ))),
                };
                (*n, answer)
            }
        });
        let answers = self.local.block_on(futures_util::future::join_all(asks));
        let (mut seen, mut why) = (0, Vec::new());
        let held = (report.held_recovery, report.held);
        for (n, answer) in answers {
            let (named, lost) = (Uuid::from_u128(n), lost.contains(&n));
            match answer {
                Ok(Ok(p)) if p.node != n => {
                    if !lost {
                        let at = Uuid::from_u128(p.node);
                        why.push(format!(
                            "Node {named} does not answer: Node {at} answers at its address"
                        ));
                    }
                }
                // No connection to its address: lost, as the operator says.
                Err(CallError::Unreachable(_)) if lost => {}
                _ if lost => {
                    let sign = answer.err().map_or("it answers".into(), |e| e.to_string());
                    why.push(format!(
                        "Node {named} is named lost and runs ({sign}): stop it, or cut it off \
                         for good, and call again"
                    ))
                }
                Err(e) => why.push(format!("Node {named} does not answer: {e}")),
                Ok(Err(e)) => why.push(format!("Node {named} refuses: {e}")),
                Ok(Ok(p)) => {
                    seen = seen.max(p.vote.leader_id.term);
                    if let Some(r) = p.refused {
                        why.push(format!("Node {named} refuses: {r}"));
                    }
                    // By versions alone with a Node of a release before 0.0.4.
                    let later = match p.last {
                        Some(theirs) => raft::order(theirs) > raft::order(report.last_entry),
                        None => p.held > held,
                    };
                    if later {
                        let ((r, v), (mine, at)) = (p.held, held);
                        let entry = |l: raft::LogId| {
                            let (term, leader) = (l.leader_id.term, l.leader_id.node_id);
                            let (leader, index) = (Uuid::from_u128(leader), l.index());
                            format!(
                                ", its last entry of term {term}, Leader {leader}, index {index}"
                            )
                        };
                        let theirs = p.last.map(entry).unwrap_or_default();
                        let ours = entry(report.last_entry);
                        why.push(format!(
                            "Node {named} holds a later Catalog, of recovery {r} at version \
                             {v}{theirs}, than this Node's, of recovery {mine} at version \
                             {at}{ours}: recover on the survivor that holds the latest"
                        ));
                    }
                }
            }
        }
        match why.is_empty() {
            true => Ok(seen),
            false => Err(refused(format!(
                "every Node not named lost must promise the recovery, and no Node named lost \
                 run: {}",
                why.join("; ")
            ))),
        }
    }
}

/// What a recovery of the data directory `dir` of Node `id` makes, the Nodes `lost` leaving, at
/// a term above `seen` and every term the Node used: its report, the state it writes, and the
/// Nodes of the Catalog it holds, which it asks; refused as [`CatalogStore::make_only_voter`]
/// says.
fn recovery(
    fs: &dyn Fs,
    dir: &Path,
    id: NodeId,
    lost: &BTreeSet<NodeId>,
    seen: u64,
) -> Result<(Recovery, Applied, BTreeMap<NodeId, NodeAddr>), CatalogError> {
    let (held, term) = raft::held(fs, dir)?;
    let membership = held.membership.membership();
    // A member holds its membership's entry at least.
    let last = held.last.filter(|_| membership.get_node(&id).is_some());
    let last_entry = last.ok_or_else(|| refused("this Node is not a member of a cluster"))?;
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
    let nodes = (membership.nodes()).map(|(n, a)| (*n, a.clone())).collect();
    let recovered = raft::recovery(&held, term.max(seen), id, lost);
    let (held_recovery, held) = raft::lineage(&held);
    let report = Recovery {
        held,
        held_recovery,
        last_entry,
        catalog: Arc::clone(&recovered.catalog),
        made: false,
        unavailable: unavailable(&recovered.catalog),
    };
    Ok((report, recovered, nodes))
}
