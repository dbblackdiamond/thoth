//! Recovering a replicated Shard whose Replication group lost a majority of its Data Replicas for
//! good, so neither commits nor changes its Membership (replication design section 9, "Lossy
//! recovery under a new Shard incarnation"; INVARIANTS.md RS12). An operator names the Nodes lost
//! and accepts the loss: of the Replicas left, Data Replica or Search-only Replica, placed or only
//! kept by its Node, the one that holds the most starts the group anew under the next Shard
//! incarnation ([`Change::GroupStartedAnew`], [`StartedFrom::Survivor`]), and its group is then given
//! its other Replicas. What only the lost ones held is gone.
//!
//! It never opens a Shard empty: with no Replica left it is refused and names the reset
//! (`reset.rs`), which always does, so one lost between the call's dry run and its confirmation
//! cannot empty the Shard. And it is refused where it may drop what another Replica holds: while a
//! Node named lost is reached, by the reset's check ([`Coordinator::runs`]); while a Node the Shard
//! names neither says what it holds nor is named lost; or while a Replica that may hold it is not
//! open ([`kept`]). Each such refusal names the Node, and goes once that Node is stopped and named
//! lost.
//!
//! shortcut: the lost Nodes returning together may acknowledge writes that then go, as after a
//! reset; the operator empties their data directories first (thoth-ng-5eyq.26.25)
use super::reset::{named, next_incarnation, shard_at};
use super::{ApiError, Coordinator};
use crate::catalog::{Level, ShardRange, StartedFrom, REPLICATED};
use crate::shard_service::Holding;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use uuid::Uuid;

/// What the recovery of a Shard makes ([`Coordinator::recover_shard`]).
#[derive(Debug, Clone, PartialEq)]
pub struct ShardRecovery {
    /// The Node whose Replica is kept, the one the group starts anew from.
    pub from: Uuid,
    /// The Shard incarnation the group starts under.
    pub shard_incarnation: u64,
    /// What each Node not named lost said it holds, or why it did not.
    pub held: BTreeMap<Uuid, Result<Holding, String>>,
    pub lost: BTreeSet<Uuid>,
    /// Whether the Shard is recovered, rather than the recovery only reported.
    pub made: bool,
}

impl Coordinator {
    /// Recovers replicated Shard `shard` of the active Collection `collection`, the Nodes `lost`
    /// lost for good (`POST /cluster/collections/{id}/shards/{shard_id}/recover`): its group starts
    /// anew from the Replica that holds the most of those left ([`kept`]), and returns once that
    /// Replica runs under the new Shard incarnation. Unless `confirm`, it makes every check below,
    /// then stops before the change: the same refusal, or what it would keep, nothing changed. A
    /// confirmed call asks every Node again, so it may keep another Replica than its dry run told.
    /// 404 for a Collection or a Shard this Node's Catalog does not list;
    /// [`ApiError::RecoveryRefused`], nothing changed, for a Shard of one copy, for a Node of
    /// `lost` that is up or reached, and where [`kept`] says why. 503, nothing changed, when no
    /// Leader answers or commits the change; and as [`Self::start_group_anew`] says, the group
    /// started anew all the same.
    pub async fn recover_shard(
        self: &Arc<Self>,
        collection: Uuid,
        shard: u32,
        lost: BTreeSet<Uuid>,
        confirm: bool,
    ) -> Result<ShardRecovery, ApiError> {
        let catalog = self.catalog.snapshot();
        let (c, at) = shard_at(&catalog, collection, shard)?;
        let (s, identity) = (&c.shards[at], c.identity(at));
        let refused = |why| {
            ApiError::RecoveryRefused(format!(
                "Shard {shard} of Collection {collection} is not recovered: {why}"
            ))
        };
        if !s.replicated() {
            let why = "it has one copy, and no other to recover it from: reset it";
            return Err(refused(why.into()));
        }
        if let Some(why) = catalog.refuses_below_level(Level::REPLICATION, REPLICATED) {
            return Err(ApiError::LevelRefused(why));
        }
        let down = self.down().await;
        let down = down.ok_or_else(|| ApiError::ClusterUnavailable("no Leader answers".into()))?;
        let asked = catalog.nodes.keys().filter(|n| !lost.contains(n));
        let held = self.survey(&catalog, asked, identity, c.version).await;
        let from = kept(s, &held).map_err(refused)?;
        // Last, as for a reset: the later the look, the less time one has to return.
        if let Some((n, why)) = self.one_runs(&catalog, &down, &lost, identity).await {
            return Err(refused(format!("Node {n}, named lost, {why}")));
        }
        let recovery = ShardRecovery {
            from,
            shard_incarnation: next_incarnation(s, &held),
            held,
            lost,
            made: confirm,
        };
        if !confirm {
            return Ok(recovery);
        }
        let (next, started_from) = (
            recovery.shard_incarnation,
            StartedFrom::Survivor { node: from },
        );
        let started = self.start_group_anew((collection, shard), c.version, next, started_from);
        started.await.map_err(|e| match e {
            ApiError::ResetRefused(why) => refused(why),
            e => e,
        })?;
        tracing::warn!(collection_id = %collection, shard, lost = ?recovery.lost, %from, kept = ?recovery.held.get(&from), shard_incarnation = next, "a replicated Shard that lost a majority of its Data Replicas is recovered: its Replication group starts anew from one Replica, and what only the lost ones held is gone");
        Ok(recovery)
    }
}

/// What a recovery reads of a Replica's state ([`Holding::State`]).
struct Left<'a> {
    node: Uuid,
    shard_incarnation: u64,
    last: (u64, u64),
    data_replicas: &'a [BTreeSet<Uuid>],
    leads: Option<bool>,
}

/// The Node whose Replica the recovery of Shard `s` keeps, as the Nodes not named lost said what
/// they hold of it (`held`); or why it is refused.
///
/// That of the highest Shard incarnation held, and of it the one whose last entry is the highest:
/// it holds every committed entry any of them holds, as a Primary Replica elected later held those
/// of before, and two logs that end in one Primary term are the start of one another. Between
/// equals a Data Replica, then the lowest Node id. A group its Primary Replica still leads is
/// recovered only where the Catalog does not know it, a recovery of the Catalog having rolled back
/// past its start, and from that Primary Replica, as it still commits.
///
/// Refused, and the call made again once done:
///
/// - The group the Catalog names goes on by itself: a majority of its Data Replicas confirms its
///   Primary Replica, or runs and may elect one, of each half of the last Membership the Replica
///   kept holds. With a majority of one half only it does neither, and is to recover.
/// - A Node the Shard names, or that Membership does, does not say what it holds, and is not named
///   lost.
/// - A Replica is not open, which may hold more than those that are.
/// - No Node holds a state of it.
fn kept(s: &ShardRange, held: &BTreeMap<Uuid, Result<Holding, String>>) -> Result<Uuid, String> {
    let left = |(node, held): (&Uuid, _)| match held {
        &Ok(Holding::State {
            shard_incarnation,
            last,
            ref data_replicas,
            leads,
            ..
        }) => Some(Left {
            node: *node,
            shard_incarnation,
            last,
            data_replicas,
            leads,
        }),
        _ => None,
    };
    let left: Vec<Left> = held.iter().filter_map(left).collect();
    let most = left.iter().max_by_key(|l| {
        let data = s.data_replicas.contains(&l.node);
        let (leads, first) = (l.leads == Some(true), Reverse(l.node));
        (l.shard_incarnation, leads, l.last, data, first)
    });
    let known = most.filter(|most| most.shard_incarnation == s.shard_incarnation);
    if let Some(most) = known {
        let runs = |l: &&Left| l.shard_incarnation == most.shard_incarnation && l.leads.is_some();
        let runs: BTreeSet<Uuid> = left.iter().filter(runs).map(|l| l.node).collect();
        if most.leads == Some(true) {
            return Err(format!("Node {} holds its Primary Replica, as a majority of its Data Replicas confirms: its group serves, and has nothing to recover", most.node));
        }
        let majority = |half: &BTreeSet<Uuid>| half.intersection(&runs).count() * 2 > half.len();
        if !most.data_replicas.is_empty() && most.data_replicas.iter().all(majority) {
            return Err(format!("its Replicas that run, on Nodes {}, are a majority of its Data Replicas, and elect a Primary Replica by themselves: wait for it, or restart these Nodes; to start from one of them all the same, stop the others, name them in `lost`, and call again", listed(&runs)));
        }
    }
    let mut holders = named(s);
    holders.extend(most.iter().flat_map(|m| m.data_replicas).flatten());
    let silent: BTreeSet<Uuid> = (held.iter().filter(|(_, h)| h.is_err()))
        .map(|(n, _)| *n)
        .collect();
    for (n, held) in held {
        match held {
            Err(why) if holders.contains(n) => return Err(format!("Node {n}, which it names, does not say what it holds ({why}): wait for it, or, if it is lost for good, name it in `lost`, and call again")),
            Ok(Holding::NotOpen { why }) => return Err(format!("Node {n} may hold it, its Replica there not open ({why}): wait for it, or restart that Node, or stop it and name it in `lost`, and call again")),
            _ => {}
        }
    }
    most.map(|m| m.node).ok_or_else(|| {
        let silent = match silent.is_empty() {
            true => String::new(),
            false => format!(" (Nodes {} do not answer)", listed(&silent)),
        };
        format!("no Node holds a Replica of it to recover it from{silent}: reset it, which opens it empty (POST /cluster/collections/{{id}}/shards/{{shard_id}}/reset)")
    })
}

fn listed(nodes: &BTreeSet<Uuid>) -> String {
    let nodes: Vec<String> = nodes.iter().map(Uuid::to_string).collect();
    nodes.join(", ")
}

#[cfg(test)]
mod tests {
    use super::super::reset::copy_left;
    use super::*;

    fn n(id: u128) -> Uuid {
        Uuid::from_u128(id)
    }

    fn nodes(ids: &[u128]) -> BTreeSet<Uuid> {
        ids.iter().map(|id| n(*id)).collect()
    }

    /// A replicated Shard under Shard incarnation 2, placed on `placed`, its Data Replicas on `data`.
    fn shard(data: &[u128], placed: &[u128]) -> ShardRange {
        ShardRange {
            shard_id: 1,
            hash_start: 0,
            hash_end: u64::MAX,
            placement: nodes(placed),
            primary_replica: None,
            primary_term: 0,
            in_sync: BTreeSet::new(),
            moving: None,
            reset: None,
            data_replicas: nodes(data),
            search_only_replicas: BTreeMap::new(),
            replacements: BTreeMap::new(),
            indexed: BTreeMap::new(),
            reported_primary: None,
            shard_incarnation: 2,
            started_from: None,
        }
    }

    /// The state of a Replica of Shard incarnation `of` whose last entry is at `last`, and whose
    /// last Membership has the Data Replicas `halves`; `leads` as [`Holding::State`].
    fn state(
        of: u64,
        last: (u64, u64),
        halves: &[&[u128]],
        leads: Option<bool>,
    ) -> Result<Holding, String> {
        Ok(Holding::State {
            shard_incarnation: of,
            last,
            data_replicas: halves.iter().map(|half| nodes(half)).collect(),
            applied: None,
            leads,
            halted: None,
        })
    }

    /// The Replica kept is the one that holds every committed entry any left holds, wherever it is;
    /// and what refuses the recovery is what may hold more, or a group that goes on without it.
    #[test]
    fn the_replica_that_holds_the_most_is_kept_unless_its_group_goes_on_or_another_may_hold_more() {
        const THREE: &[&[u128]] = &[&[1, 2, 3]];
        // Of a group of Data Replicas 1, 2 and 3, and Search-only Replica 4: 5 holds none.
        let s = shard(&[1, 2, 3], &[1, 2, 3, 4]);
        let judged = |s: &ShardRange, held: &[(u128, Result<Holding, String>)]| {
            let held = held.iter().map(|(id, held)| (n(*id), held.clone()));
            kept(s, &held.collect())
        };
        let runs = |last| state(2, last, THREE, Some(false));
        let keeps = |held: &[_], id| assert_eq!(judged(&s, held), Ok(n(id)));
        let refuses = |held: &[_], why: &str| {
            let refused = judged(&s, held).unwrap_err();
            assert!(refused.contains(why), "{refused}");
        };
        // The last entry decides, a Search-only Replica's too: a later Primary term before a
        // later index. Between equals a Data Replica, then the lowest Node id.
        keeps(&[(3, runs((7, 9))), (4, runs((7, 10)))], 4);
        keeps(&[(3, runs((8, 9))), (4, runs((7, 10)))], 3);
        keeps(&[(3, runs((7, 9))), (4, runs((7, 9)))], 3);
        keeps(&[(1, state(2, (7, 9), THREE, None)), (3, runs((7, 9)))], 1);
        // One placed no more, as after a recovery of the Catalog rolled back, counts as any; of an
        // earlier Shard incarnation, only where none of the Catalog's is left.
        keeps(&[(3, runs((7, 9))), (5, state(2, (7, 12), THREE, None))], 5);
        keeps(&[(3, runs((7, 9))), (5, state(1, (9, 12), THREE, None))], 3);
        keeps(&[(5, state(1, (9, 12), THREE, None))], 5);

        // A group that goes on by itself is not one to recover: it leads, or its Data Replicas that
        // run may elect. One halted, or only kept, elects nothing.
        let leads = state(2, (7, 9), THREE, Some(true));
        refuses(
            &[(1, leads.clone()), (4, runs((7, 10)))],
            "nothing to recover",
        );
        let two = [(1, runs((7, 9))), (3, runs((7, 9)))];
        refuses(&two, "elect a Primary Replica by themselves");
        keeps(&[(1, runs((7, 9))), (3, state(2, (7, 9), THREE, None))], 1);
        // Of a joint Membership, a majority of each half, or it neither elects nor commits.
        let joint = |halves| [1, 2, 4].map(|id| (id, state(2, (7, 9), halves, Some(false))));
        refuses(&joint(&[&[1, 2, 3], &[2, 4, 6]]), "elect a Primary Replica");
        keeps(&joint(&[&[1, 2, 3], &[4, 6, 7]]), 1);
        // One the Catalog does not know, whatever it can do, is recovered into it: from its Primary
        // Replica, which still commits.
        let later = |last, leads| state(3, last, THREE, Some(leads));
        let held = [
            (1, later((9, 5), true)),
            (2, later((9, 6), false)),
            (3, runs((7, 9))),
        ];
        keeps(&held, 1);

        // A Node that does not say, or whose Replica is not open, may hold more: named, or in the
        // Membership of the Replica that would be kept. Of any other Node, nothing is known.
        let silent = || Err("no answer".to_owned());
        let not_open = || {
            let why = "its disk failed".into();
            Ok(Holding::NotOpen { why })
        };
        refuses(&[(3, runs((7, 9))), (2, silent())], &n(2).to_string());
        refuses(&[(3, runs((7, 9))), (4, silent())], &n(4).to_string());
        keeps(&[(3, runs((7, 9))), (5, silent())], 3);
        let member = state(2, (7, 9), &[&[3, 5, 6]], Some(false));
        refuses(&[(3, member), (5, silent())], &n(5).to_string());
        refuses(&[(3, runs((7, 9))), (5, not_open())], &n(5).to_string());
        // None left: a reset, never an empty start.
        let lost = || {
            let why = "its Replication WAL is missing".into();
            Ok(Holding::Lost { why })
        };
        refuses(&[(1, lost()), (5, Ok(Holding::Nothing {}))], "/reset");
        refuses(&[(1, lost()), (5, silent())], &n(5).to_string());
    }

    /// thoth-ng-5eyq.26.10: whatever mix of Replicas a Shard of three Data Replicas, or of two, is
    /// left with, on the Nodes it names and on another that kept a state, an operator who does what
    /// each refusal says ends with a group that serves: its own goes on, or it starts anew from the
    /// Replica that holds the most of those left, or, none left, from nothing by a reset. A reset
    /// onto the Node of a halted Replica goes through once a recovery started from it. No Node that
    /// may hold more is passed over unless it is stopped and named lost.
    #[test]
    fn every_mix_of_replicas_ends_served_by_a_recovery_or_a_reset_doing_what_each_refusal_says() {
        #[derive(Debug, Clone, Copy, PartialEq)]
        enum Is {
            Empty,
            Lost,
            Runs,
            Halted,
            Kept,
            NotOpen,
            Silent,
            Down,
        }
        use Is::*;
        const EACH: [Is; 8] = [Empty, Lost, Runs, Halted, Kept, NotOpen, Silent, Down];
        let why = || "why".to_owned();
        let mut ends = BTreeMap::<&str, u32>::new();
        for data in [&[1, 2, 3][..], &[1, 2]] {
            let s = shard(data, data);
            let mixes = 8u32.pow(4);
            for (mix, elected) in (0..mixes).flat_map(|m| [(m, false), (m, true)]) {
                // Node 4 is named by nothing, and Node 5 holds none and is up.
                let is = |id: u32| EACH[(mix / 8u32.pow(id - 1) % 8) as usize];
                let mut nodes: BTreeMap<u128, Is> =
                    (1..=4).map(|id| (id as u128, is(id))).collect();
                nodes.insert(5, Empty);
                let voters = |nodes: &BTreeMap<u128, Is>| {
                    data.iter().filter(|id| nodes[id] == Runs).count() * 2 > data.len()
                };
                let answers = |nodes: &BTreeMap<u128, Is>, lost: &BTreeSet<Uuid>| {
                    let leads = voters(nodes) && elected;
                    let first = nodes.iter().find(|(_, is)| **is == Runs);
                    let first = first.map(|(id, _)| *id);
                    let holds = |id: u128, runs: bool, halted: Option<String>| {
                        let leads = runs.then_some(leads && first == Some(id));
                        Ok(Holding::State {
                            shard_incarnation: 2,
                            last: (7, 10 + id as u64),
                            data_replicas: vec![self::nodes(data)],
                            applied: None,
                            leads,
                            halted,
                        })
                    };
                    let answer = |(id, is): (&u128, &Is)| {
                        let said = match is {
                            Empty => Ok(Holding::Nothing {}),
                            Lost => Ok(Holding::Lost { why: why() }),
                            Runs => holds(*id, true, None),
                            Halted => holds(*id, false, Some(why())),
                            Kept => holds(*id, false, None),
                            NotOpen => Ok(Holding::NotOpen { why: why() }),
                            Silent | Down => Err(why()),
                        };
                        (n(*id), said)
                    };
                    let asked = nodes.iter().filter(|(id, _)| !lost.contains(&n(**id)));
                    asked.map(answer).collect::<BTreeMap<_, _>>()
                };
                let mut lost = BTreeSet::new();
                let what = format!("{data:?} {nodes:?} elected {elected}");
                // Stops the Node `refused` names, as it says.
                let stop = |nodes: &mut BTreeMap<u128, Is>, refused: &str| {
                    let id =
                        (nodes.keys().copied()).find(|id| refused.contains(&n(*id).to_string()));
                    let id = id.unwrap_or_else(|| panic!("{what}: names no Node: {refused}"));
                    nodes.insert(id, Down);
                    n(id)
                };
                let end = loop {
                    let held = answers(&nodes, &lost);
                    let from = match kept(&s, &held) {
                        Ok(from) => from,
                        Err(why) if why.contains("nothing to recover") => break "it leads",
                        Err(why) if why.contains("by themselves") => {
                            assert!(voters(&nodes), "{what}: {why}");
                            break "it elects";
                        }
                        Err(why) if why.contains("/reset") => {
                            while let Some(why) = {
                                let mut up = answers(&nodes, &lost);
                                up.retain(|id, _| nodes[&id.as_u128()] != Down);
                                copy_left(&named(&s), &up, n(5))
                            } {
                                assert!(!why.contains("/recover"), "{what}: {why}");
                                stop(&mut nodes, &why);
                            }
                            break "a reset";
                        }
                        Err(why) => {
                            // It names one that does not say, or is not open: no other is stopped.
                            let gone = stop(&mut nodes, &why);
                            let may = [Silent, Down, NotOpen];
                            assert!(may.contains(&is(gone.as_u128() as u32)), "{what}: {why}");
                            assert!(lost.insert(gone), "{what}: named already: {why}");
                            continue;
                        }
                    };
                    // None that may hold more is passed over, but one stopped and named lost.
                    let may = |id: &&u128| [Silent, Down, NotOpen].contains(&nodes[*id]);
                    assert!(
                        data.iter().filter(may).all(|id| lost.contains(&n(*id))),
                        "{what}"
                    );
                    // Every other that holds a state holds less.
                    let holds = |id: &u128| [Runs, Halted, Kept].contains(&nodes[id]);
                    let most = nodes.keys().copied().filter(holds).max();
                    assert_eq!(most, Some(from.as_u128()), "{what}");
                    assert!(!voters(&nodes), "{what}: its group goes on");
                    if nodes[&from.as_u128()] != Halted {
                        break "a recovery";
                    }
                    // It halts again: the others kept their states, which it confirmed none of.
                    let started = shard(&[from.as_u128()], &[from.as_u128()]);
                    let up = answers(&nodes, &lost);
                    assert_eq!(copy_left(&named(&started), &up, from), None, "{what}");
                    break "a recovery, then a reset";
                };
                *ends.entry(end).or_default() += 1;
            }
        }
        println!("{ends:?}");
        assert_eq!(ends.len(), 5, "{ends:?}");
    }
}
