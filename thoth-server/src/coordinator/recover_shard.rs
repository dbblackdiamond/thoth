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
//! shortcut: the lost Nodes returning together, as early as after the call's last look at them, may
//! acknowledge writes that then go, as at a reset; the operator stops them for good first, and
//! empties their data directories (thoth-ng-5eyq.26.25)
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
    halted: Option<&'a str>,
}

/// The Node whose Replica the recovery of Shard `s` keeps, as the Nodes not named lost said what
/// they hold of it (`held`); or why it is refused.
///
/// That of the highest Shard incarnation held, and of it the one whose last entry is the highest:
/// it holds every committed entry any of them holds, as a Primary Replica elected later held those
/// of before, and two logs that end in one Primary term are the start of one another. Between
/// equals one that did not halt, then a Data Replica, then the lowest Node id. A group its Primary Replica still leads is
/// recovered only where the Catalog does not know it, a recovery of the Catalog having rolled back
/// past its start, and from that Primary Replica, as it still commits.
///
/// Refused, and the call made again once done:
///
/// - The group the Catalog names goes on by itself, whatever a Node holds of a later start: a
///   majority of its Data Replicas confirms its Primary Replica, or runs and may elect one, of each
///   half of the last Membership its furthest Replica holds. With a majority of one half only it
///   does neither, and is to recover.
/// - A Node the Shard names, or that Membership does, does not say what it holds, and is not named
///   lost.
/// - A Replica is not open, which may hold more than those that are.
/// - No Node holds a state of it.
/// - The Replica that would be kept halted, and one that did not is left: it may halt again, its
///   group serving nothing, so the operator restarts it, or names it lost and keeps the other.
///   With each of those left halted, the one that holds the most is kept.
fn kept(s: &ShardRange, held: &BTreeMap<Uuid, Result<Holding, String>>) -> Result<Uuid, String> {
    let left = |(node, held): (&Uuid, _)| match held {
        &Ok(Holding::State {
            shard_incarnation,
            last,
            ref data_replicas,
            leads,
            ref halted,
            ..
        }) => Some(Left {
            node: *node,
            shard_incarnation,
            last,
            data_replicas,
            leads,
            halted: halted.as_deref(),
        }),
        _ => None,
    };
    let left: Vec<Left> = held.iter().filter_map(left).collect();
    let rank = |l: &&Left| {
        let (leads, runs_on) = (l.leads == Some(true), l.halted.is_none());
        let data = s.data_replicas.contains(&l.node);
        (
            l.shard_incarnation,
            leads,
            l.last,
            runs_on,
            data,
            Reverse(l.node),
        )
    };
    let most = left.iter().max_by_key(rank);
    let known = || (left.iter()).filter(|l| l.shard_incarnation == s.shard_incarnation);
    if let Some(known_most) = known().max_by_key(rank) {
        let runs = known().filter(|l| l.leads.is_some()).map(|l| l.node);
        let runs: BTreeSet<Uuid> = runs.collect();
        if known_most.leads == Some(true) {
            return Err(format!("Node {} holds its Primary Replica, as a majority of its Data Replicas confirms: its group serves, and has nothing to recover", known_most.node));
        }
        let majority = |half: &BTreeSet<Uuid>| half.intersection(&runs).count() * 2 > half.len();
        let halves = known_most.data_replicas;
        if !halves.is_empty() && halves.iter().all(majority) {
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
    if let Some((most, why)) = most.and_then(|m| Some((m, m.halted?))) {
        let healthy = left.iter().filter(|l| l.halted.is_none());
        if let Some(other) = healthy.max_by_key(rank) {
            let (node, (term, index)) = (most.node, most.last);
            let (next, (next_term, next_index)) = (other.node, other.last);
            return Err(format!("Node {node} holds the most of it, through entry {index} of term {term}, but its Replica halted ({why}), and may halt again once its group starts anew from it. Of those that did not halt, Node {next} holds the most, through entry {next_index} of term {next_term}. Restart Node {node} and call again, which keeps every entry if its Replica does not halt again; or stop Node {node}, name it in `lost`, and call again, which keeps Node {next}'s Replica and drops every entry past it"));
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
    use super::super::reset::{copy_left, judged};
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

        // Of equals, one that did not halt, a Search-only Replica's too. One that halted is kept
        // over none that did not: the refusal names it, why it halted, what the best of those holds
        // and both ways on, whatever that one's Shard incarnation. Each left halted, the one that
        // holds the most is kept.
        let halted = |of, last| match state(of, last, THREE, None) {
            Ok(Holding::State {
                shard_incarnation,
                last,
                data_replicas,
                applied,
                leads,
                ..
            }) => Ok(Holding::State {
                shard_incarnation,
                last,
                data_replicas,
                applied,
                leads,
                halted: Some("entry T7-8: refused".into()),
            }),
            other => other,
        };
        keeps(&[(1, halted(2, (7, 9))), (4, runs((7, 9)))], 4);
        keeps(&[(1, halted(2, (7, 9))), (3, halted(2, (7, 10)))], 3);
        for (of, last) in [(2, (7, 8)), (1, (6, 5))] {
            let other = state(of, last, THREE, None);
            let held = [
                (1, halted(2, (7, 10))),
                (3, halted(2, (7, 9))),
                (4, other),
                (5, state(1, (6, 4), THREE, None)),
            ];
            let refused = judged(&s, &held).unwrap_err();
            for part in [
                format!(
                    "Node {} holds the most of it, through entry 10 of term 7",
                    n(1)
                ),
                "halted (entry T7-8: refused)".into(),
                format!(
                    "Node {} holds the most, through entry {} of term {}",
                    n(4),
                    last.1,
                    last.0
                ),
                format!("Restart Node {}", n(1)),
                format!("stop Node {}, name it in `lost`", n(1)),
            ] {
                assert!(refused.contains(&part), "{part}: {refused}");
            }
        }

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
        // But not over the group the Catalog names, while that one goes on.
        let one = (4, state(3, (9, 6), THREE, None));
        refuses(&[(1, leads.clone()), one.clone()], "nothing to recover");
        let [first, second] = two.clone();
        refuses(&[first, second, one.clone()], "elect a Primary Replica");
        keeps(&[(1, runs((7, 9))), one], 4);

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
    /// Replica that holds the most of those left, or, none left, from nothing by a reset. A halted
    /// Replica a restart does not clear halts again under the next Shard incarnation: with one that
    /// did not halt left, of before, it is stopped and named lost, and the other kept in turn; with
    /// none, a reset onto its Node goes through. That other's Node may have been placed again by the
    /// first's group before it halted, and its disk not read from then on: it is named, and stopped.
    /// Each Node's answer is judged as [`judged`] does. No Node that may hold more is passed over unless
    /// it is stopped and named lost, and no Shard is reset that a Replica left could serve.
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
        /// A Node: what it answers, the Shard incarnation of the state it holds, if any, and whether
        /// its Replica halts each time it opens.
        #[derive(Debug, Clone, Copy)]
        struct Node {
            is: Is,
            of: u64,
            halts: bool,
        }
        type Nodes = BTreeMap<u128, Node>;
        /// What a group that halts did of the other Node that holds the most: nothing, placed it
        /// again, or placed it again before that Node's disk no longer reads.
        #[derive(Debug, Clone, Copy, PartialEq)]
        enum Again {
            No,
            Placed,
            Unread,
        }
        let why = || "why".to_owned();
        let mut ends = BTreeMap::<&str, u32>::new();
        let run = |data: &[u128], mix: u32, elected: bool, clears: bool, again: Again| {
            // Node 4 is named by nothing, and Node 5 holds none and is up.
            let node = |id: u32| {
                let is = EACH[(mix / 8u32.pow(id - 1) % 8) as usize];
                Node {
                    is,
                    of: 2,
                    halts: is == Halted,
                }
            };
            let mut nodes: Nodes = (1..=4).map(|id| (id as u128, node(id))).collect();
            let none = Node {
                is: Empty,
                of: 0,
                halts: false,
            };
            nodes.insert(5, none);
            let what = format!("{data:?} {nodes:?} elected {elected} clears {clears} {again:?}");
            let serves = |n: &Node| [Runs, Kept].contains(&n.is) || (n.is == Halted && clears);
            let mut could_serve: BTreeSet<u128> = (nodes.iter().filter(|(_, n)| serves(n)))
                .map(|(id, _)| *id)
                .collect();
            // The Shard as the Catalog has it, and its group's Data Replicas.
            let (mut s, mut group) = (shard(data, data), data.to_vec());
            let voters = |nodes: &Nodes, (s, group): (&ShardRange, &[u128])| {
                let runs = |id: &&u128| nodes[id].is == Runs && nodes[id].of == s.shard_incarnation;
                group.iter().filter(runs).count() * 2 > group.len()
            };
            let answers = |nodes: &Nodes, at: (&ShardRange, &[u128]), lost: &BTreeSet<Uuid>| {
                let first = nodes.iter().find(|(_, n)| n.is == Runs).map(|(id, _)| *id);
                let leads = voters(nodes, at) && elected;
                let answer = |(id, node): (&u128, &Node)| {
                    let holds = |leads, halted| {
                        Ok(Holding::State {
                            shard_incarnation: node.of,
                            last: (7 + node.of, 10 + *id as u64),
                            data_replicas: vec![self::nodes(at.1)],
                            applied: None,
                            leads,
                            halted,
                        })
                    };
                    let said = match node.is {
                        Empty => Ok(Holding::Nothing {}),
                        Lost => Ok(Holding::Lost { why: why() }),
                        Runs => holds(Some(leads && first == Some(*id)), None),
                        Halted => holds(None, Some(why())),
                        Kept => holds(None, None),
                        NotOpen => Ok(Holding::NotOpen { why: why() }),
                        Silent | Down => Err(why()),
                    };
                    let said = match node.is {
                        Runs | Halted => said,
                        _ => said.map(|held| judged(held, Some(at.0), n(*id), false)),
                    };
                    (n(*id), said)
                };
                let asked = nodes.iter().filter(|(id, _)| !lost.contains(&n(**id)));
                asked.map(answer).collect::<BTreeMap<_, _>>()
            };
            // The Node a refusal says to do something of: the first it names.
            let told = |refused: &str| {
                let id = refused.strip_prefix("Node ").and_then(|r| r.get(..36));
                let id = id.and_then(|id| Uuid::parse_str(id).ok());
                id.unwrap_or_else(|| panic!("{what}: names no Node: {refused}"))
            };
            let (mut lost, mut restarted) = (BTreeSet::new(), BTreeSet::new());
            let mut kept_last = None;
            let end = loop {
                let held = answers(&nodes, (&s, &group), &lost);
                let from = match kept(&s, &held) {
                    Ok(from) => from.as_u128(),
                    Err(why) if why.contains("nothing to recover") => break "it leads",
                    Err(why) if why.contains("by themselves") => {
                        assert!(voters(&nodes, (&s, &group)), "{what}: {why}");
                        break "it elects";
                    }
                    Err(why) if why.contains("/reset") => {
                        while let Some(why) = {
                            let mut up = answers(&nodes, (&s, &group), &lost);
                            up.retain(|id, _| nodes[&id.as_u128()].is != Down);
                            copy_left(&named(&s), &up, n(5))
                        } {
                            assert!(!why.contains("/recover"), "{what}: {why}");
                            nodes.get_mut(&told(&why).as_u128()).unwrap().is = Down;
                        }
                        break "a reset";
                    }
                    Err(why) if why.contains("its Replica halted") => {
                        let id = told(&why);
                        let node = nodes.get_mut(&id.as_u128()).unwrap();
                        assert_eq!(node.is, Halted, "{what}: {why}");
                        if restarted.insert(id) {
                            if clears {
                                (node.is, node.halts) = (Runs, false);
                            }
                            continue;
                        }
                        node.is = Down;
                        assert!(lost.insert(id), "{what}: named already: {why}");
                        continue;
                    }
                    Err(why) => {
                        // It names one that does not say, or is not open, as one placed with nothing
                        // found is: no other is stopped.
                        let id = told(&why);
                        let node = nodes.get_mut(&id.as_u128()).unwrap();
                        let may = [Silent, Down, NotOpen].contains(&node.is)
                            || (node.is == Empty && s.placement.contains(&id));
                        assert!(may, "{what}: {why}");
                        node.is = Down;
                        assert!(lost.insert(id), "{what}: named already: {why}");
                        continue;
                    }
                };
                // None that may hold more is passed over, but one stopped and named lost.
                let named = named(&s);
                let may = |(id, node): &(&u128, &Node)| match node.is {
                    NotOpen => true,
                    Silent | Down => named.contains(&n(**id)),
                    _ => false,
                };
                let named_lost = |(id, _): (&u128, &Node)| lost.contains(&n(*id));
                assert!(nodes.iter().filter(may).all(named_lost), "{what}");
                // Every other that holds a state holds less; and the one kept halted only where
                // each did.
                let holds = |(_, n): &(&u128, &Node)| [Runs, Halted, Kept].contains(&n.is);
                let left = || nodes.iter().filter(holds);
                let most = left().max_by_key(|(id, n)| (n.of, **id)).map(|(id, _)| *id);
                assert_eq!(most, Some(from), "{what}");
                assert!(!voters(&nodes, (&s, &group)), "{what}: its group goes on");
                let halted = nodes[&from].is == Halted;
                assert!(!halted || left().all(|(_, n)| n.is == Halted), "{what}");
                if kept_last == Some(from) {
                    // It halted again, alone: a reset onto its Node goes through.
                    let up = answers(&nodes, (&s, &group), &lost);
                    assert_eq!(copy_left(&named, &up, n(from)), None, "{what}");
                    break "a recovery, then a reset";
                }
                // Its group starts anew from it. The others are taken out, their states kept until
                // that group confirms they may go: never, if its Replica halts.
                kept_last = Some(from);
                for (_, node) in nodes.iter_mut().filter(|(id, _)| **id != from) {
                    if [Runs, Halted].contains(&node.is) {
                        node.is = Kept;
                    }
                }
                let next = s.shard_incarnation + 1;
                (s, group) = (shard(&[from], &[from]), vec![from]);
                s.shard_incarnation = next;
                let node = nodes.get_mut(&from).unwrap();
                node.of = next;
                if !node.halts || clears {
                    break "a recovery";
                }
                node.is = Halted;
                restarted.remove(&n(from));
                s.started_from = Some(StartedFrom::Survivor { node: n(from) });
                let kept = nodes.iter_mut().filter(|(_, n)| n.is == Kept);
                if let Some((id, node)) = kept.max_by_key(|(id, n)| (n.of, **id)) {
                    if again != Again::No {
                        s.data_replicas.insert(n(*id));
                        s.replacements.insert(n(*id), n(*id));
                    }
                    if again == Again::Unread {
                        node.is = NotOpen;
                        could_serve.remove(id);
                    }
                }
            };
            (end, !could_serve.is_empty())
        };
        let mut told = |data: &[u128], mix, elected, clears, again| {
            let (end, could_serve) = run(data, mix, elected, clears, again);
            assert!(
                !(could_serve && end.contains("reset")),
                "{data:?} {mix} {again:?}"
            );
            *ends.entry(end).or_default() += 1;
        };
        for data in [&[1, 2, 3][..], &[1, 2]] {
            for mix in 0..8u32.pow(4) {
                for elected in [false, true] {
                    told(data, mix, elected, true, Again::No);
                    for again in [Again::No, Again::Placed, Again::Unread] {
                        told(data, mix, elected, false, again);
                    }
                }
            }
        }
        println!("{ends:?}");
        assert_eq!(ends.len(), 5, "{ends:?}");
    }
}
