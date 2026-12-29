//! A majority of a Shard's Data Replicas lost for good (thoth-ng-5eyq.26.10; INVARIANTS.md RS12),
//! and the operator's way out: a recovery from the Replica that holds the most, or, no copy left, a
//! reset. Five Nodes, each a Catalog voter, hold one Collection of two Shards of three Data
//! Replicas and a Search-only Replica, over the Nodes, the disks and the network of the cluster
//! simulation. Clients write, delete and get all along. Each seed runs [`ROUNDS`] rounds
//! ([`Round`]), one Shard's majority lost in each:
//!
//! 1. The third Data Replica, the Search-only Replica, both or none are cut off while more writes
//!    are acknowledged without them; a Move, a drain or an alter begins.
//! 2. Two Data Replicas go at once: their Nodes for good, or their state, their Nodes up; for a
//!    reset, every copy goes.
//! 3. The operator ([`Run::operate`]) asks each Shard's recovery through random Nodes, its dry run
//!    then the confirmed call, and does only what each refusal says; meanwhile one [`Trouble`]: the
//!    power of the Node of the Replica kept cut at a step of its start anew, that Node down at a
//!    random moment of it, the Catalog's voters apart (so another Leader), another Replica's Node
//!    cut off, or kept behind the Catalog, or messages lost. In some rounds the Replica the dry run
//!    named loses its state before the confirmed call.
//! 4. The Nodes gone return with their data directory emptied, each joining as a new Node, and leave
//!    the cluster as they were; in some rounds one alone returns with its data, on the Catalog of
//!    before, and is restarted if that leaves it not ready ([`Run::restart_behind`]).
//! 5. Each Shard has its Replicas back, the clients pause, and the round is judged.
//!
//! **What is judged.** Each write's fate is read from the Replicas' Op id records once they agree
//! ([`Run::judge`]). What each Replica held before the confirmed call is read by the simulation
//! itself, from its Engine and a copy of its Replication WAL's files ([`Snap`]), never from the
//! recovery's answer. So:
//!
//! - every write the Replica kept held then is there after, at its Seq; a write acknowledged may be
//!   missing only if that Replica lacked it, and no other left held it either; and the Replica kept
//!   ends no earlier than any other left ([`judge_writes`], [`Run::furthest`]);
//! - every write acknowledged of a request sent since the loss is there: none was acknowledged by a
//!   group of an earlier Shard incarnation;
//! - after a reset nothing of before is, on any Replica;
//! - each get reads what the history it was answered from allows ([`judge_reads`]);
//! - each Shard's Replicas are alike, documents, Op ids and indexes ([`compare_incarnation`]), all
//!   under the Shard incarnation the Catalog names, and every Node is ready;
//! - no Replica answers a message sent under another Shard incarnation ([`watch`]);
//! - each refusal is one whose documented way on clears it, so that the Shard takes a write again
//!   within [`OPERATE_WITHIN`], and answers a get.
//!
//! **Left out**: the lost Nodes returning together with their data, enough of them for a majority
//! of the group of before, a known limit (thoth-ng-5eyq.26.25): the writes they take among
//! themselves until each holds the change are lost.
use super::*;
use openraft::storage::RaftLogStorage;
use openraft::{EntryPayload, RaftLogReader};
use serde::de::IgnoredAny;
use thoth_replication::group::{entry_id, Types};
use thoth_replication::{LogStore, Syncer, SEGMENT_BYTES};
use thoth_server::catalog::{ShardRange, StartedFrom};
use thoth_server::coordinator::NotOpen;

/// The Nodes of the cluster at a time.
const CLUSTER: usize = 5;
const ROUNDS: usize = 2;
/// The Nodes that join in place of those gone, two a round at most.
const SPARES: usize = 2 * ROUNDS;
const WRITERS: usize = 4;
/// The first client of the simulation's own writes, a round's before its loss, then its probe's.
const OWN_CLIENTS: usize = 900;
/// The writes acknowledged past the Replicas cut off, before a loss.
const AHEAD: usize = 8;
/// The operator's calls bring a Shard back within this long, whatever the trouble, or it is a
/// violation: two Nodes counted down, a Node of the Replica kept down and back, two calls.
const OPERATE_WITHIN: Duration = Duration::from_secs(180);
/// The Primary Replica left goes by its lease this long after the loss, four heartbeats, and
/// stands down after twelve.
const LEASE: Duration = Duration::from_secs(4);
/// A Shard that takes a write again answers a get within this long.
const SERVED_WITHIN: Duration = Duration::from_secs(60);
/// A recovery's answer: its Nodes' answers, a look at those lost, then its start.
const OPERATOR_ANSWER: Duration = Duration::from_secs(60);

/// A Node back alone with its data runs so long before it hears the others.
const ALONE_FOR: Duration = Duration::from_secs(5);
/// Counts the messages of a Replication group that reached a Replica of another Shard incarnation,
/// and those it refused.
const CROSSED: &str = "messages between Shard incarnations refused";

/// Why a Node opens no Shard of a Collection whose field dictionary it holds past the Catalog it
/// started on.
const DICTIONARY_AHEAD: &str =
    "field dictionary: field dictionary refused: malformed: the names would renumber a field id";
/// Counts the restarts of such a Node ([`Run::restart_behind`]).
const RESTARTED: &str = "Node restarted, its Catalog behind its field dictionary";

/// How a Shard's majority goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Gone {
    /// With both Nodes.
    Nodes,
    /// One with its Node, the other's state alone.
    NodeAndState,
    /// Both states, each Node up again.
    States,
}

/// What else is under way as it goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Meanwhile {
    Nothing,
    /// The Move of the Shard's `n`th Replica, by Node, to the Node that holds none.
    Move(usize),
    /// The drain of the Node of its `n`th Replica.
    Drain(usize),
    /// An alter, whose definition no Shard without a majority activates.
    Alter,
}

/// What befalls the Nodes as the operator brings the Shard back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Trouble {
    Nothing,
    /// The power of the Node the group starts anew on cut at this step of the start.
    CutPower(&'static str),
    /// That Node down so many ms after the confirmed call is sent.
    Kill(Down, u64),
    /// No Node of the cluster hears another, so its Leader steps down.
    VotersApart,
    /// Another Replica's Node hears no other, nor they it.
    CutOff,
    /// The Node of the Search-only Replica gets no change of the Catalog: it runs its Replica of
    /// before on, which probes the Primary Replica it knows, the one the group starts anew from.
    Behind,
    Lossy,
}

/// One majority lost, and what goes with it.
#[derive(Debug, Clone)]
struct Round {
    /// The Shard's position.
    at: usize,
    /// Every copy goes, so the Shard is reset; else two Data Replicas, and it is recovered.
    reset: bool,
    gone: Gone,
    /// What of a state goes ([`Step::LoseState`]).
    what: usize,
    /// The Data Replica left is the Primary Replica.
    keeps_primary: bool,
    /// The Data Replica left, and the Search-only Replica, miss the last writes.
    away: (bool, bool),
    meanwhile: Meanwhile,
    trouble: Trouble,
    /// The Replica the first dry run names loses its state before the confirmed call.
    between: bool,
    /// The first Node gone returns alone with its data, not emptied.
    alone: bool,
    /// The clients run so long before it.
    before: Duration,
}

/// The rounds of `seed`. What each tries is dealt in turn over the seeds, so a few seeds try each
/// at least once; the rest is drawn.
fn rounds(seed: u64) -> Vec<Round> {
    let mut rng = Rng::new(stream(seed, 7_000));
    (0..ROUNDS as u64)
        .map(|k| {
            let deal = seed * ROUNDS as u64 + k;
            let kill = [Down::Crash, Down::PowerCut, Down::Planned][rng.below(3) as usize];
            let trouble = [
                Trouble::Nothing,
                Trouble::CutPower("anew.voted"),
                Trouble::Kill(kill, rng.below(1_500)),
                Trouble::VotersApart,
                Trouble::CutPower("anew.appended"),
                Trouble::Behind,
                Trouble::CutOff,
                Trouble::Lossy,
            ][(deal % 8) as usize];
            // The Replica behind probes the Primary Replica it knows, so that one is kept.
            let behind = trouble == Trouble::Behind;
            let reset = deal % 3 == 2 && !behind;
            let pick = rng.below(4) as usize;
            let meanwhile = match (deal / 2 + 3 * k) % 4 {
                1 if !reset => Meanwhile::Move(pick),
                2 if !reset => Meanwhile::Drain(pick),
                3 => Meanwhile::Alter,
                _ => Meanwhile::Nothing,
            };
            let mut round = Round {
                at: rng.below(SHARDS as u64) as usize,
                reset,
                gone: [Gone::Nodes, Gone::NodeAndState, Gone::States][rng.below(3) as usize],
                what: rng.below(3) as usize,
                keeps_primary: rng.below(3) == 0,
                away: [(true, false), (false, true), (true, true), (false, false)]
                    [rng.below(4) as usize],
                meanwhile,
                trouble,
                between: !reset && rng.below(3) == 0,
                alone: rng.below(3) == 0,
                before: ms(2_000 + rng.below(3_000)),
            };
            if behind {
                (round.keeps_primary, round.away.0, round.between) = (true, false, false);
                // The Catalog keeps a majority without it.
                if round.gone == Gone::Nodes {
                    round.gone = Gone::NodeAndState;
                }
            }
            round
        })
        .collect()
}

/// What a Replica held, as its Engine and its Replication WAL's files say.
#[derive(Debug, Clone)]
struct Snap {
    /// The Shard incarnation it ran under.
    under: u64,
    /// Its last entry's Primary term and index.
    last: Entry,
    /// The writes it held, applied or not, by Op id.
    ops: BTreeSet<String>,
}

/// A Shard whose group started anew in a round.
#[derive(Debug, Clone)]
struct Change {
    /// Its majority was gone by then: nothing answered of a request sent since is of before.
    since: Duration,
    /// The Node of the Replica kept, and the writes it held; none for a reset.
    kept: Option<(usize, BTreeSet<String>)>,
    /// What each other Replica left held.
    others: Vec<(usize, BTreeSet<String>)>,
}

/// What a refusal says, by the operator's text (`docs/design/clustering-design.md` section 13.4).
#[derive(Debug, Clone, PartialEq, Eq)]
enum Told {
    /// Its group goes on, and has a Primary Replica.
    Served,
    /// Something to wait for: an election, a Replica that opens, a Node named lost not yet counted
    /// down, another change of the Collection.
    Wait,
    /// This Node does not say what it holds: waited for, or named lost.
    Silent(Uuid),
    /// No copy is left: a reset.
    Reset,
    /// None of these.
    Unknown,
}

fn told(why: &str) -> Told {
    let says = |part: &str| why.contains(part);
    let node = || {
        let from = why.find("Node ")? + "Node ".len();
        why.get(from..from + 36)?.parse().ok()
    };
    match () {
        _ if says("has nothing to recover") => Told::Served,
        _ if says("does not say what it holds") => node().map_or(Told::Unknown, Told::Silent),
        _ if says("reset it, which opens it empty") => Told::Reset,
        _ if says("elect a Primary Replica by themselves")
            || says("not open (")
            || says("changed at version")
            || says("named lost, is up")
            || says("named lost, runs") =>
        {
            Told::Wait
        }
        // A reset's: its Node down or not answering, or one that held it seen still.
        _ if says("is down") || says("does not answer") || says("which holds it, ") => Told::Wait,
        _ => Told::Unknown,
    }
}

/// The one Collection of the clients, at index 0 of [`NAMES`].
const COLL: (usize, u32) = (0, 0);

struct Run {
    sim: Arc<Sim>,
    rt: tokio::runtime::Runtime,
    rng: Rng,
    /// By Shard position: the writes committed as the last round was judged, and their Seqs.
    committed: [BTreeMap<String, u64>; SHARDS],
    /// What each Replica left held, by Node and Shard position ([`Self::look`]).
    snaps: HashMap<(usize, usize), Snap>,
    changes: BTreeMap<usize, Change>,
    /// The next Node to join in place of one gone.
    spare: usize,
    /// The writes and the gets judged so far, none in flight then.
    judged: (usize, usize),
    /// The Nodes restarted since they last returned alone ([`Self::restart_behind`]).
    restarted: BTreeSet<usize>,
}

impl Run {
    fn index(&self, id: &Uuid) -> Option<usize> {
        self.sim.slots.iter().position(|s| s.addr == id.to_string())
    }

    fn id(&self, n: usize) -> Uuid {
        self.sim.slots[n].addr.parse().unwrap()
    }

    /// The Collection as the most recent Catalog of a Node up has it.
    fn collection(&self) -> Option<Collection> {
        let catalogs = (0..self.sim.nodes).filter_map(|n| self.sim.slots[n].coordinator());
        let held = catalogs.filter_map(|(c, _)| c.catalog().collection(1, NAMES[COLL.0]).cloned());
        held.max_by_key(|c| c.version)
    }

    fn placed(&self, at: usize) -> Option<ShardRange> {
        Some(self.collection()?.shards[at].clone())
    }

    fn identity(&self, at: usize) -> ShardIdentity {
        lock(&self.sim.held)[COLL.0].collection.identity(at)
    }

    /// A Node up, drawn.
    fn any_up(&mut self) -> Option<usize> {
        self.up_but(&[])
    }

    /// A Node up but those of `away`, drawn.
    fn up_but(&mut self, away: &[usize]) -> Option<usize> {
        let up = (0..self.sim.nodes).filter(|n| self.sim.slots[*n].is_up() && !away.contains(n));
        let up: Vec<usize> = up.collect();
        let drawn = self.rng.below(up.len().max(1) as u64);
        up.get(drawn as usize).copied()
    }

    /// Starts Node `n`, its answers watched ([`watch`]).
    fn up(&self, n: usize) -> bool {
        up(&self.sim, n)
    }

    /// Node `n`'s Shard directory of Shard `at`.
    fn dir(&self, n: usize, at: usize) -> PathBuf {
        self.sim.shard_dir(n, COLL.0, at, self.identity(at))
    }

    /// `method path` on Node `n`'s admin port, with a management key: its answer, unless the Node
    /// goes down meanwhile or it takes longer than [`OPERATOR_ANSWER`], a violation.
    fn admin(
        &self,
        n: usize,
        (method, path, body): (&str, &str, Value),
    ) -> Result<(StatusCode, Value), String> {
        let slot = &self.sim.slots[n];
        let (coordinator, _) = slot.coordinator().ok_or("its Node is down")?;
        let (_, mut gone) = slot.client().ok_or("its Node is down")?;
        let started = thoth_server::admin::Started::default();
        let _ = started.set(coordinator);
        let telemetry = thoth_engine::telemetry::Telemetry::new();
        let admin = thoth_server::admin::router(started, telemetry);
        let (m, p, b) = (method.to_owned(), path.to_owned(), body.to_string());
        let sent = self
            .rt
            .spawn(async move { call_as(&admin, Some(MANAGEMENT_KEY), &m, &p, &[], &b).await });
        let abort = sent.abort_handle();
        let answer = self.rt.block_on(async {
            tokio::select! {
                sent = sent => sent.map_err(|e| e.to_string()),
                _ = gone.wait_for(|g| *g) => Err("its Node went down".to_owned()),
                _ = tokio::time::sleep(OPERATOR_ANSWER) => Err("unanswered".to_owned()),
            }
        });
        abort.abort();
        if answer.as_ref().is_err_and(|e| e == "unanswered") {
            self.sim.violation(format!(
                "{method} {path} through n{n} was not answered within {OPERATOR_ANSWER:?}"
            ));
        }
        match slot.crashed() {
            true => Err("its Node's power was cut".into()),
            false => answer,
        }
    }

    /// `method path` through a Node up, again until answered 200, within `bound`: whether it was.
    fn admin_until(&mut self, call: (&str, &str, Value), bound: Duration) -> bool {
        let (began, mut last) = (Instant::now(), String::new());
        while !self.sim.aborted() {
            if let Some(n) = self.any_up() {
                let why = match self.admin(n, call.clone()) {
                    Ok((StatusCode::OK, _)) => return true,
                    Ok((status, answer)) => format!("{status} {}", answer["error"]["message"]),
                    Err(why) => why,
                };
                if why != last {
                    self.sim
                        .line(format!("{} {} through n{n}: {why}", call.0, call.1));
                    last = why;
                }
            }
            if began.elapsed() > bound {
                let (method, path, _) = call;
                self.sim.fatal(format!(
                    "{method} {path} was not answered 200 within {bound:?}: {last}"
                ));
                return false;
            }
            std::thread::sleep(ms(200));
        }
        false
    }

    /// Keys of Shard `at` that the clients do not write.
    fn keys_of(&self, at: usize) -> Vec<String> {
        let held = lock(&self.sim.held);
        let on = |key: &String| held[COLL.0].collection.shard_of(key.as_bytes()) == at;
        (0..).map(|i| format!("b{i}")).filter(on).take(3).collect()
    }

    /// A write of Shard `at` by client `client`, its `n`th, through Nodes up but those of `away`
    /// until acknowledged, within `bound`: whether it was.
    fn write(
        &mut self,
        (client, at, n): (usize, usize, usize),
        away: &[usize],
        bound: Duration,
    ) -> bool {
        let keys = self.keys_of(at);
        let (began, mut tries) = (Instant::now(), 0);
        while began.elapsed() < bound && !self.sim.aborted() {
            tries += 1;
            let (Some(first), Some(second)) = (self.up_but(away), self.up_but(away)) else {
                std::thread::sleep(ms(50));
                continue;
            };
            let op = format!("o{client}-{at}-{n}-{tries}");
            let fields = json!({ "title": format!("green {op}"), "year": n });
            let key = keys[n % keys.len()].clone();
            let nodes = (first, second);
            let acked = (self.sim).write(&self.rt, client, COLL, &key, op, Some(fields), nodes);
            if acked.is_some() {
                return true;
            }
        }
        false
    }

    /// What Node `n`'s Replica of Shard `at` holds. One that does not run, placed there no more,
    /// holds what it last did: its Engine is closed, and its log read as it stands.
    fn snap(&self, n: usize, at: usize) -> Option<Snap> {
        let (last, mut ops) = logged(&self.dir(n, at))?;
        let shown = self.snaps.get(&(n, at));
        let running = self.sim.replica_on(n, self.identity(at));
        let Some((under, shard)) = running.and_then(|r| Some((r.shard_incarnation(), r.shard()?)))
        else {
            let shown = shown?;
            ops.extend(shown.ops.iter().cloned());
            let last = last.max(Some(shown.last))?;
            return Some(Snap {
                under: shown.under,
                last,
                ops,
            });
        };
        let checkpoint = shard.replication_checkpoint().and_then(|c| c.entry);
        let applied = checkpoint.map(|e| (e.primary_term, e.index));
        for w in lock(&self.sim.history).writes.iter() {
            if self.shard_of(&w.key) == at
                && matches!(shard.op_id_record(w.op_id.as_bytes()), Ok(Some(_)))
            {
                ops.insert(w.op_id.clone());
            }
        }
        Some(Snap {
            under,
            last: last.max(applied)?,
            ops,
        })
    }

    fn shard_of(&self, key: &str) -> usize {
        lock(&self.sim.held)[COLL.0]
            .collection
            .shard_of(key.as_bytes())
    }

    /// What each Node up holds of Shard `at` is read again, its group not started anew past Shard
    /// incarnation `under` there.
    fn look(&mut self, at: usize, under: u64) {
        for n in 0..self.sim.nodes {
            if !self.sim.slots[n].is_up() || self.sim.slots[n].crashed() {
                continue;
            }
            if let Some(snap) = self.snap(n, at).filter(|s| s.under <= under) {
                self.snaps.insert((n, at), snap);
            }
        }
    }

    // --- a round ------------------------------------------------------------------------------

    fn round(&mut self, i: usize, r: &Round) {
        let sim = Arc::clone(&self.sim);
        std::thread::sleep(r.before);
        self.restart_behind(i);
        let Some((gone, since)) = self.lose(i, r) else {
            return;
        };
        // The Shard named first; the other may have lost its majority with the same Nodes.
        for at in [r.at, 1 - r.at] {
            if !self.operate(i, r, at, &gone, since) {
                return;
            }
        }
        if !self.replace(i, r, &gone) || sim.aborted() {
            return;
        }
        if let Some(pause) = self.settle(i, r) {
            self.judge(i);
            pause.end();
        }
    }

    /// Round `i`'s loss: the Nodes gone for good, and when the majority was. None if the run is
    /// aborted.
    fn lose(&mut self, i: usize, r: &Round) -> Option<(BTreeSet<usize>, Duration)> {
        let sim = Arc::clone(&self.sim);
        let (at, identity) = (r.at, self.identity(r.at));
        let (_, primary) = sim.primary_within(identity)?;
        let s = self.placed(at)?;
        let data: Vec<usize> = (s.data_replicas.iter())
            .filter_map(|id| self.index(id))
            .collect();
        let left = match r.keeps_primary && data.contains(&primary) {
            true => primary,
            false => *data.iter().find(|n| **n != primary)?,
        };
        let lost: Vec<usize> = data.iter().copied().filter(|n| *n != left).collect();
        let search_only = (s.search_only_replicas.keys()).find_map(|id| self.index(id));
        let away: Vec<usize> = [(r.away.0, Some(left)), (r.away.1, search_only)]
            .into_iter()
            .filter_map(|(away, n)| n.filter(|_| away))
            .collect();
        let cuts: Vec<(usize, usize)> = (away.iter())
            .flat_map(|n| (0..sim.nodes).filter(move |o| o != n).map(move |o| (*n, o)))
            .flat_map(|(n, o)| [(n, o), (o, n)])
            .collect();
        for (from, to) in &cuts {
            sim.add_cut(*from, *to);
        }
        let ahead = (0..AHEAD).filter(|n| self.write((OWN_CLIENTS + i, at, *n), &away, ms(20_000)));
        let ahead = ahead.count();
        sim.line(format!(
            "round {i}: {} on {data:?}, Search-only Replica on {search_only:?}, Primary Replica n{primary}; {lost:?} to go ({:?}), {ahead} writes acknowledged past {away:?}",
            sim.name(identity),
            r.gone
        ));
        self.begin_meanwhile(i, r, &s, &away);

        let gone: BTreeSet<usize> = match r.gone {
            Gone::Nodes => lost.iter().copied().collect(),
            Gone::NodeAndState => lost[..1].iter().copied().collect(),
            Gone::States => BTreeSet::new(),
        };
        let mut down: BTreeSet<usize> = lost.iter().copied().collect();
        if r.reset {
            // Every copy, wherever one is.
            down.extend(
                (0..sim.nodes).filter(|n| sim.slots[*n].is_up() && self.dir(*n, at).exists()),
            );
        }
        for n in &down {
            if !sim.take_down(*n, Down::Crash) {
                return None;
            }
        }
        let since = sim.at();
        for n in down.difference(&gone) {
            self.remove(*n, at, r.what);
        }
        for (from, to) in &cuts {
            sim.remove_cut(*from, *to);
        }
        // Together: a Node started with too few others for a Catalog Leader waits for one.
        let starts: Vec<JoinHandle<bool>> = (down.difference(&gone).copied())
            .map(|n| {
                let sim = Arc::clone(&sim);
                std::thread::spawn(move || up(&sim, n))
            })
            .collect();
        if !starts.into_iter().all(|start| start.join().unwrap()) {
            return None;
        }
        sim.line(format!(
            "round {i}: {} lost its {} on {down:?}, n{gone:?} for good",
            sim.name(identity),
            ["majority", "every copy"][r.reset as usize]
        ));
        (!sim.aborted()).then_some((gone, since))
    }

    /// `what` of the state of Shard `at` removed on Node `n`, down, its keyspaces kept.
    fn remove(&mut self, n: usize, at: usize, what: usize) {
        self.snaps.remove(&(n, at));
        let dir = self.dir(n, at);
        let record = (self.sim.dirs[n].path().join("replicas"))
            .join(self.identity(at).collection_uuid())
            .join(dir.file_name().unwrap());
        let _ = match what {
            0 => std::fs::remove_dir_all(dir.join("wal")),
            1 => std::fs::remove_dir_all(&dir),
            _ => std::fs::remove_dir_all(&dir).and_then(|()| std::fs::remove_file(&record)),
        };
    }

    /// The change under way as round `i`'s majority goes, asked through a Node up but those of
    /// `away`, again while no Leader takes it.
    fn begin_meanwhile(&mut self, i: usize, r: &Round, s: &ShardRange, away: &[usize]) {
        let replicas: Vec<Uuid> = s.placement.iter().copied().collect();
        let collection = lock(&self.sim.held)[COLL.0].collection.id;
        let (kind, call) = match r.meanwhile {
            Meanwhile::Nothing => return,
            Meanwhile::Move(pick) => {
                let source = replicas[pick % replicas.len()];
                let up = (0..self.sim.nodes).filter(|n| self.sim.slots[*n].is_up());
                let free = up.map(|n| self.id(n)).find(|id| !replicas.contains(id));
                let Some(destination) = free else { return };
                let body = json!({ "collection": collection, "shard": s.shard_id, "source": source, "destination": destination });
                (
                    "loss with a Move under way",
                    ("POST", "/cluster/moves".to_owned(), body),
                )
            }
            Meanwhile::Drain(pick) => {
                let node = replicas[pick % replicas.len()];
                let path = format!("/cluster/nodes/{node}/drain");
                (
                    "loss with a drain under way",
                    ("POST", path, json!({ "draining": true })),
                )
            }
            Meanwhile::Alter => {
                let field = format!("extra{i}");
                let body = json!({ "put_fields": { field: { "text": {} } } });
                let path = format!("{COLLECTIONS}/{}", NAMES[COLL.0]);
                ("loss with an alter under way", ("PATCH", path, body))
            }
        };
        self.sim.count(kind, false);
        let began = Instant::now();
        let (took, said) = loop {
            let Some(n) = self.up_but(away) else { return };
            let answer = match call.0 {
                "PATCH" => {
                    let body = call.2.to_string();
                    (self.sim).call(&self.rt, n, (call.0, &call.1, &[], &body))
                }
                _ => self.admin(n, (call.0, &call.1, call.2.clone())),
            };
            let status = answer.as_ref().ok().map(|(status, _)| *status);
            // The Catalog holds the alter, which the Nodes cut off do not yet.
            let held = |(_, a): &(_, Value)| a.to_string().contains("is altered (Catalog version");
            let made = answer.as_ref().is_ok_and(held);
            let again = status == Some(StatusCode::SERVICE_UNAVAILABLE) && !made;
            if !again || began.elapsed() > DEADLINE || self.sim.aborted() {
                let said = answer.map(|(status, a)| format!("{status} {}", a["error"]["message"]));
                break (made || status.is_some_and(|s| s.is_success()), said);
            }
            std::thread::sleep(ms(200));
        };
        let what = r.meanwhile;
        (self.sim).line(format!("round {i}: {what:?}: {said:?}"));
        if took {
            self.sim.count(kind, true);
        }
    }

    // --- the operator -------------------------------------------------------------------------

    /// Shard `at` brought back after round `i`'s loss, by its recovery, or, where that says no copy
    /// is left, its reset, each refusal's way on taken: whether it was, within [`OPERATE_WITHIN`].
    /// The Shard may have kept its majority, and need neither.
    fn operate(
        &mut self,
        i: usize,
        r: &Round,
        at: usize,
        gone: &BTreeSet<usize>,
        since: Duration,
    ) -> bool {
        let sim = Arc::clone(&self.sim);
        let label = sim.name(self.identity(at));
        let id = lock(&sim.held)[COLL.0].collection.id;
        let Some(mut before) = self.placed(at).map(|s| s.shard_incarnation) else {
            return false;
        };
        let first = before;
        let path = |what: &str| format!("/cluster/collections/{id}/shards/{}/{what}", at + 1);
        // This round's own loss: with what it asks between and beside the calls.
        let own = at == r.at;
        let (mut between, mut trouble) = (own && r.between, own.then_some(r.trouble));
        let mut troubled: Option<JoinHandle<()>> = None;
        let (client, mut probes) = (OWN_CLIENTS + 100 + i, 0);
        let mut named = BTreeSet::<Uuid>::new();
        // Told that the group serves, and a write tried, the Primary Replica left would stand down
        // before the group starts anew, and the Replica behind would know none to probe.
        if own && r.trouble == Trouble::Behind {
            std::thread::sleep(LEASE);
        }
        let (began, mut last) = (Instant::now(), String::new());
        let served = loop {
            if sim.aborted() {
                break false;
            }
            if began.elapsed() > OPERATE_WITHIN {
                sim.violation(format!(
                    "round {i}: {label} is not brought back within {OPERATE_WITHIN:?} by what each refusal says; last: {last}"
                ));
                break false;
            }
            std::thread::sleep(ms(200));
            let Some(n) = self.any_up() else { continue };
            let now = self.placed(at).map_or(before, |s| s.shard_incarnation);
            if now == before {
                self.look(at, before);
            }
            let ask = |confirm| json!({ "lost": named, "confirm": confirm });
            let said = self.admin(n, ("POST", &path("recover"), ask(false)));
            let said = self.said(
                &said,
                &mut last,
                &format!("round {i}: {label}'s recovery"),
                n,
            );
            match said {
                Said::Kept(answer) => {
                    if answer["recovered"] != json!(false) {
                        sim.violation(format!("{label}: a dry run answered {answer}"));
                    }
                    let Some(from) = self.furthest(at, &answer, "the dry run") else {
                        continue;
                    };
                    if std::mem::take(&mut between) {
                        sim.line(format!(
                            "round {i}: n{from}'s Replica of {label}, which the dry run would keep, loses its state"
                        ));
                        sim.count("Replica lost between dry run and confirm", false);
                        if !sim.take_down(from, Down::Crash) {
                            break false;
                        }
                        self.remove(from, at, r.what);
                        if !self.up(from) {
                            break false;
                        }
                        sim.count("Replica lost between dry run and confirm", true);
                        continue;
                    }
                    if let Some(trouble) = trouble.take() {
                        troubled = self.trouble(i, trouble, from, at);
                    }
                    let said = self.admin(n, ("POST", &path("recover"), ask(true)));
                    let what = format!("round {i}: {label}'s recovery, confirmed");
                    if let Said::Kept(answer) = self.said(&said, &mut last, &what, n) {
                        if answer["recovered"] != json!(true) {
                            sim.violation(format!("{label}: a confirmed call answered {answer}"));
                        }
                        self.furthest(at, &answer, "the confirmed call");
                    }
                }
                // As a write says: the Primary Replica left leads by its lease for a moment more.
                Said::Told(Told::Served) => {
                    probes += 1;
                    if self.write((client, at, probes), &[], ms(1)) {
                        break true;
                    }
                }
                Said::Told(Told::Reset) => {
                    let copies = self.snaps.keys().filter(|(_, a)| *a == at).count();
                    if copies > 0 && now == before {
                        sim.violation(format!(
                            "{label}'s recovery finds no copy, where {:?} hold one",
                            self.snaps
                                .keys()
                                .filter(|(_, a)| *a == at)
                                .collect::<Vec<_>>()
                        ));
                    }
                    let Some(onto) = self.any_up() else { continue };
                    let node = self.id(onto);
                    let ask = |confirm| json!({ "node": node, "confirm": confirm });
                    let said = self.admin(n, ("POST", &path("reset"), ask(false)));
                    let what = format!("round {i}: {label}'s reset onto n{onto}");
                    if !matches!(self.said(&said, &mut last, &what, n), Said::Kept(_)) {
                        continue;
                    }
                    if let Some(trouble) = trouble.take() {
                        troubled = self.trouble(i, trouble, onto, at);
                    }
                    let said = self.admin(n, ("POST", &path("reset"), ask(true)));
                    self.said(&said, &mut last, &format!("{what}, confirmed"), n);
                }
                Said::Told(Told::Silent(node)) => {
                    let Some(k) = self.index(&node) else { continue };
                    // One that can return is waited for; one lost for good is named so.
                    if gone.contains(&k) && named.insert(node) {
                        sim.line(format!("round {i}: n{k} is named lost"));
                    }
                }
                Said::Told(Told::Wait) | Said::Nothing => {}
                Said::Told(Told::Unknown) => {
                    sim.violation(format!(
                        "round {i}: {label}: a refusal with no documented way on: {last}"
                    ));
                    break false;
                }
            }
            // The group started anew: what was held is what its Replica held as it was named.
            if let Some(s) = self.placed(at).filter(|s| s.shard_incarnation > before) {
                before = s.shard_incarnation;
                self.changed(at, &s, since);
            }
        };
        if let Some(troubled) = troubled {
            if let Err(why) = join_within(troubled, STOP_WITHIN * 2 + OPEN_WITHIN) {
                sim.fatal(format!("round {i}'s trouble {why}"));
            }
        }
        if !served {
            return false;
        }
        if let Some(s) = self.placed(at).filter(|s| s.shard_incarnation > before) {
            self.changed(at, &s, since);
        }
        let took = began.elapsed();
        let now = self.placed(at).map_or(first, |s| s.shard_incarnation);
        sim.line(format!(
            "round {i}: {label} serves {took:?} after the operator's first call, from Shard incarnation {first} to {now}"
        ));
        if own && now == first && r.meanwhile == Meanwhile::Nothing {
            sim.violation(format!(
                "round {i}: {label} lost its majority, and its group goes on"
            ));
        }
        let began = Instant::now();
        let key = self.keys_of(at).swap_remove(0);
        let mut read = false;
        while !read && began.elapsed() < SERVED_WITHIN && !sim.aborted() {
            let Some(n) = self.any_up() else { continue };
            let got = sim.get(&self.rt, client, COLL, &key, n);
            read = !matches!(got, Read::Failed(_));
        }
        if !(read || sim.aborted()) {
            sim.violation(format!(
                "round {i}: {label} takes writes, and answers no get within {SERVED_WITHIN:?}"
            ));
        }
        !sim.aborted()
    }

    /// An operator call's answer, `what` through Node `n`, logged where it differs from the
    /// `last`.
    fn said(
        &self,
        answer: &Result<(StatusCode, Value), String>,
        last: &mut String,
        what: &str,
        n: usize,
    ) -> Said {
        let (said, why) = match answer {
            Ok((StatusCode::OK, answer)) => {
                let why = match answer["from"].as_str() {
                    Some(from) => format!("200, {from}'s, through {}", answer["last_entry"]),
                    None => "200".into(),
                };
                (Said::Kept(answer.clone()), why)
            }
            Ok((StatusCode::CONFLICT, answer)) => {
                let why = answer["error"]["message"].as_str().unwrap_or_default();
                (Said::Told(told(why)), why.to_owned())
            }
            // No Leader, a Node that starts slowly, or one that joined and holds no Catalog yet.
            Ok((status, answer)) => (
                match *status {
                    StatusCode::SERVICE_UNAVAILABLE
                    | StatusCode::GATEWAY_TIMEOUT
                    | StatusCode::NOT_FOUND => Said::Nothing,
                    _ => Said::Told(Told::Unknown),
                },
                format!("{status} {}", answer["error"]["message"]),
            ),
            Err(why) => (Said::Nothing, why.clone()),
        };
        let text = format!("{what}: {why}");
        if text != *last {
            self.sim.line(format!("{text} (through n{n})"));
            *last = text;
        }
        said
    }

    /// The Node whose Replica of Shard `at` the call `what`, answered `answer`, keeps: no other
    /// left held an entry past its last as it was read before ([`Self::look`]), or it is a
    /// violation.
    fn furthest(&self, at: usize, answer: &Value, what: &str) -> Option<usize> {
        let from = answer["from"].as_str()?.parse().ok()?;
        let from = self.index(&from)?;
        let last = &answer["last_entry"];
        let last: Entry = (last["term"].as_u64()?, last["index"].as_u64()?);
        for ((n, a), snap) in &self.snaps {
            if *a == at && *n != from && snap.last > last {
                self.sim.violation(format!(
                    "{}: {what} keeps n{from}'s Replica, through entry {last:?}, where n{n}'s holds {:?}",
                    self.sim.name(self.identity(at)),
                    snap.last
                ));
            }
        }
        Some(from)
    }

    /// Shard `at`'s group started anew, as the Catalog's `s` says, its majority gone `since`: what
    /// it started from is kept for the round's judge.
    fn changed(&mut self, at: usize, s: &ShardRange, since: Duration) {
        let label = self.sim.name(self.identity(at));
        let (from, kind) = match s.started_from {
            Some(StartedFrom::Survivor { node }) => (self.index(&node), "recovery"),
            _ => (None, "reset"),
        };
        self.sim.count(kind, false);
        self.sim.count(kind, true);
        self.sim.line(format!(
            "{label} started anew under Shard incarnation {}, from {:?}",
            s.shard_incarnation, s.started_from
        ));
        let snaps = |keep: bool| {
            let of = self.snaps.iter().filter(move |((_, a), _)| *a == at);
            let of = of.filter(move |((n, _), _)| (Some(*n) == from) == keep);
            of.map(|((n, _), snap)| (*n, snap.ops.clone()))
        };
        let kept = snaps(true).next();
        if from.is_some() && kept.is_none() {
            self.sim.violation(format!(
                "{label} started anew from n{from:?}, which held no copy of it"
            ));
        }
        let others = snaps(false).collect();
        let change = Change {
            since,
            kept,
            others,
        };
        self.changes.insert(at, change);
    }

    /// `trouble` for round `i`, Shard `at`'s group to start anew on Node `on`: on a thread of its
    /// own, begun before the confirmed call is sent.
    fn trouble(
        &mut self,
        i: usize,
        trouble: Trouble,
        on: usize,
        at: usize,
    ) -> Option<JoinHandle<()>> {
        let sim = Arc::clone(&self.sim);
        // Another Node up that holds the Shard, or else any other.
        let is_up = |n: &usize| *n != on && sim.slots[*n].is_up();
        let holds = |n: &usize| self.snaps.contains_key(&(*n, at));
        let other = (0..sim.nodes)
            .find(|n| is_up(n) && holds(n))
            .or_else(|| (0..sim.nodes).find(is_up))?;
        let kind = match trouble {
            Trouble::Nothing => return None,
            Trouble::CutPower("anew.voted") => "power cut at a start anew's vote",
            Trouble::CutPower(_) => "power cut at a start anew's entry",
            Trouble::Kill(..) => "Node down during a start anew",
            Trouble::VotersApart => "voters apart during a start anew",
            Trouble::CutOff => "Node cut off during a start anew",
            Trouble::Behind => "Node behind the Catalog during a start anew",
            Trouble::Lossy => "messages lost during a start anew",
        };
        sim.count(kind, false);
        sim.line(format!("round {i}: {trouble:?} on n{on}, other n{other}"));
        if let Trouble::CutPower(point) = trouble {
            if let Some(up) = lock(&sim.slots[on].up).as_ref() {
                up.fault.arm_crash_point(point);
            }
        }
        let hold = ms(3_000 + self.rng.below(3_000));
        Some(std::thread::spawn(move || {
            let cut = |pairs: Vec<(usize, usize)>| {
                for (from, to) in &pairs {
                    sim.add_cut(*from, *to);
                }
                std::thread::sleep(hold);
                for (from, to) in pairs {
                    sim.remove_cut(from, to);
                }
                sim.count(kind, true);
            };
            let others = |n: usize| (0..sim.nodes).filter(move |o| *o != n);
            let down_and_up = |down: Down| {
                if sim.take_down(on, down) {
                    std::thread::sleep(hold / 3);
                    if !sim.aborted() && up(&sim, on) {
                        sim.count(kind, true);
                    }
                }
            };
            match trouble {
                Trouble::Nothing => {}
                Trouble::CutPower(point) => {
                    let began = Instant::now();
                    let slot = &sim.slots[on];
                    while !slot.crashed() && began.elapsed() < INTERRUPT_WITHIN && !sim.aborted() {
                        std::thread::sleep(ms(10));
                    }
                    match slot.crashed() {
                        true => down_and_up(Down::PowerCut),
                        // Its call refused, or another Replica kept.
                        false => {
                            if let Some(up) = lock(&slot.up).as_ref() {
                                up.fault.arm_crash_point_at(point, u64::MAX);
                            }
                        }
                    }
                }
                Trouble::Kill(down, after) => {
                    std::thread::sleep(ms(after));
                    down_and_up(down);
                }
                Trouble::VotersApart => cut((0..sim.nodes)
                    .flat_map(|n| others(n).map(move |o| (n, o)))
                    .collect()),
                Trouble::CutOff => {
                    cut((others(other))
                        .flat_map(|o| [(o, other), (other, o)])
                        .collect());
                }
                Trouble::Behind => {
                    let met = || lock(&sim.fired).get(CROSSED).map_or(0, |(met, _)| *met);
                    let (behind, before) = (behind(&sim, other), met());
                    std::thread::sleep(hold * 2);
                    behind.store(false, Ordering::SeqCst);
                    if met() > before {
                        sim.count(kind, true);
                    }
                }
                Trouble::Lossy => {
                    sim.network.set_faults(Faults {
                        drop: 0.1,
                        max_delay: ms(100),
                    });
                    std::thread::sleep(hold);
                    sim.network.set_faults(Faults::default());
                    sim.count(kind, true);
                }
            }
        }))
    }

    // --- after it -----------------------------------------------------------------------------

    /// The Nodes gone in round `i` return with their data directory emptied, each a new Node that
    /// joins the cluster, and leave it as they were; but, where the round says so, the first, which
    /// returns alone with its data. What it sends arrives and it hears no other at first, so it
    /// runs its Replica of before on the Catalog of before, and asks the others for their votes. A
    /// drain begun is ended. Then the cluster has its five Nodes and voters back.
    fn replace(&mut self, i: usize, r: &Round, gone: &BTreeSet<usize>) -> bool {
        let sim = Arc::clone(&self.sim);
        let alone = gone.first().copied().filter(|_| r.alone);
        let returning = alone.map(|n| {
            self.restarted.remove(&n);
            let sim = Arc::clone(&sim);
            sim.line(format!(
                "round {i}: n{n} returns alone, with its data, no other heard"
            ));
            sim.count("Node back alone with its data", false);
            let others = (0..sim.nodes).filter(|o| *o != n).collect::<Vec<_>>();
            for o in &others {
                sim.add_cut(*o, n);
            }
            std::thread::spawn(move || {
                let up = up(&sim, n);
                std::thread::sleep(ALONE_FOR);
                for o in others {
                    sim.remove_cut(o, n);
                }
                sim.line(format!("round {i}: n{n} hears the others"));
                if up {
                    sim.count("Node back alone with its data", true);
                }
            })
        });
        let emptied: Vec<usize> = gone.iter().copied().filter(|n| Some(*n) != alone).collect();
        // Each draining before a new one joins, so no group places a Replica there again; and each
        // new one there before they leave, or a group may have no Node to replace theirs by.
        for n in &emptied {
            let drain = format!("/cluster/nodes/{}/drain", self.id(*n));
            if !self.admin_until(("POST", &drain, json!({})), CATALOG_WITHIN) {
                return false;
            }
        }
        for n in &emptied {
            let joins = self.spare;
            self.spare += 1;
            sim.line(format!("round {i}: n{n} returns emptied, as n{joins}"));
            sim.count("Node back emptied", false);
            if !self.up(joins) || !self.join(joins) {
                return false;
            }
            sim.count("Node back emptied", true);
        }
        for n in &emptied {
            let node = format!("/cluster/nodes/{}", self.id(*n));
            if !self.admin_until(("DELETE", &node, Value::Null), DRAIN_WITHIN) {
                return false;
            }
            sim.line(format!("round {i}: n{n} left the cluster"));
        }
        if let Some(returning) = returning {
            if let Err(why) = join_within(returning, OPEN_WITHIN + ALONE_FOR * 2) {
                sim.fatal(format!("the return of n{alone:?} {why}"));
                return false;
            }
        }
        let catalog = |n: usize| sim.slots[n].coordinator().map(|(c, _)| c.catalog());
        if let Some(catalog) = self.any_up().and_then(catalog) {
            // One that left, a Node may still list.
            let left: Vec<Uuid> = emptied.iter().map(|n| self.id(*n)).collect();
            for (id, node) in catalog.nodes.iter().filter(|(id, _)| !left.contains(id)) {
                if node.state == thoth_server::catalog::NodeState::Draining {
                    let path = format!("/cluster/nodes/{id}/drain");
                    let active = ("POST", path.as_str(), json!({ "draining": false }));
                    if !self.admin_until(active, CATALOG_WITHIN) {
                        return false;
                    }
                }
            }
        }
        let began = Instant::now();
        loop {
            let voters = self.any_up().and_then(catalog).map(|c| {
                let voting = c.nodes.values().filter(|n| n.voter).count();
                (c.nodes.len(), voting)
            });
            if voters == Some((CLUSTER, CLUSTER)) {
                return true;
            }
            if began.elapsed() > CATALOG_WITHIN || sim.aborted() {
                sim.fatal(format!(
                    "round {i}: the cluster does not have its {CLUSTER} voters back within {CATALOG_WITHIN:?}: {voters:?}"
                ));
                return false;
            }
            std::thread::sleep(ms(100));
        }
    }

    /// Node `n` joins the cluster through a Node up.
    fn join(&mut self, n: usize) -> bool {
        let began = Instant::now();
        while !self.sim.aborted() {
            let through = self.sim.up_from(0, Some(n));
            let joining = self.sim.slots[n].coordinator();
            let (Some(through), Some((c, _))) = (through, joining) else {
                return false;
            };
            let address = self.sim.slots[through].addr.clone();
            let why = match self.rt.block_on(c.join(address)) {
                Ok(()) => return true,
                Err(e) => format!("{e:?}"),
            };
            if began.elapsed() > CATALOG_WITHIN {
                self.sim.fatal(format!(
                    "n{n} did not join within {CATALOG_WITHIN:?}: {why}"
                ));
            }
            std::thread::sleep(ms(200));
        }
        false
    }

    /// Each Shard has every Replica its Collection asks, each definition declared is active, and
    /// the clients pause: none if not in time.
    fn settle(&mut self, i: usize, r: &Round) -> Option<Pause> {
        let sim = Arc::clone(&self.sim);
        let (id, began) = (lock(&sim.held)[COLL.0].collection.id, Instant::now());
        for at in 0..SHARDS {
            loop {
                self.restart_behind(i);
                match sim.settled_of(id, at) {
                    Ok(_) => break,
                    Err(why) if began.elapsed() > MOVE_WITHIN => {
                        sim.fatal(format!(
                            "round {i}: {} does not have its Replicas back within {MOVE_WITHIN:?}: {why}",
                            sim.name(self.identity(at))
                        ));
                        return None;
                    }
                    Err(_) if sim.aborted() => return None,
                    Err(_) => std::thread::sleep(ms(100)),
                }
            }
        }
        sim.line(format!(
            "round {i}: each Shard has its Replicas back after {:?}",
            began.elapsed()
        ));
        let active = |c: &Collection| {
            let declared = c.definitions(&c.declared_ids().unwrap_or_default());
            declared.iter().all(|d| c.active.contains(d))
        };
        while !self.collection().is_some_and(|c| active(&c)) {
            self.restart_behind(i);
            if began.elapsed() > MOVE_WITHIN || sim.aborted() {
                sim.fatal(format!(
                    "round {i} ({:?}): a definition is not active {MOVE_WITHIN:?} after it",
                    r.meanwhile
                ));
                return None;
            }
            std::thread::sleep(ms(100));
        }
        sim.read_held_again();
        Pause::begin(&sim)
    }

    /// The Nodes up that are not ready, and the Shards each has not open.
    fn not_open(&self) -> Vec<(usize, Vec<NotOpen>)> {
        let up = (0..self.sim.nodes).filter_map(|n| Some((n, self.sim.slots[n].coordinator()?.0)));
        let not_open = up.map(|(n, c)| (n, c.not_open()));
        not_open.filter(|(_, shards)| !shards.is_empty()).collect()
    }

    /// Restarts each Node not ready for [`DICTIONARY_AHEAD`] alone, once it holds the Catalog the
    /// others do, so it hears a Leader; not ready for it again, the run fails.
    ///
    /// shortcut: a Node that started hearing no Catalog Leader goes back to its last Catalog
    /// snapshot, whose Collection may have fewer fields than its dictionary; it opens no Shard of
    /// it, and follows no later change, until it restarts. Lift once a restart keeps every Catalog
    /// change the Node committed (thoth-ng-5eyq.101)
    fn restart_behind(&mut self, i: usize) {
        let sim = Arc::clone(&self.sim);
        let version = |n: usize| Some(sim.slots[n].coordinator()?.0.catalog().version);
        let latest = (0..sim.nodes).filter_map(version).max();
        for (n, shards) in self.not_open() {
            if shards.iter().any(|s| s.cause != DICTIONARY_AHEAD) || version(n) < latest {
                continue;
            }
            if !self.restarted.insert(n) {
                sim.fatal(format!("n{n}, restarted, is not ready again: {shards:?}"));
                return;
            }
            sim.line(format!(
                "round {i}: the operator restarts n{n}, not ready since it started with no Catalog Leader (thoth-ng-5eyq.101): {shards:?}"
            ));
            sim.count(RESTARTED, false);
            if sim.take_down(n, Down::Planned) && self.up(n) {
                sim.count(RESTARTED, true);
            }
        }
    }

    /// The round judged, its clients paused and each Shard whole (the module's documentation).
    fn judge(&mut self, i: usize) {
        let sim = Arc::clone(&self.sim);
        let Some(collection) = self.collection() else {
            return sim.fatal("no Node up holds the Collection".to_owned());
        };
        let mut now: [BTreeMap<String, u64>; SHARDS] = Default::default();
        for (at, now) in now.iter_mut().enumerate() {
            let (identity, s) = (collection.identity(at), &collection.shards[at]);
            let label = sim.name(identity);
            let began = Instant::now();
            let replicas = loop {
                self.restart_behind(i);
                let not_open = self.not_open();
                let rs = replicas_of(&sim, identity);
                let of = |r: &Arc<Replica>| r.raft().metrics().borrow_watched().clone();
                let metrics: Vec<_> = rs.iter().map(|(_, r)| of(r)).collect();
                let applied: BTreeSet<_> = metrics.iter().map(|m| m.last_applied).collect();
                // Nothing left to commit that a later round would find.
                let mut logs = metrics.iter();
                let whole = logs.all(|m| m.last_log_index == m.last_applied.map(|l| l.index))
                    && rs.iter().all(|(_, r)| r.shard().is_some());
                let whole = whole && not_open.is_empty();
                if rs.len() == s.replicas().len() && applied.len() == 1 && whole {
                    break rs;
                }
                if began.elapsed() > SETTLE_WITHIN || sim.aborted() {
                    return sim.fatal(format!(
                        "round {i}: {label}'s Replicas do not agree, each Node ready, within {SETTLE_WITHIN:?}: {applied:?}; not open: {not_open:?}"
                    ));
                }
                std::thread::sleep(ms(50));
            };
            for (n, r) in &replicas {
                if r.shard_incarnation() != s.shard_incarnation {
                    sim.violation(format!(
                        "round {i}: {label}'s Replica on n{n} runs under Shard incarnation {}, the Catalog's {}",
                        r.shard_incarnation(),
                        s.shard_incarnation
                    ));
                }
            }
            let shard = replicas[0].1.shard().expect("seen above");
            let mut history = lock(&sim.history);
            for w in history.writes.iter_mut() {
                if collection.shard_of(w.key.as_bytes()) != at {
                    continue;
                }
                let record = shard.op_id_record(w.op_id.as_bytes());
                let seq = record.ok().flatten().map(|(ack, _)| ack.first_seq + 1);
                w.committed = seq.map(|seq| (s.shard_id, seq));
                now.extend(seq.map(|seq| (w.op_id.clone(), seq)));
            }
        }
        let changes = std::mem::take(&mut self.changes);
        let mut found = Vec::new();
        {
            let history = lock(&sim.history);
            for (at, now) in now.iter().enumerate() {
                let (before, change) = (&self.committed[at], changes.get(&at));
                let label = sim.name(collection.identity(at));
                let gets = history.gets[self.judged.1..].iter();
                let gets: Vec<&Get> = gets.filter(|g| g.shard == at).collect();
                // A write judged gone in an earlier round, or never taken, is so for good.
                let (gone, writes): (Vec<_>, Vec<_>) = (history.writes.iter().enumerate())
                    .filter(|(_, w)| collection.shard_of(w.key.as_bytes()) == at)
                    .partition(|(n, w)| *n < self.judged.0 && !before.contains_key(&w.op_id));
                let back = gone.iter().filter(|(_, w)| now.contains_key(&w.op_id));
                found.extend(back.map(|(_, w)| {
                    let was = "a write gone as an earlier round was judged is there";
                    format!("round {i}: {label}: {was}: {}", w.describe())
                }));
                let writes: Vec<&Write> = writes.into_iter().map(|(_, w)| w).collect();
                let judged = judge_writes(&writes, before, change, now);
                if let Some(c) = change {
                    sim.line(format!(
                        "round {i}: {label} started anew with {:?} writes; {} acknowledged ones lost with the Replicas that alone held them",
                        c.kept.as_ref().map(|(_, held)| held.len()),
                        judged.lost
                    ));
                    if judged.lost > 0 {
                        sim.count("acknowledged writes lost by design", false);
                        sim.count("acknowledged writes lost by design", true);
                    }
                }
                let reads = judge_reads(&gets, &writes, before, change, now);
                found.extend(
                    (judged.violations.into_iter().chain(reads))
                        .map(|v| format!("round {i}: {label}: {v}")),
                );
            }
            self.judged = (history.writes.len(), history.gets.len());
        }
        for found in found {
            sim.violation(found);
        }
        compare_incarnation(&sim, COLL.0, COLL.1, &collection);
        self.committed = now;
        self.snaps.clear();
        sim.count("round judged", false);
        sim.count("round judged", true);
    }
}

/// What an operator's call was answered.
enum Said {
    /// 200: what it keeps, or resets.
    Kept(Value),
    Told(Told),
    /// No answer, or none that says: asked again.
    Nothing,
}

/// The clients stopped between two operations, until it ends.
struct Pause(Arc<Sim>);

impl Pause {
    fn begin(sim: &Arc<Sim>) -> Option<Self> {
        let mut held = lock(&sim.held);
        held[COLL.0].paused = true;
        let began = Instant::now();
        while held[COLL.0].in_flight > 0 {
            if began.elapsed() > ANSWER_WITHIN * 2 {
                drop(held);
                sim.fatal("the clients' operations did not end".to_owned());
                return None;
            }
            held = (sim.drained.wait_timeout(held, ms(100)).unwrap()).0;
        }
        Some(Self(Arc::clone(sim)))
    }

    fn end(self) {
        lock(&self.0.held)[COLL.0].paused = false;
    }
}

/// The last entry and the writes, by Op id, of the Replication WAL of the Shard directory `dir`,
/// read from a copy of its files; none without one.
fn logged(dir: &Path) -> Option<(Option<Entry>, BTreeSet<String>)> {
    let rt = tokio::runtime::Builder::new_current_thread().build().ok()?;
    // A segment sealed or purged as the files are copied: copied again.
    (0..20).find_map(|_| {
        let copy = tempfile::tempdir().ok()?;
        for file in std::fs::read_dir(dir.join("wal")).ok()?.flatten() {
            std::fs::copy(file.path(), copy.path().join(file.file_name())).ok()?;
        }
        let fs = Arc::new(thoth_engine::fs::RealFs);
        let wal = LogStore::<Types>::open(fs, copy.path(), &Syncer::blocking(), SEGMENT_BYTES);
        let mut wal = wal.ok()?;
        rt.block_on(async {
            let last = wal.get_log_state().await.ok()?.last_log_id;
            let entries = wal.try_get_log_entries(0..).await.ok()?;
            let ops = entries.into_iter().filter_map(|e| match e.payload {
                EntryPayload::Normal(p) => String::from_utf8(p.op_id).ok(),
                _ => None,
            });
            let last = last.as_ref().map(entry_id);
            Some((last.map(|e| (e.primary_term, e.index)), ops.collect()))
        })
    })
}

trait CollectionUuid {
    fn collection_uuid(&self) -> String;
}

impl CollectionUuid for ShardIdentity {
    fn collection_uuid(&self) -> String {
        Uuid::from_u128(self.collection_id).to_string()
    }
}

// ---------------------------------------------------------------------------------------------
// The judges.

/// What became of a Shard's writes in a round.
#[derive(Debug, Default)]
struct Judged {
    violations: Vec<String>,
    /// The writes acknowledged that went with the Replicas lost, which alone held them.
    lost: usize,
}

/// What became of `writes`, a Shard's, in a round it began with those of `before` committed, by Op
/// id with their Seqs, and ended with those of `now`; `change`, its group started anew in it. With
/// none, every write committed or acknowledged is there still. With one, every write the Replica
/// kept held is, and every one acknowledged of a request sent since the majority was gone; one
/// acknowledged earlier is missing only if no Replica left held it. After a reset none is there
/// whose every request had ended by then. And a write is at the one Seq it was acknowledged at, but
/// one the Replica kept held from an earlier request than the one the Replicas lost acknowledged.
fn judge_writes(
    writes: &[&Write],
    before: &BTreeMap<String, u64>,
    change: Option<&Change>,
    now: &BTreeMap<String, u64>,
) -> Judged {
    let mut judged = Judged::default();
    for w in writes {
        let (op, seq) = (&w.op_id, now.get(&w.op_id));
        let acked = w.attempts.iter().find_map(|a| match a.outcome {
            Outcome::Acked { seq, .. } => Some((seq, a.sent)),
            _ => None,
        });
        let at = acked.map(|(seq, _)| seq).or(before.get(op).copied());
        let kept = change.and_then(|c| c.kept.as_ref());
        let held = kept.filter(|(_, held)| held.contains(op));
        // Sent twice: the Replica kept held it as it was first proposed, not committed there, and
        // the ones lost committed it as it was sent again.
        let lost = |c: &Change| acked.is_some_and(|(_, sent)| sent < c.since);
        let twice = held.is_some() && w.attempts.len() > 1 && change.is_some_and(lost);
        let twice = twice && !before.contains_key(op);
        if let (Some(seq), Some(at)) = (seq, at) {
            if *seq != at && !twice {
                let text = format!("a write is at Seq {seq}, not {at}: {}", w.describe());
                judged.violations.push(text);
            }
        }
        let Some(c) = change else {
            if seq.is_none() && at.is_some() {
                let text = format!("a write is gone, no majority lost: {}", w.describe());
                judged.violations.push(text);
            }
            continue;
        };
        let since = acked.is_some_and(|(_, sent)| sent >= c.since);
        let others = c.others.iter().filter(|(_, held)| held.contains(op));
        let others: Vec<usize> = others.map(|(n, _)| *n).collect();
        // Every request of it was answered, or given up, before the majority was gone.
        let ended = w.attempts.iter().all(|a| a.answered <= c.since);
        let why = match (seq, held) {
            (None, Some((n, _))) => format!("n{n}'s Replica, kept, held a write that is gone"),
            (None, None) if since => {
                "a write acknowledged since the majority was gone is gone".into()
            }
            (None, None) if at.is_some() && !others.is_empty() => {
                format!("a write acknowledged is gone, which n{others:?} held")
            }
            (None, None) => {
                judged.lost += at.is_some() as usize;
                continue;
            }
            (Some(_), None) if ended && c.kept.is_none() => "a write of before is there".into(),
            (Some(_), None) if ended => "a write the Replica kept did not hold is there".into(),
            _ => continue,
        };
        judged.violations.push(format!("{why}: {}", w.describe()));
    }
    judged
}

/// A write as a get may read it: at `seq` if known, there since `since` for sure, if ever.
struct Readable<'a> {
    write: &'a Write,
    seq: Option<u64>,
    since: Option<Duration>,
}

/// What `gets`, a Shard's in a round, read that its writes do not allow, the rest as for
/// [`judge_writes`]. A get answered before the majority was gone is of the history of before,
/// where a write never acknowledged may have committed at a Seq nothing tells any more; one sent
/// since, of the group started anew, which holds what the Replica kept did, then what it took. One
/// under way as it went may be of either. In a history a get reads at or past every write of its
/// key that was there for sure as it was sent, and what its client last read.
fn judge_reads(
    gets: &[&Get],
    writes: &[&Write],
    before: &BTreeMap<String, u64>,
    change: Option<&Change>,
    now: &BTreeMap<String, u64>,
) -> Vec<String> {
    let acked = |w: &Write| w.acked().map(|(_, seq, at)| (seq, at));
    let old = |w: &&Write| {
        let known = match (before.get(&w.op_id), acked(w)) {
            (Some(seq), _) => (Some(*seq), Some(Duration::ZERO)),
            (None, Some((seq, at))) => (Some(seq), Some(at)),
            (None, None) if change.is_none() => match now.get(&w.op_id) {
                Some(seq) => (Some(*seq), None),
                None => return None,
            },
            (None, None) => (None, None),
        };
        Some((known.0, known.1))
    };
    let new = |w: &&Write| {
        let seq = *now.get(&w.op_id)?;
        let kept = change.and_then(|c| c.kept.as_ref());
        let since = match kept.is_some_and(|(_, held)| held.contains(&w.op_id)) {
            true => Some(Duration::ZERO),
            false => acked(w).map(|(_, at)| at),
        };
        Some((Some(seq), since))
    };
    type Reads<'a> = HashMap<&'a str, Vec<Readable<'a>>>;
    let mut histories: [Reads; 2] = Default::default();
    for write in writes.iter().filter(|w| w.taken()) {
        for (history, known) in histories.iter_mut().zip([old(write), new(write)]) {
            if let Some((seq, since)) = known {
                let of = history.entry(write.key.as_str()).or_default();
                of.push(Readable { write, seq, since });
            }
        }
    }
    let mut last: HashMap<(usize, &str, usize), u64> = HashMap::new();
    let mut violations = Vec::new();
    for g in gets.iter().filter(|g| !matches!(g.read, Read::Failed(_))) {
        let of = match change {
            None => vec![0],
            Some(c) if g.answered <= c.since => vec![0],
            Some(c) if g.sent >= c.since => vec![1],
            Some(_) => vec![0, 1],
        };
        let mut whys = Vec::new();
        for k in &of {
            let client = (g.client, g.key.as_str(), *k);
            let none = Vec::new();
            let writes = histories[*k].get(g.key.as_str()).unwrap_or(&none);
            let read = last.get(&client).copied().unwrap_or(0);
            match read_allowed(g, writes, read) {
                Ok(seq) => {
                    last.insert(client, seq);
                    whys.clear();
                    break;
                }
                Err(why) => whys.push(why),
            }
        }
        if let Some(why) = whys.first() {
            let of = ["before the loss", "since it"][*of.last().unwrap()];
            violations.push(format!("a get, {of}, read {why}: {}", g.describe()));
        }
    }
    violations
}

/// The Seq get `g` read as of, its key's `writes` in one history and what its client `read` last;
/// or why they do not allow it.
fn read_allowed(g: &Get, writes: &[Readable], read: u64) -> Result<u64, String> {
    let sure = writes
        .iter()
        .filter(|w| w.since.is_some_and(|at| at < g.sent));
    let floor = sure.filter_map(|w| w.seq).max().unwrap_or(0).max(read);
    let sent = |w: &&Readable| w.write.sent() <= g.answered;
    match &g.read {
        Read::Doc { seq, fields, .. } => {
            let of = writes.iter().filter(sent);
            let put = of.filter(|w| w.write.fields.as_ref() == Some(fields));
            match put.into_iter().find(|w| w.seq.is_none_or(|s| s == *seq)) {
                None => Err(format!("what no write of its history put at Seq {seq}")),
                Some(_) if *seq < floor => Err(format!("Seq {seq}, behind Seq {floor}")),
                Some(_) => Ok(*seq),
            }
        }
        Read::Absent => {
            let at_floor = writes.iter().find(|w| w.seq == Some(floor));
            let mut deletes = writes.iter().filter(sent);
            let delete =
                deletes.find(|w| w.write.fields.is_none() && w.seq.is_none_or(|seq| seq > floor));
            match at_floor.is_none_or(|w| w.write.fields.is_none()) || delete.is_some() {
                true => Ok(floor),
                false => Err(format!("nothing, no delete at or past Seq {floor}")),
            }
        }
        Read::Failed(_) => Ok(read),
    }
}

/// Starts Node `n` on what its disk holds, its answers watched ([`watch`]).
fn up(sim: &Arc<Sim>, n: usize) -> bool {
    let up = sim.bring_up(n, None);
    watch(sim, n);
    up
}

/// The Catalog's messages of its Leader.
#[derive(serde::Deserialize)]
enum FromLeader {
    Append(IgnoredAny),
    Snapshot(IgnoredAny),
}

/// Has Node `n` get no change of the Catalog while what it returns says so.
fn behind(sim: &Sim, n: usize) -> Arc<AtomicBool> {
    let behind = Arc::new(AtomicBool::new(true));
    let holds = Arc::clone(&behind);
    sim.network.wrap(&sim.slots[n].addr, move |handler| {
        Arc::new(move |request: Vec<u8>| {
            let holds = holds.load(Ordering::SeqCst);
            match holds && ciborium::from_reader::<FromLeader, _>(&request[..]).is_ok() {
                true => Box::pin(std::future::pending()),
                false => handler(request),
            }
        })
    });
    behind
}

/// What a message of a Replication group says of whom it is for (`groups::GroupCall`).
#[derive(serde::Deserialize)]
enum GroupCall {
    ShardGroup {
        shard: ShardIdentity,
        #[serde(default)]
        shard_incarnation: u64,
    },
}

/// Has Node `n`, just started, report as a violation each message of a Replication group that its
/// Replica answers, sent under another Shard incarnation than the one it runs under, before the
/// message as after it (INVARIANTS.md RS12).
fn watch(sim: &Arc<Sim>, n: usize) {
    let Some((coordinator, _)) = sim.slots[n].coordinator() else {
        return;
    };
    let (node, seen) = (Arc::downgrade(&coordinator), Arc::downgrade(sim));
    sim.network.wrap(&sim.slots[n].addr, move |handler| {
        Arc::new(move |request: Vec<u8>| {
            let Ok(GroupCall::ShardGroup {
                shard,
                shard_incarnation: under,
            }) = ciborium::from_reader(&request[..])
            else {
                return handler(request);
            };
            let (node, seen) = (node.clone(), seen.clone());
            let runs = move || {
                let running = node.upgrade()?.groups().running_replicas();
                let (_, r) = running.into_iter().find(|(i, _)| *i == shard)?;
                Some(r.shard_incarnation())
            };
            let before = runs();
            let answer = handler(request);
            Box::pin(async move {
                let answer = answer.await;
                let held = before.filter(|held| *held != under && runs() == before);
                if let Some((held, sim)) = held.zip(seen.upgrade()) {
                    let said = ciborium::from_reader::<Result<IgnoredAny, String>, _>(&answer[..]);
                    sim.count(CROSSED, false);
                    match said {
                        Ok(Ok(_)) => sim.violation_once(
                            format!("answers {n} {under} {held}"),
                            format!("n{n}'s Replica of {}, under Shard incarnation {held}, answers a message sent under {under}", sim.name(shard)),
                        ),
                        _ => sim.count(CROSSED, true),
                    }
                }
                answer
            })
        })
    });
}

// ---------------------------------------------------------------------------------------------
// The run.

/// Client `me`: puts, deletes and gets through random Nodes until the run stops.
fn client(sim: &Arc<Sim>, me: usize) {
    let mut rng = Rng::new(stream(sim.seed, 7_100 + me as u64));
    let (rt, mut n) = (client_runtime(), 0);
    while !sim.stop.load(Ordering::SeqCst) {
        let (op, key) = (rng.below(100), format!("k{}", rng.below(KEYS)));
        let (first, second) = (rng.below(sim.nodes as u64), rng.below(sim.nodes as u64));
        std::thread::sleep(ms(20 + rng.below(100)));
        n += 1;
        if sim.begin_op(COLL.0, true).is_none() {
            continue;
        }
        if let Some(node) = sim.up_from(first as usize, None) {
            let op_id = format!("c{me}-{n}");
            let fields = json!({ "title": format!("red {op_id}"), "year": n });
            let nodes = (node, second as usize);
            match op {
                0..45 => {
                    sim.write(&rt, me, COLL, &key, op_id, Some(fields), nodes);
                }
                45..60 => {
                    sim.write(&rt, me, COLL, &key, op_id, None, nodes);
                }
                _ => {
                    sim.get(&rt, me, COLL, &key, node);
                }
            }
        }
        sim.end_op(COLL.0);
    }
}

fn run_seed(seed: u64, running: &Running) -> Report {
    let cluster = cluster(seed, CLUSTER, SPARES);
    let held = created(&cluster.ups[0], NAMES[COLL.0]);
    let sim = Arc::new(sim_of(seed, cluster, vec![held]));
    sim.named(COLL.0, COLL.1, &lock(&sim.held)[COLL.0].collection.clone());
    *lock(running) = Some(Arc::clone(&sim));
    for n in 0..sim.nodes {
        match n < CLUSTER {
            true => watch(&sim, n),
            // Started once, so each has its id.
            false => drop(sim.take_down(n, Down::Crash)),
        }
    }
    let rounds = rounds(seed);
    for (i, r) in rounds.iter().enumerate() {
        sim.line(format!("  plan {i}: {r:?}"));
    }
    let sampler = {
        let s = Arc::clone(&sim);
        std::thread::spawn(move || s.sample())
    };
    let engines = {
        let s = Arc::clone(&sim);
        std::thread::spawn(move || s.sample_engines())
    };
    let clients: Vec<JoinHandle<()>> = (0..WRITERS)
        .map(|me| {
            let s = Arc::clone(&sim);
            std::thread::spawn(move || client(&s, me))
        })
        .collect();
    let mut run = Run {
        sim: Arc::clone(&sim),
        rt: client_runtime(),
        rng: Rng::new(stream(seed, 7_050)),
        committed: Default::default(),
        snaps: HashMap::new(),
        changes: BTreeMap::new(),
        spare: CLUSTER,
        judged: (0, 0),
        restarted: BTreeSet::new(),
    };
    for (i, r) in rounds.iter().enumerate() {
        run.round(i, r);
        if sim.aborted() || !lock(&sim.violations).is_empty() {
            break;
        }
    }
    sim.stop.store(true, Ordering::SeqCst);
    for (me, client) in clients.into_iter().enumerate() {
        if let Err(why) = join_within(client, ANSWER_WITHIN * 2 + Duration::from_secs(10)) {
            sim.fatal(format!("client {me}'s last turn {why}"));
        }
    }
    sim.done.store(true, Ordering::SeqCst);
    for sampler in [sampler, engines] {
        if let Err(why) = join_within(sampler, Duration::from_secs(10)) {
            sim.violation(format!("a sampler {why}"));
        }
    }
    drop(run);
    lock(running).take();
    let mut report = report(&sim, 0);
    let replay = "--test cluster_simulation majority_loss --";
    report.text = (report.text).replace("--test cluster_simulation --", replay);
    report
}

/// The loss of a majority over `THOTH_CLUSTER_SIM_LOSS_SEEDS` seeds, by default one for each of the
/// `THOTH_CLUSTER_SIM_THREADS` threads (1), so that a run takes as long as one seed; from
/// `THOTH_CLUSTER_SIM_FIRST_SEED`, or the one seed `THOTH_CLUSTER_SIM_SEED`.
#[test]
fn a_shard_that_lost_its_majority_for_good_is_brought_back_losing_only_what_no_replica_left_held() {
    let seeds = seeds("THOTH_CLUSTER_SIM_LOSS_SEEDS", threads() as u64);
    run_seeds("majority-loss", seeds, run_seed, false);
}

/// Four seeds in a row try every trouble, every change under way, a recovery and a reset; and forty
/// every way a majority goes, every pair of Replicas left behind, a Replica lost between the dry
/// run and the confirmed call, and a Node back alone.
#[test]
fn a_few_seeds_plan_every_trouble_of_a_start_anew() {
    for first in 1..=40 {
        let plans: Vec<Round> = (first..first + 4).flat_map(rounds).collect();
        let troubles: BTreeSet<String> = (plans.iter())
            .map(|r| match r.trouble {
                Trouble::Kill(..) => "Kill".into(),
                t => format!("{t:?}"),
            })
            .collect();
        assert_eq!(troubles.len(), 8, "{troubles:?}");
        assert!(plans.iter().any(|r| r.reset) && plans.iter().any(|r| !r.reset));
        assert!(plans.iter().any(|r| r.meanwhile == Meanwhile::Alter));
    }
    let plans: Vec<Round> = (1..=40).flat_map(rounds).collect();
    let all = |of: &dyn Fn(&Round) -> String| plans.iter().map(of).collect::<BTreeSet<_>>().len();
    assert_eq!(all(&|r| format!("{:?} {}", r.gone, r.reset)), 6);
    assert_eq!(all(&|r| format!("{:?}", r.away)), 4);
    assert_eq!(all(&|r| format!("{} {}", r.between, r.alone)), 4);
    let moved = |r: &Round| matches!(r.meanwhile, Meanwhile::Move(_));
    let drained = |r: &Round| matches!(r.meanwhile, Meanwhile::Drain(_));
    assert!(plans.iter().any(moved) && plans.iter().any(drained));
}
