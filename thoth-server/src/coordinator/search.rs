//! Search, query then fetch (design section 9.3): each Shard's clause lists through one view
//! per Shard, merged per clause by native score, fused once, then only the page's hits fetched
//! through the same views. A Shard searched as one on another Node keeps no view past the
//! clauses: its rerank, rescore and fetch name DocKeys, each on a new view, and a candidate
//! that died in between is read all the same (clustering design section 6.2). Pages are stateless: each
//! reruns the ranking for `top_k` and its token holds the position reached and a fingerprint of
//! the request. The empty search (no clause, no filter) draws a random set from each Shard
//! instead, from a seed the token keeps. Through the transport (`shard_service`), each round is
//! one call to each Node naming the Shards it answers for, and the rounds after the clauses go by
//! DocKey. A replicated Shard is searched on any of its Replicas, held to its Freshness bound
//! (replication design section 6; INVARIANTS.md RS9), and a page's token names the Replica that
//! answered each, for the next page to go back to while it answers.
use super::route::{answered_by, locate, Route};
use super::{lock, ApiError, Coordinator, Held, MAX_SEARCHES_IN_FLIGHT, SEARCHES_IN_FLIGHT};
use crate::catalog::{Catalog, Collection, Level, Metric, Timing};
use crate::codec::{rows, values, Codec, Document, VectorIn};
use crate::filter::FilterIn;
use crate::host::ShardHost;
use crate::shard_ops::{self, Clauses};
use crate::shard_service::{FetchedPart, ShardClient};
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thoth_engine::config::TextIndexConfig;
use thoth_engine::hybrid::rrf;
use thoth_engine::log::{SearchView, ShardIdentity};
use thoth_engine::search::{
    ClauseLists, FieldBoost, Filter, Freshness, IndexDefinition, IndexKind, Rescore, SearchTimings,
    TextQuery,
};
use thoth_format::limits::MAX_VECTOR_ROWS;
use thoth_format::DocKey;
use uuid::Uuid;

/// A search request.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SearchRequest {
    pub text: Option<TextIn>,
    pub vector: Option<VectorClauseIn>,
    pub filter: Option<FilterIn>,
    pub top_k: usize,
    pub page_size: Option<usize>,
    /// Not part of the request's fingerprint.
    #[serde(skip_serializing)]
    pub pagination_token: Option<String>,
    /// The payload fields each hit carries: all when omitted.
    pub return_fields: Option<Vec<String>>,
    /// The vector fields each hit carries: none when omitted.
    pub return_vectors: Option<Vec<String>>,
    /// Left out of the fingerprint when absent, so a token issued before it existed holds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rescore: Option<RescoreIn>,
    /// Answers from the Shards that answer, labelled partial, where a Shard that does not would
    /// fail the search 503 (clustering design section 6.2). Left out of the fingerprint when
    /// false, so a token issued before it existed holds.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_partial: bool,
    /// Answers a replicated Shard none of whose Replicas may answer it fresh from a Replica's
    /// own view, stale, flagged `failover` (replication design section 6; INVARIANTS.md RS10),
    /// where it would fail the search 503 or, with `allow_partial`, be left out. Left out of the
    /// fingerprint when false, so a token issued before it existed holds.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_stale: bool,
}

/// The MaxSim rescore of the fused window: the best `window` candidates of the clauses,
/// rescored against `query_vectors`, rows of the multi-vector `field`.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RescoreIn {
    pub field: String,
    pub query_vectors: VectorIn,
    pub window: usize,
}

/// The text clause: `query` searched in `fields`, every text-indexed field when omitted.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TextIn {
    pub query: String,
    pub fields: Option<Vec<TextFieldIn>>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TextFieldIn {
    pub field: String,
    #[serde(default = "one")]
    pub boost: f64,
}

fn one() -> f64 {
    1.0
}

/// The vector clause: the nearest neighbours of `values` in `field`.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct VectorClauseIn {
    pub field: String,
    pub values: VectorIn,
    /// Lists probed, 1 to `vector.max_nprobe`, in place of the engine's width for
    /// `top_k`. Left out of the fingerprint when absent, so a token issued before it existed
    /// holds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nprobe: Option<u32>,
}

/// A page of a search's hits.
#[derive(Debug, Serialize)]
pub struct SearchResults {
    pub hits: Vec<SearchHit>,
    /// Present while hits remain before `top_k`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pagination_token: Option<String>,
    /// `bm25`, `rrf`, `unscored` or `maxsim`.
    pub score_kind: &'static str,
    pub incomplete: bool,
    /// Each Shard's that answered.
    pub freshness: Vec<ShardFreshness>,
    /// With `allow_partial`: whether a Shard did not answer, so its documents are not searched.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partial: Option<bool>,
    /// With `allow_partial`: the Shards that answered, of the Collection's.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coverage: Option<Coverage>,
    /// With `allow_stale`: each Shard answered stale, none when every one answered fresh.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failover: Option<Vec<Failover>>,
}

/// A replicated Shard answered stale, with `allow_stale` (INVARIANTS.md RS10): by `replica`,
/// through a view of its own that no Confirmation within the Freshness bound qualified, as none
/// of the Shard's Replicas could answer it fresh. `confirmation_age_ms` is the age of the
/// youngest Confirmation that view covers, however old, so the answer holds every write the
/// Primary Replica had committed when the Replica asked for it; null when it covers none since
/// the Replica's start. Its Seqs applied, indexed and made visible as `freshness` has them.
#[derive(Debug, Serialize)]
pub struct Failover {
    pub shard: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replica: Option<Uuid>,
    pub confirmation_age_ms: Option<u64>,
    pub applied_seq: u64,
    pub indexed_seq: u64,
    pub visibility_seq: u64,
}

/// The Shards a search answered from, of its Collection's. Not the documents they hold: no
/// Node knows the count of a Shard that did not answer.
#[derive(Debug, Serialize)]
pub struct Coverage {
    pub shards_answered: usize,
    pub shards_total: usize,
}

#[derive(Debug, Serialize)]
pub struct SearchHit {
    #[serde(flatten)]
    pub document: Document,
    pub score: f64,
}

/// What one Shard's part of a search covered (the engine's `Freshness`); for a replicated
/// Shard, the Replica that answered and the age of the Confirmation it answered under
/// (INVARIANTS.md RS9), none when it answered stale ([`Failover`]), its Seq applied as
/// `committed_seq`.
#[derive(Debug, Serialize)]
pub struct ShardFreshness {
    pub shard: u32,
    pub indexed_seq: u64,
    pub committed_seq: u64,
    pub visibility_seq: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replica: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub confirmation_age_ms: Option<u64>,
}

/// Where a page starts, for the request of `fingerprint`; `seed` is the empty search's;
/// `coverage` the Shards its ranking left out ([`coverage`]), written only when some were or
/// `copies` is; `copies` the Replica that answered each Shard, by position, for a replicated
/// Shard: the low 64 bits of its Node's id, 0 for none, written only when one is replicated.
/// Neither is in the fingerprint, so a token issued before them still pages.
#[derive(Debug, Clone, PartialEq)]
struct Token {
    fingerprint: u64,
    position: u32,
    seed: u64,
    coverage: u64,
    copies: Vec<u64>,
}

/// The Shards' Replicas a token names at most: as many Shards as a Collection may hold, and more.
const TOKEN_COPIES: usize = 1024;

impl Token {
    fn encode(&self) -> String {
        let mut token = format!(
            "{:016x}{:08x}{:016x}",
            self.fingerprint, self.position, self.seed
        );
        if self.coverage != 0 || !self.copies.is_empty() {
            token += &format!("{:016x}", self.coverage);
        }
        for copy in &self.copies {
            token += &format!("{copy:016x}");
        }
        token
    }

    fn decode(text: &str) -> Option<Self> {
        let copies = text.len().checked_sub(56).map(|n| (n / 16, n % 16));
        let sized = text.len() == 40 || copies.is_some_and(|(n, r)| r == 0 && n <= TOKEN_COPIES);
        if !sized || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        let at = |from: usize| u64::from_str_radix(&text[from..from + 16], 16).ok();
        Some(Self {
            fingerprint: at(0)?,
            position: u32::from_str_radix(&text[16..24], 16).ok()?,
            seed: at(24)?,
            coverage: match text.len() {
                40 => 0,
                _ => at(40)?,
            },
            copies: (56..text.len())
                .step_by(16)
                .map(at)
                .collect::<Option<_>>()?,
        })
    }
}

/// How long a search waits for a Shard none of whose Replicas answers, this Node's groups
/// configured `raft` (`Groups::config`), the other Nodes' running the timings `reported`
/// (`Catalog::heartbeats_in_use`), probes asked every `probe`: an ordinary failover, the former
/// Primary Replica's lease and an election timeout, the longest election timeout each, of
/// whichever Node's group it is, 4 heartbeats at one value (7.5 measured,
/// docs/performance/replication-measures.md section 9), then the new Primary Replica's
/// Confirmation, up to a probe interval and the heartbeat its Read barrier rides; and one
/// heartbeat and one probe interval more, for a split vote or a loaded machine: 12 s at the
/// defaults. So a Shard that lost its majority is answered 503 well before the deadline, and one
/// that elects is answered fresh (thoth-ng-5eyq.56).
fn failover<'a>(
    raft: &openraft::Config,
    reported: impl IntoIterator<Item = &'a Timing>,
    probe: Duration,
) -> Duration {
    let (mut heartbeat, mut election) = (raft.heartbeat_interval, raft.election_timeout_max);
    for t in reported {
        heartbeat = heartbeat.max(t.heartbeat_ms);
        // `groups::beat`'s longest election timeout, 4 times the value.
        election = election.max(t.election_ms.saturating_mul(4));
    }
    (Duration::from_millis(election) + Duration::from_millis(heartbeat) + probe) * 2
}

/// The Shards a partial search left out, by position, as its token records them: 0 for none.
fn coverage(missing: &BTreeSet<usize>) -> u64 {
    if missing.is_empty() {
        return 0;
    }
    let mut hasher = blake3::Hasher::new();
    for at in missing {
        hasher.update(&(*at as u64).to_le_bytes());
    }
    u64::from_le_bytes(
        hasher.finalize().as_bytes()[..8]
            .try_into()
            .expect("8 bytes"),
    )
}

/// `answer`, or, for a search with `allow_partial` (`out` set), none once `ats` are added to
/// `out` when it says they did not answer: unavailable or failed. A replicated Shard's Replica
/// not eligible for the search, or failing it for a reason of its own, is passed over for another
/// ([`Coordinator::search`], [`Coordinator::unrouted`]).
fn kept<T>(
    out: &mut Option<&mut BTreeSet<usize>>,
    ats: &[usize],
    answer: Result<T, ApiError>,
) -> Result<Option<T>, ApiError> {
    match (answer, out) {
        (Err(ApiError::ShardUnavailable | ApiError::ShardFailed(_)), Some(out)) => {
            out.extend(ats);
            Ok(None)
        }
        (answer, _) => answer.map(Some),
    }
}

/// A search's codec, request, clauses and token, and the bounds of its clauses round and of the
/// rounds after it.
type Search<'a> = (
    &'a Arc<Codec>,
    &'a SearchRequest,
    &'a Clauses,
    &'a Token,
    (Instant, Instant),
);

/// How a search asks the Replicas of a replicated Shard one of which refused it.
#[derive(Default, Clone, Copy, PartialEq)]
enum Ask {
    #[default]
    Fresh,
    /// Those that refused as not fresh longer than a probe interval ago once more, each having
    /// refused since the search last paused.
    FreshAgain,
    /// With `allow_stale`, none having answered fresh: from then on.
    Stale,
}

/// How far a search is with a replicated Shard a Replica of which refused it.
#[derive(Default)]
pub(super) struct Asked {
    /// The Replicas that refused it since it last paused, or since it asks them stale: the next
    /// round goes to another ([`Coordinator::search_route`]).
    pub(super) refused: BTreeSet<Uuid>,
    ask: Ask,
}

/// Each Replica's last refusal of a search, by its Shard.
type Last = HashMap<(ShardIdentity, Uuid), ApiError>;

impl Asked {
    /// Whether none of `shard`'s Replicas `replicas` is left to ask, one having just refused: each
    /// refused, this search since it last paused or, asked fresh, another reading `vector` like it
    /// lately. This one's refusals are its own to count: those [`Groups::avoided`] last a probe
    /// interval, less than a Node powered off takes to fail a call, so the first were gone by the
    /// last and a search never knew that every one had refused (thoth-ng-5eyq.103: before, it
    /// answered 503 at the bound of its wait, `allow_stale` set). Asks some again otherwise: fresh,
    /// once, those that refused as not fresh, by `last`, so long ago that they may be by now; then
    /// stale, with `allow_stale`, all but those not reached a moment ago, by this search or
    /// another, which would hold it as long again.
    ///
    /// [`Groups::avoided`]: crate::groups::Groups::avoided
    fn none_left(
        &mut self,
        (shard, replicas): (ShardIdentity, &BTreeSet<Uuid>),
        (groups, vector): (&crate::groups::Groups, Option<u16>),
        last: &Last,
        allow_stale: bool,
    ) -> bool {
        let said = |r: &Uuid| last.get(&(shard, *r));
        let avoided = groups.avoided(shard, replicas, vector);
        let by_another = |r: &Uuid| self.ask != Ask::Stale && avoided.contains(r);
        if !(replicas.iter()).all(|r| self.refused.contains(r) || by_another(r)) {
            return false;
        }
        let old = |r: &Uuid| {
            matches!(said(r), Some(ApiError::NotEligible { .. })) && !avoided.contains(r)
        };
        match self.ask {
            Ask::Fresh if self.refused.iter().any(old) => {
                self.refused.retain(|r| !old(r));
                self.ask = Ask::FreshAgain;
                false
            }
            Ask::Fresh | Ask::FreshAgain if allow_stale => {
                let gone = groups.unreached(shard, replicas);
                let out = |r: &Uuid| match self.refused.contains(r) {
                    true => matches!(said(r), Some(ApiError::NotReached)),
                    false => gone.contains(r),
                };
                self.refused = replicas.iter().copied().filter(out).collect();
                self.ask = Ask::Stale;
                replicas.is_subset(&self.refused)
            }
            _ => true,
        }
    }

    /// The search paused: each Replica is asked again, stale if it was.
    fn paused(&mut self) {
        self.refused.clear();
        if self.ask == Ask::FreshAgain {
            self.ask = Ask::Fresh;
        }
    }
}

/// The replicated Shards, by position, a Replica of which refused a search.
pub(super) type AskedShards = BTreeMap<usize, Asked>;

/// Records in `asked` the refusals of a round, `refusing`: by position in `c`, each Shard refused and
/// the Node of the Replica that refused it, a Node not reached refusing every Shard asked there.
/// Returns those none of whose Replicas is left to ask ([`Asked::none_left`]); or, an error, the
/// answer at once where waiting does not mend one's refusals ([`unmended`]).
fn refused_by(
    asked: &mut AskedShards,
    (c, refusing): (&Collection, &BTreeMap<usize, Uuid>),
    of: (&crate::groups::Groups, Option<u16>),
    last: &Last,
    allow_stale: bool,
) -> Result<BTreeSet<usize>, ApiError> {
    let mut none_left = BTreeSet::new();
    for (&at, &from) in refusing {
        let (shard, replicas) = (c.identity(at), &c.shards[at].replicas());
        // Each Replica refused for a reason waiting does not mend: as a Shard of one copy, at
        // once, `allow_partial` and `allow_stale` set or not.
        if let Some(e) = unmended(last, shard, replicas, from) {
            return Err(e);
        }
        let asked = asked.entry(at).or_default();
        asked.refused.insert(from);
        if asked.none_left((shard, replicas), of, last, allow_stale) {
            none_left.insert(at);
        }
    }
    Ok(none_left)
}

/// Whether `asked` lets Shard `at` answer stale.
pub(super) fn asked_stale(asked: &AskedShards, at: usize) -> bool {
    asked.get(&at).is_some_and(|a| a.ask == Ask::Stale)
}

/// Whether each of `ats` may answer stale, as `asked` lets each: none written when none may, nor
/// below [`Level::REPLICATION`], as a Node of an earlier release does not read it.
fn stale_of(catalog: &Catalog, asked: &AskedShards, ats: &[usize]) -> Vec<bool> {
    match catalog.at_least(Level::REPLICATION) && ats.iter().any(|at| asked_stale(asked, *at)) {
        true => ats.iter().map(|at| asked_stale(asked, *at)).collect(),
        false => Vec::new(),
    }
}

/// Whether a Replica that refused a round with `e` was reached: any answer says so, and no answer
/// `in_time` that it was not. Not known of a call the round's own bound cut, as in a search's last
/// round: the Replica may be there, this Node's own among them.
fn reached(e: &ApiError, in_time: bool) -> Option<bool> {
    match e {
        ApiError::NotReached => in_time.then_some(false),
        _ => Some(true),
    }
}

/// Whether the answer brings the readiness hints of each of `ats`, Shards of `c`: for each
/// replicated one Node `here` holds no Replica of, so hears of no probe (thoth-ng-5eyq.26.3).
/// None written when none does, nor below [`Level::REPLICATION`], as [`stale_of`].
fn hints_of(catalog: &Catalog, (c, here): (&Collection, Uuid), ats: &[usize]) -> Vec<bool> {
    let asks = |at: &usize| c.shards[*at].replicated() && !c.shards[*at].replicas().contains(&here);
    match catalog.at_least(Level::REPLICATION) && ats.iter().any(asks) {
        true => ats.iter().map(asks).collect(),
        false => Vec::new(),
    }
}

/// The refusals of a search's rounds that passed a Replica over for a reason of its own, each
/// Replica's of a replicated Shard by that Shard, as it failed the round
/// ([`Coordinator::unrouted`]): gathered while the rounds run, for the search to tell once every
/// Replica of a Shard refused whether waiting may mend it ([`unmended`]).
pub(super) type Refusals = std::sync::Mutex<HashMap<(ShardIdentity, Uuid), ApiError>>;

/// The Replica each replicated Shard's round goes to, by position, and the refusals of those
/// passed over.
type Passed<'a> = (&'a [Option<Uuid>], &'a Refusals);

/// The answer at once for replicated Shard `shard`, each of whose Replicas `replicas` refused
/// this search, its last refusal as `last` has it, for a reason waiting does not mend: an error
/// of its own each one hit (`Internal`), or its Node out of places for rounds (`TooManySearches`,
/// `Overloaded`), as a Shard of one copy answers them, or a definition it has not built yet
/// (`IndexNotReady`), as a Shard of one copy answers while it backfills (thoth-ng-5eyq.26.3). A
/// load shed first, `from`'s, the last to refuse, if it shed: one with no room now may have
/// some once the client retries. Else `from`'s refusal (thoth-ng-5eyq.64: before, the search
/// waited for its bound, then answered 503). So too, that definition not built, once every
/// Replica that serves refused so and the others do not (`NotReached`, `ShardUnavailable`,
/// `Deadline`, `ShardFailed`), as the first such refusal answered before thoth-ng-5eyq.26.3.
fn unmended(
    last: &Last,
    shard: ShardIdentity,
    replicas: &BTreeSet<Uuid>,
    from: Uuid,
) -> Option<ApiError> {
    let shed = |e: &&ApiError| matches!(e, ApiError::TooManySearches | ApiError::Overloaded);
    let of = |r: &Uuid| last.get(&(shard, *r));
    let all: Vec<&ApiError> = replicas.iter().map(of).collect::<Option<_>>()?;
    let building = |e: &&ApiError| matches!(e, ApiError::IndexNotReady(_));
    let away = |e: &&ApiError| {
        matches!(
            e,
            ApiError::NotReached
                | ApiError::ShardUnavailable
                | ApiError::Deadline
                | ApiError::ShardFailed(_)
        )
    };
    if all.iter().any(building) && all.iter().all(|e| building(e) || away(e)) {
        let mut picks = of(&from).into_iter().chain(all.iter().copied());
        return picks.find(building).cloned();
    }
    let own = |e: &&ApiError| matches!(e, ApiError::Internal(_) | ApiError::IndexNotReady(_));
    if !(all.iter()).all(|e| shed(e) || own(e)) {
        return None;
    }
    let mut picks = of(&from).into_iter().chain(all.iter().copied());
    picks.clone().find(shed).or_else(|| picks.next()).cloned()
}

/// The text and filter definitions of `c` a search of `clauses` reads: the active one of each
/// field its text clause or its filter names, as the Engine reads them (`Query::active`), so a
/// readiness hint is judged on those alone (thoth-ng-5eyq.26.3).
fn reads(c: &Collection, clauses: &Clauses) -> Vec<u64> {
    let text = clauses.text.iter().flat_map(|t| &t.fields);
    let text: BTreeSet<u16> = text.map(|f| f.field_id).collect();
    let (mut filtered, mut stack) = (BTreeSet::new(), Vec::from_iter(&clauses.filter));
    while let Some(f) = stack.pop() {
        match f {
            Filter::And(fs) | Filter::Or(fs) => stack.extend(fs),
            Filter::Not(f) => stack.push(f),
            Filter::Eq { field_id, .. }
            | Filter::In { field_id, .. }
            | Filter::Range { field_id, .. } => {
                filtered.insert(*field_id);
            }
        }
    }
    let read = |d: &&IndexDefinition| match d.kind {
        IndexKind::Text(_) => text.contains(&d.field_id),
        IndexKind::Filter => filtered.contains(&d.field_id),
        IndexKind::Vector { .. } | IndexKind::MultiVector { .. } => false,
    };
    c.active
        .iter()
        .filter(read)
        .map(|d| d.definition_id())
        .collect()
}

/// The clause lists of a Shard a partial search left out: none.
fn unanswered() -> ClauseLists {
    ClauseLists {
        text: None,
        vector: None,
        vector_candidates: Vec::new(),
        unscored: None,
        freshness: Freshness {
            manifest_id: 0,
            indexed_seq: 0,
            committed_seq: 0,
            visibility_seq: 0,
        },
        incomplete: false,
        timings: SearchTimings::default(),
    }
}

/// The request's parameters, its token left out, and the Collection it searches.
fn fingerprint(collection: &str, request: &SearchRequest) -> u64 {
    let mut hasher = blake3::Hasher::new();
    hasher.update(collection.as_bytes()).update(&[0]);
    let parameters = serde_json::to_vec(request).expect("a request serializes");
    let digest = hasher.update(&parameters).finalize();
    u64::from_le_bytes(digest.as_bytes()[..8].try_into().expect("8 bytes"))
}

/// The request's clauses with field ids.
fn clauses(
    codec: &Codec,
    request: &SearchRequest,
    limits: &TextIndexConfig,
) -> Result<Clauses, ApiError> {
    let not_indexed = |name: &str, kind: &str| {
        ApiError::NotIndexed(format!("field `{name}` has no {kind} definition"))
    };
    let boost = |f: &TextFieldIn| {
        let (field_id, decl) = codec.declared(&f.field)?;
        match decl.text {
            Some(_) => Ok(FieldBoost {
                field_id,
                boost: f.boost,
            }),
            None => Err(not_indexed(&f.field, "text")),
        }
    };
    let text = |t: &TextIn| -> Result<TextQuery, ApiError> {
        let fields = match &t.fields {
            Some(fields) => fields.iter().map(boost).collect::<Result<_, _>>()?,
            None => (codec.text_fields().into_iter())
                .map(|field_id| FieldBoost {
                    field_id,
                    boost: 1.0,
                })
                .collect(),
        };
        let text = t.query.clone();
        Ok(TextQuery { text, fields })
    };
    let vector = |v: &VectorClauseIn| {
        let (field_id, decl) = codec.declared(&v.field)?;
        let declared = decl.vector.ok_or_else(|| not_indexed(&v.field, "vector"))?;
        let values = values(&v.field, declared, v.values.clone())?;
        // The engine refuses it too, but as its own fault (thoth-ng-5eyq.64).
        if declared.metric == Metric::Cosine && values.iter().all(|x| *x == 0.0) {
            return Err(ApiError::InvalidRequest(format!(
                "vector `{}`: a cosine query of zero length has no direction",
                v.field
            )));
        }
        Ok::<_, ApiError>((field_id, values, v.nprobe))
    };
    let filter_field = |name: &str| {
        let (field_id, decl) = codec.declared(name)?;
        decl.filter
            .then_some(field_id)
            .ok_or_else(|| not_indexed(name, "filter"))
    };
    // The engine checks the rest: finite values, no zero row under cosine, the window.
    let rescore = |r: &RescoreIn| {
        let (field_id, decl) = codec.declared(&r.field)?;
        let m = (decl.multi_vector).ok_or_else(|| not_indexed(&r.field, "multi-vector"))?;
        let (_, query_vectors) = rows(&r.field, m.dims, MAX_VECTOR_ROWS, r.query_vectors.clone())?;
        Ok::<_, ApiError>(Rescore::MaxSim {
            definition: m.definition(field_id),
            query_vectors,
            window: r.window,
        })
    };
    Ok(Clauses {
        text: request.text.as_ref().map(text).transpose()?,
        vector: request.vector.as_ref().map(vector).transpose()?,
        filter: (request.filter.as_ref())
            .map(|f| f.to_filter(&filter_field, limits))
            .transpose()?,
        rescore: request.rescore.as_ref().map(rescore).transpose()?,
        top_k: request.top_k,
        active: None,
    })
}

/// Refuses a returned name that is not declared, or not of the member that names it.
fn check_returned(codec: &Codec, request: &SearchRequest) -> Result<(), ApiError> {
    for (names, vectors) in [
        (&request.return_fields, false),
        (&request.return_vectors, true),
    ] {
        for name in names.iter().flatten() {
            if codec.declared(name)?.1.in_vectors() != vectors {
                let (is, member) = match vectors {
                    true => ("is not", "return_fields"),
                    false => ("is", "return_vectors"),
                };
                return Err(ApiError::InvalidRequest(format!(
                    "field `{name}` {is} a vector: name it in `{member}`"
                )));
            }
        }
    }
    Ok(())
}

/// The lists of several Shards, one after the other's first, then each one's second, and so
/// on: an equal share of each.
fn interleave(lists: &[&[DocKey]], k: usize) -> Vec<DocKey> {
    let longest = lists.iter().map(|l| l.len()).max().unwrap_or(0);
    (0..longest)
        .flat_map(|i| lists.iter().filter_map(move |l| l.get(i).copied()))
        .take(k)
        .collect()
}

/// The Shards' lists merged per clause by native score and fused once, best first, at most
/// `top_k`, with the kind of score.
fn rank(lists: &[ClauseLists], top_k: usize, rrf_k: u32) -> (Vec<(DocKey, f64)>, &'static str) {
    let mut text: Vec<(DocKey, f64)> = (lists.iter())
        .flat_map(|l| l.text.iter().flatten().copied())
        .collect();
    text.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    text.truncate(top_k);
    let mut vector: Vec<(DocKey, f32)> = (lists.iter())
        .flat_map(|l| l.vector.iter().flatten().copied())
        .collect();
    vector.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
    vector.truncate(top_k);
    let (has_text, has_vector) = (
        lists.iter().any(|l| l.text.is_some()),
        lists.iter().any(|l| l.vector.is_some()),
    );
    match (has_text, has_vector) {
        (_, true) => {
            let mut fused: Vec<Vec<DocKey>> = Vec::with_capacity(2);
            if has_text {
                fused.push(text.iter().map(|h| h.0).collect());
            }
            fused.push(vector.iter().map(|h| h.0).collect());
            let fused: Vec<&[DocKey]> = fused.iter().map(Vec::as_slice).collect();
            (rrf(&fused, rrf_k, top_k), "rrf")
        }
        (true, false) => (text, "bm25"),
        (false, false) => {
            let unscored: Vec<&[DocKey]> = (lists.iter())
                .map(|l| l.unscored.as_deref().unwrap_or_default())
                .collect();
            let keys = interleave(&unscored, top_k);
            (keys.into_iter().map(|k| (k, 0.0)).collect(), "unscored")
        }
    }
}

/// Each Shard's outcome of the clauses round, with the view that ranked it while one is kept.
type Searched = Vec<Result<(Option<SearchView>, ClauseLists), ApiError>>;

/// The documents of a fetch's Revisions, with the fields and vectors the request returns.
fn documents_of(
    codec: &Codec,
    (fields, vectors): (&Option<BTreeSet<String>>, &Option<BTreeSet<String>>),
    read: FetchedPart,
) -> Result<Vec<(DocKey, Document)>, ApiError> {
    let mut documents = Vec::with_capacity(read.len());
    for (key, revision) in read {
        // Pinned by the view that ranked it, so always there; by key, one that died and was
        // compacted away since is not, and is dropped.
        let Some(revision) = revision else { continue };
        let mut document = codec.document(&revision, vectors.is_some())?;
        if let Some(names) = fields {
            document.fields.retain(|name, _| names.contains(name));
        }
        if let (Some(names), Some(of)) = (vectors, &mut document.vectors) {
            of.retain(|name, _| names.contains(name));
        }
        documents.push((key, document));
    }
    Ok(documents)
}

/// A place held in the search cap, given back when dropped.
pub(super) struct Slot<'a>(&'a AtomicUsize, &'a tokio::sync::Notify);

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
        self.1.notify_one();
    }
}

/// A place of `max_searches_waiting`, given back when dropped, as the search is answered.
struct Waiting<'a>(&'a AtomicUsize);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Coordinator {
    /// A place in this Node's cap of searches in flight, `max_searches_in_flight`, counted in
    /// `thoth_api_searches_in_flight` while held: one per search it coordinates and one per
    /// search round another Node sends it (clustering design section 6.2). A search this Node
    /// coordinates takes one while the places held are under the cap, and is refused at once
    /// otherwise. The cap is read as each place is taken, so places held past a lowered cap are
    /// kept and only new ones refused until enough are given back.
    pub(super) fn search_slot(&self) -> Result<(Slot<'_>, Held), ApiError> {
        self.take_slot(self.search_cap())
            .ok_or(ApiError::TooManySearches)
    }

    /// A place for a round of a search another Node admitted: taken while the places held are
    /// under twice the cap, otherwise waited for, up to the request deadline, then refused
    /// (thoth-ng-yyyx.136). The places past the cap are the rounds' alone, so the searches
    /// Nodes coordinate, which wait for their rounds elsewhere, never hold every place a round
    /// waits for, and rounds wait for nothing but other rounds: no two Nodes wait on each other.
    pub(super) async fn round_slot(&self) -> Result<(Slot<'_>, Held), ApiError> {
        let until = tokio::time::Instant::now() + self.server.request_deadline;
        loop {
            if let Some(slot) = self.take_slot(2 * self.search_cap()) {
                return Ok(slot);
            }
            let freed = tokio::time::timeout_at(until, self.search_freed.notified());
            freed.await.map_err(|_| ApiError::TooManySearches)?;
        }
    }

    /// A place of `max_searches_waiting`, held by a search from its first pause for a replicated
    /// Shard's Replica until it is answered: refused at once while that many are held.
    fn waiting_slot(&self) -> Result<Waiting<'_>, ApiError> {
        let (cap, held) = (self.server.max_searches_waiting, &self.searches_waiting);
        let take = |n: usize| (n < cap as usize).then_some(n + 1);
        let taken = held.try_update(Ordering::Relaxed, Ordering::Relaxed, take);
        taken.map_err(|_| ApiError::TooManySearches)?;
        Ok(Waiting(held))
    }

    /// A place, if fewer than `limit` are held.
    fn take_slot(&self, limit: usize) -> Option<(Slot<'_>, Held)> {
        let take = |held: usize| (held < limit).then_some(held + 1);
        let taken = self
            .searches
            .try_update(Ordering::Relaxed, Ordering::Relaxed, take);
        taken.ok()?;
        let held = Held::new(metrics::gauge!(SEARCHES_IN_FLIGHT), 1.0);
        Some((Slot(&self.searches, &self.search_freed), held))
    }

    /// The search cap in force, reported as `thoth_api_max_searches_in_flight`:
    /// `max_searches_in_flight`, or by default `searches_per_search_turn` x the Engine's search
    /// turns x the Nodes this Node's Catalog lists, so it follows the cluster as Nodes join and
    /// leave. A spread search holds a place on every Node it reaches, each call about 1/N of
    /// its work, so a Node of N holds about N times the places of a single Node at the same
    /// CPU (clustering design section 6.2).
    pub fn search_cap(&self) -> usize {
        let cap = match self.server.max_searches_in_flight {
            0 => self.searches_per_node * self.catalog.snapshot().nodes.len().max(1),
            n => n as usize,
        };
        metrics::gauge!(MAX_SEARCHES_IN_FLIGHT).set(cap as f64);
        cap
    }

    /// Searches a Collection: up to `top_k` hits, or the page of them the token names. Each
    /// round goes, per Shard, to a Node holding an in-sync Replica as this Node's Catalog places
    /// it, or for a replicated Shard to one of its Replicas ([`Coordinator::search_route`]): one
    /// that refuses the search, as not eligible for it or not fresh enough (INVARIANTS.md RS9),
    /// that is not reached, or that fails a round for a reason of its own, as an internal or
    /// storage error, not one of the request ([`Coordinator::unrouted`], thoth-ng-5eyq.64), is
    /// passed over for another and the search runs again, at once
    /// while another is left, else after a pause, for as long as an ordinary failover takes, at
    /// most nine tenths of the request deadline, then answering the last refusal; with
    /// `allow_partial`, a Shard none of whose Replicas answers is left out instead, while another
    /// Shard may still answer. Each Replica is asked once, fresh, before the pause, and one that
    /// refused as not fresh once more, if longer than a probe interval ago by the time every
    /// other did, as when a Node powered off takes 2 s to fail a call: it may be by then
    /// (thoth-ng-5eyq.103). Asleep in a pause, a search holds no place in the search cap
    /// (thoth-ng-5eyq.56); it holds one of `max_searches_waiting` from its first pause until it
    /// is answered, refused 429 at that pause if none is free (thoth-ng-5eyq.26.2). With
    /// `allow_stale`, a Shard every Replica of which refused so is asked again at once, of
    /// each Replica in turn as a search routes to it, stale, but those not reached a moment ago:
    /// one that may answer fresh still does, unflagged, another answers through its own view,
    /// flagged `failover` (INVARIANTS.md RS10), and once every one refused even so, the search
    /// goes on as without it. Refused on a stale route, the search runs again, whole, routed from
    /// the Catalog [`Coordinator::route_again`] gives, so it waits out a Node one Catalog change
    /// behind, as a Move's hand-over leaves one; held so for the ingest wait, it answers 503
    /// (clustering design section 6.1). Every round's call to another Node is answered by nine
    /// tenths of the
    /// request deadline, or the search answers 503 ([`answered_by`]). With `allow_partial`, the
    /// clauses round's calls are answered by half the request deadline, and once a Replica is
    /// passed over the round runs again within half the time then left, so the rounds after have
    /// time; a Shard without a Replication group the clauses round does not reach, or whose Node
    /// has not answered it by its bound, is left out instead, and so is one lost at a later
    /// round, the search run again without it; the answer says so.
    pub async fn search(
        &self,
        (tenant, collection): (&str, &str),
        request: SearchRequest,
    ) -> Result<SearchResults, ApiError> {
        let (start, deadline) = (Instant::now(), self.server.request_deadline);
        let until = start + deadline * 9 / 10;
        let catalog = self.resolve(tenant, collection).await?;
        let c = self.active(&catalog, tenant, collection)?;
        // So that the rounds after the clauses have time once a Node is left out.
        // shortcut: by the default policy, and with `allow_stale` alone, a Node that takes the call
        // and never answers it uses the whole time up, 503, where half of it would cut every
        // Replica of an overloaded cluster in turn, until thoth-ng-5eyq.113 asks a second Replica
        // while the first call goes on.
        let clauses_until = match request.allow_partial {
            true => start + deadline / 2,
            false => until,
        };
        let codec = self.codec(c)?;
        let limits = &self.engine_config.text_index;
        let refuse = |why: String| Err(ApiError::InvalidRequest(why));
        if request.top_k > limits.max_top_k as usize {
            return refuse(format!("`top_k` is at most {}", limits.max_top_k));
        }
        if request.page_size == Some(0) {
            return refuse("`page_size` is at least 1".into());
        }
        let max_nprobe = self.engine_config.vector.max_nprobe;
        if let Some(n) = request.vector.as_ref().and_then(|v| v.nprobe) {
            if !(1..=max_nprobe).contains(&n) {
                return refuse(format!("`vector.nprobe` is 1 to {max_nprobe}, not {n}"));
            }
        }
        let fingerprint = fingerprint(collection, &request);
        let token = match &request.pagination_token {
            // The low 62 bits of a UUIDv7 are random.
            None => Token {
                fingerprint,
                position: 0,
                seed: Uuid::now_v7().as_u128() as u64,
                coverage: 0,
                copies: Vec::new(),
            },
            Some(text) => Token::decode(text)
                .filter(|t| t.fingerprint == fingerprint && t.position as usize <= request.top_k)
                .ok_or_else(|| {
                    ApiError::InvalidRequest(
                        "the pagination token was not issued for this request".into(),
                    )
                })?,
        };
        // The Catalog, not each Shard, decides which definition a field's clause reads, so a
        // definition not active for the Collection is refused alike on every Node and Shard.
        let checked = clauses(&codec, &request, limits)
            .and_then(|clauses| check_returned(&codec, &request).map(|()| clauses));
        let clauses = Clauses {
            active: Some(c.active_ids()),
            ..self.judged(c, &codec, checked).await?
        };
        let mut slot = self.search_slot()?;
        let empty = clauses.text.is_none() && clauses.vector.is_none() && clauses.filter.is_none();
        if empty && clauses.rescore.is_some() {
            return refuse("a rescore needs a `text`, `vector` or `filter` clause".into());
        }
        let mut search = (&codec, &request, &clauses, &token, (clauses_until, until));
        // With `allow_partial`, the replicated Shards none of whose Replicas answered, left out.
        let mut out = BTreeSet::new();
        // The replicated Shards a Replica of which refused, and how far the search is with each.
        let mut asked = AskedShards::new();
        // The refusals of the rounds just run that passed a Replica over for a reason of its own,
        // and each Replica's last refusal of this search, by its Shard ([`unmended`]); the
        // Replicas whose internal error was logged at warn, once a search.
        let why = Refusals::default();
        let (mut last, mut warned) = (Last::new(), HashSet::new());
        let mut found = self.rounds(&catalog, c, search, (&out, &asked, &why)).await;
        let mut held = None;
        let reported = catalog.heartbeats_in_use.values();
        let probe = self.server.search_probe_interval;
        let failover = failover(&self.groups.config(), reported, probe);
        let bound = start + (deadline * 9 / 10).min(failover);
        let mut pause = Duration::from_millis(10);
        // Its place among the searches waiting, from its first pause on.
        let mut waiting = None;
        // The last refusal saying why a Replica is not eligible: the answer once the bound passes.
        let mut ineligible = None;
        let vector = clauses.vector.as_ref().map(|(field, ..)| *field);
        loop {
            let passed = std::mem::take(&mut *lock(&why));
            let refused = match &found {
                // A replicated Shard's Replica not reached, not running its group, not over the
                // Replica generation it serves, or failing the round for a reason of its own
                // ([`Coordinator::unrouted`]): for any search.
                Err(ApiError::NotPrimaryReplica { shard, from, .. }) => Some((*shard, *from, None)),
                // Or not eligible for this search, or not fresh enough: for those like it.
                Err(e @ ApiError::NotEligible { shard, from, .. }) => {
                    ineligible = Some(e.clone());
                    Some((*shard, *from, vector))
                }
                _ => None,
            };
            let version = match (&found, refused) {
                (Err(ApiError::Misrouted(version)), _) => *version,
                (Err(e), Some((shard, from, cause))) => {
                    // Each Replica the round failed on is passed over at once, for the other
                    // searches too.
                    let in_time = Instant::now() < search.4 .0;
                    for ((shard, from), e) in &passed {
                        (self.groups).avoid(*shard, *from, None, reached(e, in_time));
                    }
                    let mut refusing: Vec<_> = passed.keys().copied().collect();
                    // A refusal as the Replica sent it, unless [`Coordinator::unrouted`] passed it
                    // over, with those of the others it passed over in the same round.
                    if !passed.contains_key(&(shard, from)) {
                        self.groups.avoid(shard, from, cause, Some(true));
                        last.insert((shard, from), e.clone());
                        refusing.push((shard, from));
                    }
                    for (key, e) in passed {
                        if let ApiError::Internal(cause) = &e {
                            let (shard, node) = (key.0.label(), key.1);
                            let said = "a Replica failed a search round on an internal error";
                            match warned.insert(key) {
                                true => tracing::warn!(%shard, %node, cause, "{said}"),
                                false => tracing::debug!(%shard, %node, cause, "{said}"),
                            }
                        }
                        last.insert(key, e);
                    }
                    let catalog = self.later(&catalog);
                    let (c, at) = self.located(&catalog, c, shard).await?;
                    let refusing = (refusing.into_iter())
                        .filter_map(|(shard, from)| Some((locate(&catalog, shard)?.1, from)))
                        .collect();
                    let mut over = refused_by(
                        &mut asked,
                        (c, &refusing),
                        (&self.groups, vector),
                        &last,
                        request.allow_stale,
                    )?;
                    let now = Instant::now();
                    // Nodes that do not answer may use the bound up: a search allowing stale
                    // results asks each Replica that may answer it so even then.
                    if now >= bound && !request.allow_stale {
                        over.insert(at);
                    }
                    // Left out while another Shard may still answer: with every one left out the
                    // search would answer 503 at once, where waiting as without `allow_partial`
                    // answers once a Replica may (thoth-ng-5eyq.14).
                    while request.allow_partial && out.len() + 1 < c.shards.len() {
                        let Some(at) = over.pop_first() else { break };
                        out.insert(at);
                    }
                    // Past the bound, saying why, with `Retry-After`, only if a Replica of such a
                    // Shard refused as not eligible (thoth-ng-5eyq.12: before, the last such
                    // refusal of any Shard, maybe one answered since, stale or not).
                    let past = |ineligible: Option<ApiError>| {
                        let why = ineligible.filter(
                            |e| matches!(e, ApiError::NotEligible { shard: s, .. } if over.iter().any(|at| c.identity(*at) == *s)),
                        );
                        why.unwrap_or(ApiError::ShardUnavailable)
                    };
                    match over.is_empty() {
                        true => {}
                        // With `allow_partial` too, its last Shard: as without it.
                        false if now >= bound => return Err(past(ineligible)),
                        false => {
                            // Asleep, it does no work: its place in the search cap is given back
                            // meanwhile, so that searches waiting on a Shard never fill the cap
                            // the others need, and taken again to run again, refused 429 if
                            // none is free, or at the bound as past it (thoth-ng-5eyq.56:
                            // before, at 10 searches a second each holding one for 27 s, every
                            // search was refused 429, those allowing stale results and those of
                            // other Collections among them). Apart from that cap, a place of
                            // `max_searches_waiting` is held from its first pause until it is
                            // answered, the rounds it runs again included, and one past it is
                            // refused 429: before, only the rate they came at times the wait
                            // bounded the searches waiting so. A round run again holds its place
                            // in the search cap as any round does, one on a hung Node until that
                            // round's bound.
                            if waiting.is_none() {
                                waiting = Some(self.waiting_slot()?);
                            }
                            drop(slot);
                            let wake = (now + pause).min(bound);
                            tokio::time::sleep_until(wake.into()).await;
                            slot = match self.search_slot() {
                                Ok(slot) => slot,
                                Err(_) if wake >= bound => return Err(past(ineligible)),
                                Err(e) => return Err(e),
                            };
                            pause = (pause * 2).min(Duration::from_millis(500));
                            // Every Shard's: a Node not reached refused each asked there.
                            asked.values_mut().for_each(Asked::paused);
                        }
                    }
                    let catalog = self.later(&catalog);
                    let (c, _) = self.located(&catalog, c, c.identity(0)).await?;
                    // The clauses round again, given half the time left if its bound passed, as
                    // when a Replica did not answer by it: the next Replica has time, and the
                    // rounds after it theirs. Without `allow_partial` its bound is `until`.
                    let now = Instant::now();
                    search.4 .0 = clauses_until.max(now + until.saturating_duration_since(now) / 2);
                    found = self.rounds(&catalog, c, search, (&out, &asked, &why)).await;
                    continue;
                }
                _ => break,
            };
            let catalog = (self.route_again(&catalog, &mut held, version, start).await).map_err(
                |e| match e {
                    ApiError::NoPrimaryReplica => ApiError::ShardUnavailable,
                    e => e,
                },
            )?;
            let (c, _) = self.located(&catalog, c, c.identity(0)).await?;
            found = self.rounds(&catalog, c, search, (&out, &asked, &why)).await;
        }
        let found = found?;
        self.stats.record_search();
        Ok(found)
    }

    /// `e`, the failure of a search round for the Shards `ats` of `c`, any round, each sent to
    /// the Replica `copies` names, by position: for a replicated Shard among them whose Node was
    /// not reached (one the Catalog holds no cluster address for among them, before the round:
    /// [`Coordinator::search_route`]), did not answer, holds no Replica that serves, or holds one
    /// whose group failed (which stops that Node, and the group elects among the others), or
    /// that failed the round for any reason of its own, not of the request (an internal or
    /// storage error, or its Node out of places for rounds: thoth-ng-5eyq.64, where the search
    /// failed 500), a refusal naming no Primary Replica, so that the search asks another Replica
    /// ([`Groups::avoid`]); every
    /// other Shard of `ats` that is replicated passes over its Replica too, so that one round's
    /// lost Replicas are all passed over at once. A search that allows partial results does so
    /// too, a Node that did not answer by its clauses round's bound among them, and leaves a
    /// Shard out only once every Replica of it was passed over ([`Coordinator::search`], whose
    /// round after a pass-over has half the time then left, so the next Replica has time and the
    /// rounds after it theirs), or a Node answering that its own deadline passed, whose Shards it
    /// leaves out at once (thoth-ng-5eyq.12: before, it left out a replicated Shard as soon as
    /// the Replica it went to was not reached, though another would answer). Each Replica passed
    /// over so has `e` recorded in `why`, for the search to answer at once once every Replica of
    /// a Shard refused for a reason waiting does not mend ([`unmended`]). A definition that
    /// Replica has not built yet is passed over so too, as another may have (thoth-ng-5eyq.26.3).
    /// An error of the request, alike on every Replica (a query, field, definition not indexed
    /// or token refused), and a Shard of one copy, are left as they are.
    ///
    /// [`Groups::avoid`]: crate::groups::Groups::avoid
    pub(super) fn unrouted(
        &self,
        c: &Collection,
        ((copies, why), ats): (Passed<'_>, &[usize]),
        partial: bool,
        e: ApiError,
    ) -> ApiError {
        let replicated: Vec<(usize, Uuid)> = (ats.iter().copied())
            .filter(|at| c.shards[*at].replicated())
            .filter_map(|at| Some((at, copies[at]?)))
            .collect();
        let e = match e {
            // Safe: this Node checked the field against its own Catalog before the round, so a
            // Replica holding no definition of it is behind that Catalog (its Node has not
            // aligned the alter yet), not the request at fault (thoth-ng-5eyq.26.11).
            ApiError::NotIndexed(why) if !replicated.is_empty() => ApiError::IndexNotReady(why),
            e => e,
        };
        let passed_over = match e {
            ApiError::NotReached
            | ApiError::ShardUnavailable
            | ApiError::ShardFailed(_)
            | ApiError::Internal(_)
            | ApiError::TooManySearches
            | ApiError::Overloaded => true,
            // A definition that Replica has not built yet, which another may have: once none
            // has, the search answers so at once ([`unmended`]; thoth-ng-5eyq.26.3: before, the
            // first Replica's failed the search).
            ApiError::IndexNotReady(_) => true,
            ApiError::Deadline => !partial,
            // The request's own, alike on every Replica: a query, field or token refused.
            _ => false,
        };
        match (e, replicated.split_first()) {
            (e, Some((&(first, from), _))) if passed_over => {
                let refusals = replicated.iter().map(|(at, from)| (c.identity(*at), *from));
                lock(why).extend(refusals.map(|key| (key, e.clone())));
                ApiError::NotPrimaryReplica {
                    shard: c.identity(first),
                    from,
                    leader: None,
                    term: 0,
                    unproposed: false,
                }
            }
            (e, _) => e.or_unavailable(),
        }
    }

    /// The rounds of a search of `c`, its Shards as `catalog` places them
    /// ([`Coordinator::rounds_without`]). With `allow_partial`, Shards lost at the rerank, the
    /// rescore or the fetch, their candidates already ranked with the others', are left out and
    /// the search runs again without them, from its clauses round, so that it ranks as a search
    /// that left them out from the start (clustering design section 6.2). That round's Shards
    /// have answered it once, so it is bounded as the later rounds are, at nine tenths of the
    /// request deadline; from then on no search runs again, and it answers 503. The Shards
    /// `asked` stale may answer stale. A Replica passed over has its refusal recorded in `why`.
    async fn rounds(
        &self,
        catalog: &Catalog,
        c: &Collection,
        search: Search<'_>,
        (out, asked, why): (&BTreeSet<usize>, &AskedShards, &Refusals),
    ) -> Result<SearchResults, ApiError> {
        let (codec, request, clauses, token, (clauses_until, until)) = search;
        let mut lost = BTreeSet::new();
        loop {
            let bounds = match lost.is_empty() {
                true => (clauses_until, until),
                false => (until, until),
            };
            let search = (codec, request, clauses, token, bounds);
            let without = lost.union(out).copied().collect();
            match self
                .rounds_without(catalog, c, search, (&without, asked, why))
                .await?
            {
                Ok(found) => return Ok(found),
                Err(more) if Instant::now() < until => lost.extend(more),
                Err(_) => return Err(ApiError::ShardUnavailable),
            }
        }
    }

    /// The rounds of a search of `c` without the Shards `lost`, its other Shards as `catalog`
    /// places them: in each round, one call to each Node involved, naming every Shard it answers
    /// for, all at once; this Node's Shards are a function call, each through one view pinned
    /// from the clauses to the fetch (clustering design section 6.2). A Node not reached fails
    /// the search, whole; with `allow_partial`, a Shard not routed or not answered in the
    /// clauses round is left out of every round, and `Ok(Err(lost))` names those lost after it,
    /// at the first later round that loses some. The Shards of `asked` go to a Replica that has
    /// not refused them since, and may answer stale if asked so, flagged `failover`
    /// (INVARIANTS.md RS10).
    async fn rounds_without(
        &self,
        catalog: &Catalog,
        c: &Collection,
        (codec, request, clauses, token, (clauses_until, until)): Search<'_>,
        (lost, shards_asked, why): (&BTreeSet<usize>, &AskedShards, &Refusals),
    ) -> Result<Result<SearchResults, BTreeSet<usize>>, ApiError> {
        let partial = request.allow_partial;
        let named = (token.seed, &token.copies[..]);
        let vector = clauses.vector.as_ref().map(|(field, ..)| *field);
        let read = (vector, &reads(c, clauses)[..]);
        let (mut route, mut missing, copies) = self.search_route(
            catalog,
            c,
            partial,
            (named, shards_asked),
            read,
            (lost, why),
        )?;
        let stale_of = |ats: &[usize]| stale_of(catalog, shards_asked, ats);
        let hints_of = |ats: &[usize]| hints_of(catalog, (c, self.node_id()), ats);
        // A round of `ats` failed: a replicated Shard's Replica passed over for another, unless
        // the request is at fault ([`Coordinator::unrouted`]).
        let passed: Passed = (&copies, why);
        let refused = |ats: &[usize], e| self.unrouted(c, (passed, ats), partial, e);
        // The Shards this Node answers for, a Shard found failed among them stopping it, and
        // their hosts, in order: every Shard's, by its position, when it answers for all.
        let ours: Vec<usize> = match route.first() {
            Some((None, ats)) => ats.clone(),
            _ => Vec::new(),
        };
        let (mut here, mut shards) = (vec![false; c.shards.len()], Vec::new());
        for at in ours {
            let shard = (self.service.shard(c.identity(at))).map_err(|e| refused(&[at], e))?;
            // A replicated Shard is read here through its Replica while it runs its group over
            // the Shard hosted, held to its Freshness bound once its view is taken (below);
            // through the transport, the shard service checks.
            if c.shards[at].replicated() && self.remote().is_none() {
                let identity = c.identity(at);
                let unrouted = |e| refused(&[at], e);
                let replica = self.groups.replica(identity).map_err(unrouted)?;
                let eligible = crate::groups::running(&replica, identity)
                    // Its group failed here: this Node stops, as for a Shard of one copy, and
                    // the search asks another Replica.
                    .map_err(|e| unrouted(self.failed(c, at, e)))
                    .and_then(|()| crate::groups::hosted(&shard, &replica).map_err(unrouted))
                    .and_then(|()| crate::groups::eligible(&shard, c, clauses, self.node_id()))
                    // Before its round: no Confirmation within the bound, it does no work,
                    // unless it may answer stale.
                    .and_then(|()| match asked_stale(shards_asked, at) {
                        true => Ok(()),
                        false => self.groups.holds_confirmation(&replica, &shard),
                    });
                if kept(&mut partial.then_some(&mut missing), &[at], eligible)?.is_none() {
                    route[0].1.retain(|a| *a != at);
                    continue;
                }
            }
            here[at] = true;
            shards.push(shard);
        }
        route.retain(|(_, ats)| !ats.is_empty());
        let failed = |at: usize, e: ApiError| match here[at] {
            true => self.failed(c, at, e),
            false => e,
        };
        let terms = |ats: &[usize]| -> Vec<u64> {
            ats.iter().map(|at| c.shards[*at].primary_term).collect()
        };
        let internal = |e: tokio::task::JoinError| ApiError::Internal(e.to_string());
        // 1. Each Shard's clause lists, through one view per Shard, at once. The empty search
        // draws each Shard's random set from the token's seed, so its pages slice one ranking.
        let empty = clauses.text.is_none() && clauses.vector.is_none() && clauses.filter.is_none();
        // As one search: one turn, its Shards on this thread and the free rerank readers.
        // Several Shards leave the vector clause's rerank to `rerank_once`.
        let rerank = c.shards.len() == 1;
        let seed = |at: usize| token.seed.wrapping_add(at as u64);
        let rounds = (route.iter()).map(|(node, ats)| async {
            let Some(client) = node.as_ref().or(self.remote()) else {
                let seeds = empty.then(|| ats.iter().map(|at| seed(*at)).collect());
                let here = self.clauses_here(shards.clone(), seeds, clauses.clone(), rerank);
                return Ok((here.await?, Vec::new(), Vec::new()));
            };
            let (flags, sent) = ((stale_of(ats), hints_of(ats)), Instant::now());
            let answered = match empty {
                true => {
                    let shards = ats.iter().map(|at| (c.identity(*at), seed(*at))).collect();
                    let k = clauses.top_k;
                    let asked = client.search_random(shards, terms(ats), k, flags);
                    answered_by(clauses_until, (client, "SearchRandom"), asked).await
                }
                false => {
                    let shards = ats.iter().map(|at| c.identity(*at)).collect();
                    let asked = client.search(shards, terms(ats), clauses.clone(), rerank, flags);
                    answered_by(clauses_until, (client, "Search"), asked).await
                }
            };
            let ((lists, ages, failover), hints) = answered?;
            for (at, hints) in ats.iter().zip(hints) {
                self.groups.hints.heard_all(c.identity(*at), sent, hints);
            }
            let lists = (lists.into_iter()).map(|l| l.map(|l| (None, l))).collect();
            Ok::<(Searched, Vec<Option<u64>>, Vec<bool>), _>((lists, ages, failover))
        });
        // Each Shard's by its position, a Shard left out adding nothing.
        let n = c.shards.len();
        let mut views: Vec<Option<SearchView>> = (0..n).map(|_| None).collect();
        let mut lists = vec![unanswered(); n];
        // Each replicated Shard's Confirmation age, in milliseconds, and whether it answered
        // stale.
        let mut confirmed: Vec<Option<u64>> = vec![None; n];
        let mut failed_over = vec![false; n];
        let mut left_out = partial.then_some(&mut missing);
        // Every Node's failure is recorded before the first answers: two not reached in one round
        // are both passed over, where the second was asked again (thoth-ng-5eyq.107).
        let answers = route.iter().zip(join_all(rounds).await);
        let answers = answers.map(|((node, ats), found)| {
            let found = found.map_err(|e| {
                // This Node's group found failed through the transport stops it, as the check
                // above does without one.
                let failed_here = |at: &&usize| self.groups.failed_here(c.identity(**at));
                let e = match (node, ats.iter().find(failed_here)) {
                    (None, Some(at)) if matches!(e, ApiError::ShardFailed(_)) => {
                        self.failed(c, *at, e)
                    }
                    _ => e,
                };
                refused(ats, e)
            });
            (node, ats, found)
        });
        for (node, ats, found) in answers.collect::<Vec<_>>() {
            let Some((found, ages, failover)) = kept(&mut left_out, ats, found)? else {
                continue;
            };
            for (i, (at, searched)) in ats.iter().copied().zip(found).enumerate() {
                confirmed[at] = ages.get(i).copied().flatten();
                failed_over[at] = failover.get(i).copied().unwrap_or(false);
                let searched = searched.map_err(|e| failed(at, e));
                // This Node's Replica, held to its Freshness bound through the view taken.
                let searched = match (node, self.remote()) {
                    (None, None) if c.shards[at].replicated() => {
                        searched.and_then(|(view, lists)| {
                            let stale = asked_stale(shards_asked, at);
                            (confirmed[at], failed_over[at]) =
                                self.fresh_here(c.identity(at), &lists, stale)?;
                            Ok((view, lists))
                        })
                    }
                    _ => searched,
                };
                let searched = searched.map_err(|e| refused(&[at], e));
                if let Some(searched) = kept(&mut left_out, &[at], searched)? {
                    (views[at], lists[at]) = searched;
                }
            }
        }
        if missing.len() == n {
            return Err(ApiError::ShardUnavailable);
        }
        // Each later round adds the Shards it loses, and the search runs again without them.
        let mut lost = BTreeSet::new();
        // 2 and 3. Merged per clause, fused once: the window, which is `top_k` without a
        // rescore.
        let window = request.rescore.as_ref().map_or(request.top_k, |r| r.window);
        if !rerank && clauses.vector.is_some() {
            views = self
                .rerank_once(
                    (c, &route, &shards, passed),
                    clauses,
                    window,
                    views,
                    &mut lists,
                    (until, partial.then_some(&mut lost)),
                )
                .await?;
            if !lost.is_empty() {
                return Ok(Err(lost));
            }
        }
        let rrf_k = self.engine_config.search.rrf_k;
        let (mut ranking, mut score_kind) = rank(&lists, window, rrf_k);
        let at_of: HashMap<u32, usize> = (c.shards.iter().enumerate())
            .map(|(at, s)| (s.shard_id, at))
            .collect();
        // The rescore: each Shard scores its part of the fused window, a round by key
        // (`by_key`), here through the view that ranked it. MaxSim is absolute, so the Shards'
        // scores merge as they are, whichever Node scored them.
        if clauses.rescore.is_some() {
            let mut keys: Vec<Vec<DocKey>> = vec![Vec::new(); views.len()];
            for (key, _) in &ranking {
                keys[at_of[&key.origin_shard_id]].push(*key);
            }
            let here = clauses.clone();
            let scored;
            (views, scored) = self
                .by_key(
                    (c, &route, &shards, passed),
                    keys,
                    views,
                    partial.then_some(&mut lost),
                    |client, parts, terms| {
                        let asked = client.rescore(clauses.clone(), parts, terms);
                        answered_by(until, (client, "Rescore"), asked)
                    },
                    move |shard, view, keys| match view {
                        Some(view) => shard_ops::rescore(shard, view, here.clone(), keys),
                        None => shard_ops::rescore_by_key(shard, here.clone(), keys),
                    },
                )
                .await?;
            if !lost.is_empty() {
                return Ok(Err(lost));
            }
            ranking = scored.into_iter().flat_map(|(_, hits)| hits).collect();
            ranking.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            score_kind = "maxsim";
        }
        ranking.truncate(request.top_k);
        let start = (token.position as usize).min(ranking.len());
        let end = match request.page_size {
            Some(n) => (start + n).min(ranking.len()),
            None => ranking.len(),
        };
        let page = &ranking[start..end];
        // 4. The page's hits, each from its Shard through the view that ranked it, or by key:
        // one call to each Node holding some, all at once.
        let mut keys: Vec<Vec<DocKey>> = vec![Vec::new(); views.len()];
        for (key, _) in page {
            keys[at_of[&key.origin_shard_id]].push(*key);
        }
        let fields: Option<BTreeSet<String>> =
            (request.return_fields.clone()).map(BTreeSet::from_iter);
        let vectors: Option<BTreeSet<String>> =
            (request.return_vectors.clone()).map(BTreeSet::from_iter);
        let (fields, vectors) = (Arc::new(fields), Arc::new(vectors));
        let (mut sent, mut tasks) = (Vec::new(), Vec::new());
        for (node, ats) in &route {
            match node.as_ref().or(self.remote()) {
                Some(client) => {
                    let ats: Vec<usize> = (ats.iter().copied())
                        .filter(|at| !keys[*at].is_empty())
                        .collect();
                    if ats.is_empty() {
                        continue;
                    }
                    let parts = (ats.iter())
                        .map(|at| (c.identity(*at), std::mem::take(&mut keys[*at])))
                        .collect();
                    let fetch = client.fetch(parts, terms(&ats), vectors.is_none());
                    let fetch = answered_by(until, (client, "Fetch"), fetch);
                    sent.push(async move {
                        let read = fetch.await.map_err(|e| refused(&ats, e));
                        (ats, read)
                    });
                }
                None => {
                    for (shard, at) in shards.iter().zip(ats) {
                        let keys = std::mem::take(&mut keys[*at]);
                        if keys.is_empty() {
                            continue;
                        }
                        let view = views[*at].take();
                        let (shard, codec) = (Arc::clone(shard), Arc::clone(codec));
                        let (fields, vectors) = (Arc::clone(&fields), Arc::clone(&vectors));
                        let fetch = move || {
                            let read = thoth_engine::fs::for_search(|| match &view {
                                Some(view) => shard_ops::fetch(view, keys),
                                None => shard_ops::fetch_by_key(&shard, keys),
                            })?;
                            documents_of(&codec, (&fields, &vectors), read)
                        };
                        tasks.push((*at, tokio::task::spawn_blocking(fetch)));
                    }
                }
            }
        }
        let mut documents = HashMap::new();
        let mut out = partial.then_some(&mut lost);
        for (ats, read) in join_all(sent).await {
            let Some(read) = kept(&mut out, &ats, read)? else {
                continue;
            };
            for (at, read) in ats.into_iter().zip(read) {
                let read = read.and_then(|read| documents_of(codec, (&fields, &vectors), read));
                let read = read.map_err(|e| refused(&[at], failed(at, e)));
                documents.extend(kept(&mut out, &[at], read)?.unwrap_or_default());
            }
        }
        for (at, task) in tasks {
            let read = task.await.map_err(internal).and_then(|read| read);
            let read = read.map_err(|e| refused(&[at], failed(at, e)));
            documents.extend(kept(&mut out, &[at], read)?.unwrap_or_default());
        }
        if !lost.is_empty() {
            return Ok(Err(lost));
        }
        // A page ranked without other Shards than its token's would shift the ranking. Checked
        // once no round can lose another: a page whose clauses round reads a Shard lost later,
        // as its token's page lost it, is ranked without it all the same.
        let coverage = coverage(&missing);
        if request.pagination_token.is_some() && coverage != token.coverage {
            return Err(ApiError::CoverageChanged);
        }
        let hits = (page.iter())
            .filter_map(|(key, score)| {
                let document = documents.remove(key)?;
                Some(SearchHit {
                    document,
                    score: *score,
                })
            })
            .collect();
        // The Replica that answered each replicated Shard, for the next page to go back to.
        let answered = |at: usize| match missing.contains(&at) {
            true => 0,
            false => copies[at].map_or(0, |n| n.as_u128() as u64),
        };
        let next = Token {
            fingerprint: token.fingerprint,
            position: end as u32,
            seed: token.seed,
            coverage,
            copies: match (0..n).any(|at| answered(at) != 0) {
                true => (0..n).map(answered).collect(),
                false => Vec::new(),
            },
        };
        Ok(Ok(SearchResults {
            hits,
            pagination_token: (end < ranking.len()).then(|| next.encode()),
            score_kind,
            incomplete: lists.iter().any(|l| l.incomplete),
            freshness: (c.shards.iter().zip(&lists).enumerate())
                .filter(|(at, _)| !missing.contains(at))
                .map(|(at, (s, l))| ShardFreshness {
                    shard: s.shard_id,
                    indexed_seq: l.freshness.indexed_seq,
                    committed_seq: l.freshness.committed_seq,
                    visibility_seq: l.freshness.visibility_seq,
                    replica: copies[at],
                    confirmation_age_ms: confirmed[at].filter(|_| !failed_over[at]),
                })
                .collect(),
            partial: partial.then_some(!missing.is_empty()),
            coverage: partial.then(|| Coverage {
                shards_answered: n - missing.len(),
                shards_total: n,
            }),
            // Flagged whenever a Shard answered stale, so none is ever unflagged.
            failover: (request.allow_stale || failed_over.contains(&true)).then(|| {
                (c.shards.iter().zip(&lists).enumerate())
                    .filter(|(at, _)| failed_over[*at] && !missing.contains(at))
                    .map(|(at, (s, l))| Failover {
                        shard: s.shard_id,
                        replica: copies[at],
                        confirmation_age_ms: confirmed[at],
                        applied_seq: l.freshness.committed_seq,
                        indexed_seq: l.freshness.indexed_seq,
                        visibility_seq: l.freshness.visibility_seq,
                    })
                    .collect()
            }),
        }))
    }

    /// Whether this Node's Replica of replicated Shard `identity` may answer a search through
    /// a view covering what `lists` says, or answer it stale with `stale`
    /// ([`crate::groups::Groups::fresh`]): the age of its Confirmation, in milliseconds, and
    /// whether it answered stale.
    fn fresh_here(
        &self,
        identity: ShardIdentity,
        lists: &ClauseLists,
        stale: bool,
    ) -> Result<(Option<u64>, bool), ApiError> {
        let replica = self.groups.replica(identity)?;
        let host = self.service.shard(identity)?;
        self.groups.fresh(&replica, &host, &lists.freshness, stale)
    }

    /// The clauses round on this Node's `shards`, a function call, as one search; each view is
    /// kept for the later rounds unless they go by key. With `seeds`, the empty search's random
    /// sets, each Shard's from its seed.
    async fn clauses_here(
        &self,
        shards: Vec<Arc<ShardHost>>,
        seeds: Option<Vec<u64>>,
        clauses: Clauses,
        rerank: bool,
    ) -> Result<Searched, ApiError> {
        let (engine, by_key) = (self.engine.clone(), self.server.search_rounds_by_key);
        let task = tokio::task::spawn_blocking(move || {
            let searched = match seeds {
                Some(seeds) => engine
                    .search_each(shards.iter().zip(seeds).collect(), |(s, seed)| {
                        shard_ops::search_random(s, *seed, clauses.top_k)
                    }),
                None => shard_ops::search_shards(&engine, &shards, &clauses, rerank),
            };
            (searched.into_iter())
                .map(|s| s.map(|(view, l)| ((!by_key).then_some(view), l)))
                .collect()
        });
        task.await.map_err(|e| ApiError::Internal(e.to_string()))
    }

    /// The vector clause's rerank, once for a search of several Shards: their approximate
    /// candidates merged by code distance (comparable, the Collection's Shards sharing one
    /// Codebook, ADR-0015), the best `window` × `vector.rerank_factor` reranked, each into the
    /// vector list of the Shard that found it, a round by key (`by_key`), its calls answered by
    /// `until`, the Shards it loses added to `lost` with `allow_partial`. Reranked per Shard, a
    /// search read and scored that many per Shard (thoth-ng-s2ev.2).
    async fn rerank_once(
        &self,
        (c, route, shards, passed): (&Collection, &Route, &[Arc<ShardHost>], Passed<'_>),
        clauses: &Clauses,
        window: usize,
        views: Vec<Option<SearchView>>,
        lists: &mut [ClauseLists],
        (until, lost): (Instant, Option<&mut BTreeSet<usize>>),
    ) -> Result<Vec<Option<SearchView>>, ApiError> {
        let mut best: Vec<(DocKey, f32)> = (lists.iter_mut())
            .flat_map(|l| std::mem::take(&mut l.vector_candidates))
            .collect();
        if best.is_empty() {
            return Ok(views);
        }
        best.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
        best.truncate(window.saturating_mul(self.engine_config.vector.rerank_factor as usize));
        let at_of: HashMap<u32, usize> = (c.shards.iter().enumerate())
            .map(|(at, s)| (s.shard_id, at))
            .collect();
        let mut keys: Vec<Vec<DocKey>> = vec![Vec::new(); views.len()];
        for (key, _) in best {
            keys[at_of[&key.origin_shard_id]].push(key);
        }
        let here = clauses.clone();
        let (views, reranked) = self
            .by_key(
                (c, route, shards, passed),
                keys,
                views,
                lost,
                |client, parts, terms| {
                    let asked = client.rerank(clauses.clone(), parts, terms);
                    answered_by(until, (client, "Rerank"), asked)
                },
                move |shard, view, keys| match view {
                    Some(view) => shard_ops::rerank(shard, view, here.clone(), keys),
                    None => shard_ops::rerank_by_key(shard, here.clone(), keys),
                },
            )
            .await?;
        for (at, hits) in reranked {
            lists[at].vector.get_or_insert_default().extend(hits);
        }
        Ok(views)
    }

    /// A round by DocKey over `keys`, each Shard's by its position: one call, `send`, to each
    /// Node holding some, carrying each of its Shards' Primary term, all at once; this Node's
    /// part (`shards`, those `route` gives it, in order) by `here`, through the view that found
    /// it or by key, as one search in one turn, started first. Each Shard's answer, by its
    /// position; a Shard found failed here stops it. A replicated Shard's Replica, the one
    /// `passed` names, that fails the round for a reason of its own, as not reached, is passed
    /// over for another, the search run again from its clauses round ([`Coordinator::unrouted`]),
    /// its refusal recorded with `passed`'s.
    /// Otherwise a Node not reached fails the round, unless `lost` is set (`allow_partial`): the
    /// Shards that do not answer are added to it instead.
    async fn by_key<'a, T, F>(
        &'a self,
        (c, route, shards, passed): (&Collection, &'a Route, &[Arc<ShardHost>], Passed<'_>),
        mut keys: Vec<Vec<DocKey>>,
        mut views: Vec<Option<SearchView>>,
        mut lost: Option<&mut BTreeSet<usize>>,
        send: impl Fn(&'a ShardClient, Vec<(ShardIdentity, Vec<DocKey>)>, Vec<u64>) -> F,
        here: impl Fn(&ShardHost, Option<&SearchView>, Vec<DocKey>) -> Result<T, ApiError>
            + Send
            + Sync
            + 'static,
    ) -> Result<(Vec<Option<SearchView>>, Vec<(usize, T)>), ApiError>
    where
        T: Send + 'static,
        F: Future<Output = Result<Vec<Result<T, ApiError>>, ApiError>>,
    {
        let partial = lost.is_some();
        let refused = |ats: &[usize], e| self.unrouted(c, (passed, ats), partial, e);
        let (mut sent, mut local) = (Vec::new(), Vec::new());
        for (node, ats) in route {
            match node.as_ref().or(self.remote()) {
                Some(client) => {
                    let ats: Vec<usize> = (ats.iter().copied())
                        .filter(|at| !keys[*at].is_empty())
                        .collect();
                    if ats.is_empty() {
                        continue;
                    }
                    let parts = (ats.iter())
                        .map(|at| (c.identity(*at), std::mem::take(&mut keys[*at])))
                        .collect();
                    let terms = ats.iter().map(|at| c.shards[*at].primary_term).collect();
                    let answer = send(client, parts, terms);
                    let ours = node.is_none();
                    sent.push(async move {
                        let answer = answer.await.map_err(|e| refused(&ats, e));
                        (ours, ats, answer)
                    });
                }
                None => {
                    for (shard, at) in shards.iter().zip(ats) {
                        let keys = std::mem::take(&mut keys[*at]);
                        if !keys.is_empty() {
                            local.push((*at, Arc::clone(shard), keys));
                        }
                    }
                }
            }
        }
        let ours: Vec<usize> = local.iter().map(|(at, ..)| *at).collect();
        let task = (!local.is_empty()).then(|| {
            let (engine, views) = (self.engine.clone(), std::mem::take(&mut views));
            tokio::task::spawn_blocking(move || {
                let parts = (local.into_iter())
                    .map(|(at, shard, keys)| (at, shard, views[at].as_ref(), keys))
                    .collect();
                let answers = engine.search_each(parts, |(at, shard, view, keys)| {
                    (*at, here(shard, *view, keys.clone()))
                });
                (views, answers)
            })
        });
        let mut answers = Vec::new();
        for (ours, ats, answer) in join_all(sent).await {
            let Some(answer) = kept(&mut lost, &ats, answer)? else {
                continue;
            };
            for (at, answer) in ats.into_iter().zip(answer) {
                let answer = answer.map_err(|e| match ours {
                    true => self.failed(c, at, e),
                    false => e,
                });
                let answer = answer.map_err(|e| refused(&[at], e));
                answers.extend(kept(&mut lost, &[at], answer)?.map(|a| (at, a)));
            }
        }
        if let Some(task) = task {
            let answered;
            let internal = |e: tokio::task::JoinError| ApiError::Internal(e.to_string());
            (views, answered) = (task.await).map_err(|e| refused(&ours, internal(e)))?;
            for (at, answer) in answered {
                let answer = answer.map_err(|e| refused(&[at], self.failed(c, at, e)));
                answers.extend(kept(&mut lost, &[at], answer)?.map(|a| (at, a)));
            }
        }
        Ok((views, answers))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::coordinator::far;
    use serde_json::json;
    use std::path::Path;
    use std::time::{Duration, Instant};
    use thoth_engine::fs::RealFs;

    /// A Coordinator searching by key, whose Packs seal, and whose Segments are built from them,
    /// within a moment.
    fn open(dir: &Path) -> Arc<Coordinator> {
        tuned(dir, |_| {})
    }

    /// [`open`], its configuration changed by `tune`.
    fn tuned(dir: &Path, tune: fn(&mut Config)) -> Arc<Coordinator> {
        let mut config = Config::default();
        config.server.data_dir = dir.to_owned();
        // The test calls the coordinator directly, so no key is ever presented.
        for (file, name) in [
            (&mut config.server.management_key_file, "management.keys"),
            (&mut config.server.document_key_file, "document.keys"),
        ] {
            *file = dir.join(name);
            std::fs::write(&*file, "").unwrap();
        }
        config.engine.log.seal_age = Duration::from_millis(100);
        config.engine.log.maintenance_interval = Duration::from_millis(50);
        config.server.search_rounds_by_key = true;
        tune(&mut config);
        config.validate().unwrap();
        Arc::new(Coordinator::open(Arc::new(RealFs), &config).unwrap())
    }

    fn from<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> T {
        serde_json::from_value(value).unwrap()
    }

    /// A Server records its heartbeat as it starts its cluster, and keeps it when restarted with
    /// another setting: its groups, and a search's wait for a Shard that does not answer, run the
    /// Catalog's, the wait reckoned from the longest election timeout.
    #[test]
    fn a_search_waits_out_a_failover_at_the_catalog_s_heartbeat_not_its_node_s_setting() {
        let dir = tempfile::tempdir().unwrap();
        let first = tuned(dir.path(), |c| {
            c.server.replication_heartbeat = Duration::from_millis(300);
        });
        assert_eq!(first.catalog().replication_heartbeat_ms, Some(300));
        drop(first);
        let c = tuned(dir.path(), |c| {
            c.server.replication_heartbeat = Duration::from_secs(5);
        });
        assert_eq!(c.catalog().replication_heartbeat_ms, Some(300));
        let raft = c.groups.config();
        assert_eq!(raft.heartbeat_interval, 300);
        // No group started: a Node of one-copy Collections reports no timing to the Catalog.
        assert_eq!(c.groups.timing(), None);
        let probe = c.server.search_probe_interval;
        let waited = failover(&raft, [], probe);
        assert_eq!(waited, (Duration::from_millis(1_200 + 300) + probe) * 2);
        // At 1 s for both, 12 s; at a heartbeat of 100 ms and election timeouts reckoned from
        // 1 s, as a change rolls out, the longest election timeout counts, and so does another
        // Node's, whose group the Shard may be.
        let beats = |heartbeat_interval, election_timeout_max| openraft::Config {
            heartbeat_interval,
            election_timeout_max,
            ..Default::default()
        };
        let second = Duration::from_secs(1);
        assert_eq!(
            failover(&beats(1_000, 4_000), [], second),
            Duration::from_secs(12)
        );
        let rolling = failover(&beats(100, 4_000), [], second);
        assert_eq!(rolling, Duration::from_millis(10_200));
        let elsewhere = Timing {
            heartbeat_ms: 100,
            election_ms: 2_000,
        };
        let longer = failover(&beats(100, 4_000), [&elsewhere], second);
        assert_eq!(longer, Duration::from_millis(18_200));
    }

    /// Finding 2 of the review: a search before any group starts decides nothing (nor does a
    /// route's wait): the first group to start takes the timing the Catalog gives then, once
    /// committed, not the one of the search's moment.
    #[test]
    fn a_node_that_searched_before_its_first_group_starts_it_at_the_timing_of_then() {
        let dir = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let c = tuned(dir.path(), |c| {
            c.server.replication_heartbeat = Duration::from_millis(300);
        });
        let decl = json!({ "name": "notes", "shards": 1, "fields": { "title": { "text": {} } } });
        c.create("default", from(decl), far()).unwrap();
        let request: SearchRequest = from(json!({ "text": { "query": "note" }, "top_k": 1 }));
        rt.block_on(c.search(("default", "notes"), request))
            .unwrap();
        assert_eq!(c.groups.config().heartbeat_interval, 300);
        let set = crate::catalog::Change::ReplicationHeartbeat { ms: 500 };
        c.catalog.commit(set).unwrap();
        assert_eq!(c.groups.decided().heartbeat_interval, 500);
        assert_eq!(c.groups.timing(), Some(Timing::of(500)));
        let in_use = c.catalog().heartbeats_in_use.get(&c.catalog.id()).copied();
        assert_eq!(in_use, Some(Timing::of(500)), "committed before it runs it");
    }

    /// thoth-ng-yyyx.136: a round past twice the cap waits for a place given back, and waits
    /// no longer than the request deadline, refused then; a search this Node coordinates is
    /// refused at once past the cap.
    #[test]
    fn a_round_waits_for_a_place_up_to_the_request_deadline_and_a_search_is_refused_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let c = tuned(dir.path(), |config| {
            config.server.max_searches_in_flight = 1;
            config.server.request_deadline = Duration::from_millis(300);
            config.server.ingest_wait = Duration::from_millis(100);
        });
        rt.block_on(async {
            let first = c.round_slot().await.unwrap();
            assert_eq!(c.search_slot().err(), Some(ApiError::TooManySearches));
            let second = c.round_slot().await.unwrap();
            // Past twice the cap: refused at the request deadline, not before.
            let start = Instant::now();
            assert_eq!(c.round_slot().await.err(), Some(ApiError::TooManySearches));
            assert!(start.elapsed() >= Duration::from_millis(300));
            // Given a place back while it waits, it takes it.
            let waiting = c.round_slot();
            let give_back = async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                drop(first);
            };
            let (third, ()) = tokio::join!(waiting, give_back);
            assert!(third.is_ok());
            drop((second, third));
            assert!(c.search_slot().is_ok());
        });
    }

    /// Over HTTP nothing runs between two rounds of one search, so the rounds are driven here
    /// as the coordinator runs them: the clauses, then the rerank, rescore and fetch by key. A
    /// document replaced between two of them was missing from the answer, as unmarked: its new
    /// Revision is not ranked (thoth-ng-5eyq.119). Each round reads the Revisions ranked, as a
    /// search of the Shards of one Node does through its one view.
    #[test]
    fn a_candidate_that_dies_after_the_clauses_round_is_kept_by_each_later_round() {
        let dir = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let c = open(dir.path());
        let tokens = json!({ "dims": 2, "metric": "inner_product", "max_vectors": 1 });
        let decl = json!({ "name": "notes", "fields": {
            "title": { "text": {} },
            "embedding": { "vector": { "dims": 2, "metric": "l2" } },
            "tokens": { "multi_vector": tokens }
        }});
        c.create("default", from(decl), far()).unwrap();
        for i in 0..4 {
            let pk = format!("doc-{i}");
            let document = json!({ "fields": { "title": format!("note {i}") },
                "vectors": { "embedding": [1.0, i], "tokens": [[1.0, i]] } });
            let put = c.put_document(("default", "notes", &pk), None, from(document));
            rt.block_on(put).unwrap();
        }
        let request: SearchRequest = from(json!({
            "text": { "query": "note" },
            "vector": { "field": "embedding", "values": [1.0, 0.0] },
            "rescore": { "field": "tokens", "query_vectors": [[1.0, 0.0]], "window": 4 },
            "top_k": 4
        }));
        let search = || rt.block_on(c.search(("default", "notes"), request.clone()));
        let started = Instant::now();
        while search().unwrap().hits.len() < 4 {
            assert!(started.elapsed() < Duration::from_secs(60), "indexing");
            std::thread::sleep(Duration::from_millis(20));
        }
        let catalog = c.catalog.snapshot();
        let notes = c.active(&catalog, "default", "notes").unwrap();
        let codec = c.codec(notes).unwrap();
        let clauses = clauses(&codec, &request, &c.engine_config.text_index).unwrap();
        let shard = &c.service.shard(notes.identity(0)).unwrap();

        // The clauses round: its DocKeys are all that is kept of it.
        let (view, lists) = shard_ops::search_clauses(shard, clauses.clone(), true, None).unwrap();
        drop(view);
        let keys: Vec<DocKey> = lists.text.unwrap().iter().map(|h| h.0).collect();
        assert_eq!(keys.len(), 4);
        // One replaced, one deleted.
        let dead = [b"doc-0", b"doc-1"].map(|pk| {
            let found = shard_ops::get(shard, pk).unwrap();
            found.unwrap().doc_key
        });
        let replacing = json!({ "fields": { "title": "note anew" },
            "vectors": { "embedding": [1.0, 0.0], "tokens": [[1.0, 0.0]] } });
        let replaced = c.put_document(("default", "notes", "doc-0"), None, from(replacing));
        rt.block_on(replaced).unwrap();
        rt.block_on(c.delete_document(("default", "notes", "doc-1"), None))
            .unwrap();
        let started = Instant::now();
        while dead
            .iter()
            .any(|k| shard.shard.search_view().is_current(*k).unwrap())
        {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "the replacement and the delete show"
            );
            std::thread::sleep(Duration::from_millis(20));
        }

        // Each later round takes a view of its own, in which both candidates are dead.
        let ranked: BTreeSet<DocKey> = keys.iter().copied().collect();
        let reranked = shard_ops::rerank_by_key(shard, clauses.clone(), keys.clone()).unwrap();
        let rescored = shard_ops::rescore_by_key(shard, clauses.clone(), keys.clone()).unwrap();
        let fetched = shard_ops::fetch_by_key(shard, keys).unwrap();
        let of = |keys: Vec<DocKey>| keys.into_iter().collect::<BTreeSet<_>>();
        assert_eq!(of(reranked.iter().map(|h| h.0).collect()), ranked);
        assert_eq!(of(rescored.iter().map(|h| h.0).collect()), ranked);
        let fetched = fetched.iter().filter(|(_, r)| r.is_some());
        assert_eq!(of(fetched.map(|(k, _)| *k).collect()), ranked);
        // And the next search has the one replaced, once, and not the one deleted.
        let pks: Vec<String> = (search().unwrap().hits.into_iter())
            .map(|h| h.document.pk)
            .collect();
        assert_eq!(pks.len(), 3);
        assert!(!pks.contains(&"doc-1".to_owned()), "{pks:?}");
    }

    /// thoth-ng-5eyq.11: a token naming no Replica encodes as before, 40 or 56 hex digits, and
    /// one of before decodes naming none; one naming Replicas gives 16 digits to each Shard, and
    /// no other length decodes.
    #[test]
    fn a_token_naming_no_replica_encodes_as_before_and_one_naming_replicas_round_trips() {
        let token = |coverage, copies| Token {
            fingerprint: 0x0123_4567_89ab_cdef,
            position: 7,
            seed: 0xfeed,
            coverage,
            copies,
        };
        let before = "0123456789abcdef00000007000000000000feed";
        assert_eq!(token(0, Vec::new()).encode(), before);
        assert_eq!(token(9, Vec::new()).encode(), format!("{before}{:016x}", 9));
        // Golden, as 0.0.4 writes it: the coverage, then each Shard's Replica, 16 digits each.
        let naming = "0123456789abcdef00000007000000000000feed0000000000000000\
                      0000000000000000ffffffffffffffff0000000000000003";
        assert_eq!(token(0, vec![0, u64::MAX, 3]).encode(), naming);
        assert_eq!(Token::decode(naming), Some(token(0, vec![0, u64::MAX, 3])));
        for coverage in [0, 9] {
            let t = token(coverage, Vec::new());
            assert_eq!(Token::decode(&t.encode()), Some(t));
            let t = token(coverage, vec![0, u64::MAX, 3]);
            assert_eq!(t.encode().len(), 56 + 3 * 16);
            assert_eq!(Token::decode(&t.encode()), Some(t));
        }
        let long = token(0, vec![1; TOKEN_COPIES + 1]).encode();
        for refused in [
            &before[..39],
            &format!("{before}0"),
            &format!("{before}{:017x}", 1),
            &long,
        ] {
            assert_eq!(Token::decode(refused), None, "{}", refused.len());
        }
    }

    /// thoth-ng-5eyq.11: a pagination token of before, written as the server wrote it before a
    /// token could name Replicas, still pages a search of a Collection of one copy.
    #[test]
    fn a_pagination_token_of_before_still_pages() {
        let dir = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let c = open(dir.path());
        let decl = json!({ "name": "notes", "shards": 2, "fields": { "title": { "text": {} } } });
        c.create("default", from(decl), far()).unwrap();
        for i in 0..8 {
            let (pk, document) = (format!("doc-{i}"), json!({ "fields": { "title": "note" } }));
            rt.block_on(c.put_document(("default", "notes", &pk), None, from(document)))
                .unwrap();
        }
        let whole: SearchRequest = from(json!({ "text": { "query": "note" }, "top_k": 8 }));
        let search = |request: &SearchRequest| {
            let found = rt.block_on(c.search(("default", "notes"), request.clone()));
            found.unwrap()
        };
        let started = Instant::now();
        while search(&whole).hits.len() < 8 {
            assert!(started.elapsed() < Duration::from_secs(60), "indexing");
            std::thread::sleep(Duration::from_millis(20));
        }
        let pks = |found: &SearchResults| -> Vec<String> {
            (found.hits.iter()).map(|h| h.document.pk.clone()).collect()
        };
        let ranked = pks(&search(&whole));
        let mut paged = whole.clone();
        paged.page_size = Some(3);
        let first = search(&paged).pagination_token.unwrap();
        assert_eq!(first.len(), 40, "{first}");
        let fingerprint = fingerprint("notes", &paged);
        paged.pagination_token = Some(format!("{fingerprint:016x}{:08x}{:016x}", 3, 42));
        assert_eq!(pks(&search(&paged)), ranked[3..6]);
    }

    /// thoth-ng-5eyq.12: a request without `allow_stale` serializes, so fingerprints and answers,
    /// as before the option existed; with it, a Collection without a Replication group answers the same hits and
    /// an empty `failover`; and a page's token is the same request's alone, the option included.
    #[test]
    fn allow_stale_leaves_a_request_without_it_as_before_and_a_shard_without_a_replication_group_unchanged(
    ) {
        let dir = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let c = open(dir.path());
        let decl = json!({ "name": "notes", "shards": 2, "fields": { "title": { "text": {} } } });
        c.create("default", from(decl), far()).unwrap();
        for i in 0..8 {
            let (pk, document) = (format!("doc-{i}"), json!({ "fields": { "title": "note" } }));
            rt.block_on(c.put_document(("default", "notes", &pk), None, from(document)))
                .unwrap();
        }
        let whole: SearchRequest = from(json!({ "text": { "query": "note" }, "top_k": 8 }));
        let search =
            |request: &SearchRequest| rt.block_on(c.search(("default", "notes"), request.clone()));
        let started = Instant::now();
        while search(&whole).unwrap().hits.len() < 8 {
            assert!(started.elapsed() < Duration::from_secs(60), "indexing");
            std::thread::sleep(Duration::from_millis(20));
        }
        let encoded = serde_json::to_value(&whole).unwrap();
        assert!(encoded.get("allow_stale").is_none(), "{encoded}");
        let stale = SearchRequest {
            allow_stale: true,
            ..whole.clone()
        };
        let pks = |found: &SearchResults| -> Vec<String> {
            (found.hits.iter()).map(|h| h.document.pk.clone()).collect()
        };
        let (fresh, flagged) = (search(&whole).unwrap(), search(&stale).unwrap());
        assert_eq!(pks(&fresh), pks(&flagged));
        assert!(fresh.failover.is_none());
        assert!(flagged.failover.is_some_and(|f| f.is_empty()));
        let page = |request: &SearchRequest| SearchRequest {
            page_size: Some(3),
            ..request.clone()
        };
        let mut next = page(&stale);
        next.pagination_token = search(&page(&whole)).unwrap().pagination_token;
        assert!(matches!(search(&next), Err(ApiError::InvalidRequest(_))));
    }

    /// thoth-ng-5eyq.64: a Shard every Replica of which refused for a reason waiting does not
    /// mend is answered at once, a load shed first, else the last Replica's internal error; one
    /// that refused for another reason, or was not asked, is waited for.
    #[test]
    fn a_shard_whose_every_replica_refused_unmended_is_answered_at_once() {
        let shard = ShardIdentity {
            tenant_id: 1,
            collection_id: 1,
            shard_id: 1,
        };
        let rs = [Uuid::from_u128(1), Uuid::from_u128(2)];
        let replicas = BTreeSet::from(rs);
        let internal = |cause: &str| ApiError::Internal(cause.into());
        let last =
            |refused: [ApiError; 2]| (rs.map(|r| (shard, r)).into_iter().zip(refused)).collect();
        let answer = |refused, from| unmended(&last(refused), shard, &replicas, from);
        let (one, two) = (internal("one"), internal("two"));
        assert_eq!(answer([one.clone(), two.clone()], rs[1]), Some(two.clone()));
        assert_eq!(answer([one.clone(), two.clone()], rs[0]), Some(one.clone()));
        let shed = ApiError::Overloaded;
        assert_eq!(
            answer([one.clone(), shed.clone()], rs[0]),
            Some(shed.clone())
        );
        let busy = ApiError::TooManySearches;
        assert_eq!(answer([busy.clone(), shed], rs[0]), Some(busy));
        assert_eq!(
            answer([one.clone(), ApiError::ShardUnavailable], rs[0]),
            None
        );
        let asked = HashMap::from([((shard, rs[0]), one)]);
        assert_eq!(unmended(&asked, shard, &replicas, rs[0]), None);
        // thoth-ng-5eyq.26.3: a definition none of them has built yet, at once too; and so once
        // every Replica reached refused so, the others not reached, whichever refused last.
        let building = ApiError::IndexNotReady("building".into());
        let both = [building.clone(), building.clone()];
        assert_eq!(answer(both, rs[0]), Some(building.clone()));
        for unreached in [
            ApiError::NotReached,
            ApiError::ShardUnavailable,
            ApiError::Deadline,
            ApiError::ShardFailed("failed".into()),
        ] {
            let refused = [building.clone(), unreached.clone()];
            assert_eq!(answer(refused.clone(), rs[1]), Some(building.clone()));
            assert_eq!(answer(refused, rs[0]), Some(building.clone()));
        }
        // But not while one reached may answer once fresh, nor with none of them building.
        let fresh = ApiError::NotEligible {
            shard,
            from: rs[1],
            why: "no Confirmation".into(),
        };
        assert_eq!(answer([building.clone(), fresh], rs[0]), None);
        let unreached = [ApiError::ShardUnavailable, ApiError::Deadline];
        assert_eq!(answer(unreached, rs[0]), None);
    }

    /// thoth-ng-5eyq.103: each Replica of a Shard having refused, one that refused as not fresh so
    /// long ago that it is passed over no more is asked fresh once more, then each stale but those
    /// not reached a moment ago, by this search since it paused or by another: one it did not reach
    /// before a pause, only not fresh for another search since, is asked, and so is one whose Node
    /// answered that it does not serve.
    #[test]
    fn once_each_replica_refused_some_are_asked_again_fresh_then_all_but_the_unreached_stale() {
        let dir = tempfile::tempdir().unwrap();
        let node = open(dir.path());
        let shard = ShardIdentity {
            tenant_id: 1,
            collection_id: 7,
            shard_id: 1,
        };
        let [x, y, z] = [1, 2, 3].map(Uuid::from_u128);
        let replicas = BTreeSet::from([x, y, z]);
        let not_fresh = |from| ApiError::NotEligible {
            shard,
            from,
            why: "not fresh".into(),
        };
        let mut last = Last::from([
            ((shard, x), ApiError::NotReached),
            ((shard, y), not_fresh(y)),
            ((shard, z), not_fresh(z)),
        ]);
        let none_left = |asked: &mut Asked, last: &Last| {
            asked.none_left((shard, &replicas), (&node.groups, None), last, true)
        };
        // `z` refused last, a moment ago; `y` longer than a probe interval ago.
        node.groups.avoid(shard, z, None, Some(true));
        let mut asked = Asked {
            refused: BTreeSet::from([y, z]),
            ..Asked::default()
        };
        assert!(
            !none_left(&mut asked, &last) && asked.ask == Ask::Fresh,
            "`x` is left"
        );
        asked.refused.insert(x);
        assert!(!none_left(&mut asked, &last) && asked.ask == Ask::FreshAgain);
        assert_eq!(asked.refused, BTreeSet::from([x, z]), "`y` fresh again");
        node.groups.avoid(shard, y, None, Some(true));
        asked.refused.insert(y);
        assert!(!none_left(&mut asked, &last) && asked.ask == Ask::Stale);
        assert_eq!(asked.refused, BTreeSet::from([x]), "`x` not reached");
        asked.refused.extend([y, z]);
        assert!(none_left(&mut asked, &last), "each refused stale too");
        asked.paused();
        assert!(asked.refused.is_empty() && asked.ask == Ask::Stale);
        // `x` refused before a pause, and since then another search.
        for (reached, out) in [(true, BTreeSet::new()), (false, BTreeSet::from([x]))] {
            node.groups.avoid(shard, x, None, Some(reached));
            let mut asked = Asked {
                refused: BTreeSet::from([y, z]),
                ..Asked::default()
            };
            assert!(!none_left(&mut asked, &last) && asked.ask == Ask::Stale);
            assert_eq!(asked.refused, out, "reached by the other: {reached}");
        }
        // One whose Node answered is asked stale, whatever it said; none reached, none is.
        for (said, none) in [
            (ApiError::ShardUnavailable, false),
            (ApiError::ShardFailed("failed".into()), false),
            (ApiError::Deadline, false),
            (ApiError::NotReached, true),
        ] {
            for r in replicas.iter() {
                last.insert((shard, *r), said.clone());
            }
            let mut asked = Asked {
                refused: replicas.clone(),
                ..Asked::default()
            };
            assert_eq!(none_left(&mut asked, &last), none, "{said:?}");
        }
    }

    /// thoth-ng-5eyq.103: a Node not reached refuses every Shard a round asked of it, and each is
    /// worked out then: with the last Replica of two, both are asked stale next, or neither has one
    /// left. Before, the one the round did not name first was asked fresh once more. And one of them
    /// whose refusals waiting does not mend answers the search at once, whichever it is.
    #[test]
    fn a_round_s_refusal_is_counted_for_every_shard_asked_there() {
        let dir = tempfile::tempdir().unwrap();
        let node = open(dir.path());
        let decl = json!({ "name": "notes", "shards": 2, "fields": { "title": { "text": {} } } });
        node.create("default", from(decl), far()).unwrap();
        let catalog = node.catalog();
        let mut c = (catalog.collection(node.server.tenant.id, "notes"))
            .unwrap()
            .clone();
        let [x, y] = [1, 2].map(Uuid::from_u128);
        for s in &mut c.shards {
            s.data_replicas = BTreeSet::from([x, y]);
        }
        let of = (&*node.groups, None);
        let said = |by_x: ApiError| {
            let both = |at| [((c.identity(at), x), by_x.clone())];
            let gone = |at| [((c.identity(at), y), ApiError::NotReached)];
            Last::from_iter([both(0), both(1), gone(0), gone(1)].concat())
        };
        let refusing = |from| BTreeMap::from([(0, from), (1, from)]);
        for allow_stale in [true, false] {
            let mut asked = AskedShards::new();
            let last = said(ApiError::ShardUnavailable);
            let mut by =
                |from| refused_by(&mut asked, (&c, &refusing(from)), of, &last, allow_stale);
            assert_eq!(by(x), Ok(BTreeSet::new()), "`y` is left");
            let over = match allow_stale {
                true => BTreeSet::new(),
                false => BTreeSet::from([0, 1]),
            };
            assert_eq!(by(y), Ok(over), "{allow_stale}");
            if allow_stale {
                assert!(asked_stale(&asked, 0) && asked_stale(&asked, 1));
                let last = said(ApiError::ShardUnavailable);
                let by = refused_by(&mut asked, (&c, &refusing(x)), of, &last, true);
                assert_eq!(by, Ok(BTreeSet::from([0, 1])), "refused stale too");
            }
        }
        let internal = ApiError::Internal("one".into());
        let mut last = said(ApiError::ShardUnavailable);
        for r in [x, y] {
            last.insert((c.identity(1), r), internal.clone());
        }
        let mut asked = AskedShards::new();
        let at_once = refused_by(&mut asked, (&c, &refusing(y)), of, &last, true);
        assert_eq!(at_once, Err(internal));
    }

    /// thoth-ng-5eyq.107: a round two Nodes did not answer records the refusal of each, so that the
    /// search asks neither again. Before, it ended at the first by its route, and the other was
    /// asked once more, its 2 s with it.
    #[test]
    fn a_round_two_nodes_did_not_answer_records_the_refusal_of_each() {
        let dir = tempfile::tempdir().unwrap();
        let node = open(dir.path());
        let decl = json!({ "name": "notes", "shards": 2, "fields": { "title": { "text": {} } } });
        node.create("default", from(decl), far()).unwrap();
        let mut catalog = (*node.catalog()).clone();
        let mut c = (catalog.collection(node.server.tenant.id, "notes"))
            .unwrap()
            .clone();
        let gone = [1, 2].map(Uuid::from_u128);
        for (s, n) in c.shards.iter_mut().zip(gone) {
            s.data_replicas = BTreeSet::from([n]);
            let mut record = catalog.nodes[&node.node_id()].clone();
            record.addr.cluster = Some(n.to_string());
            catalog.nodes.insert(n, record);
        }
        let request: SearchRequest =
            from(json!({ "text": { "query": "search" }, "top_k": 10, "allow_partial": true }));
        let codec = node.codec(&c).unwrap();
        let clauses = clauses(&codec, &request, &node.engine_config.text_index).unwrap();
        let token = Token {
            fingerprint: 0,
            position: 0,
            seed: 0,
            coverage: 0,
            copies: Vec::new(),
        };
        let search = (&codec, &request, &clauses, &token, (far(), far()));
        let (none, asked, why) = (BTreeSet::new(), AskedShards::new(), Refusals::default());
        let round = node.rounds(&catalog, &c, search, (&none, &asked, &why));
        let found = tokio::runtime::Runtime::new().unwrap().block_on(round);
        assert!(
            matches!(&found, Err(ApiError::NotPrimaryReplica { from, .. }) if *from == gone[0]),
            "{found:?}"
        );
        let refused = [0, 1].map(|at| ((c.identity(at), gone[at]), ApiError::NotReached));
        assert_eq!(*lock(&why), HashMap::from(refused));
    }

    /// thoth-ng-5eyq.103: only a call that no answer came back for within its time says that its
    /// Node was not reached: any answer says that it was, and a call cut by its search's own bound
    /// says neither.
    #[test]
    fn a_node_is_not_reached_only_by_a_call_that_failed_within_its_time() {
        // Never sent between Nodes: were it, a Node would read it as the Shard unavailable.
        let mut sent = Vec::new();
        ciborium::into_writer(&ApiError::NotReached, &mut sent).unwrap();
        let read: ApiError = ciborium::from_reader(&sent[..]).unwrap();
        assert_eq!(read, ApiError::ShardUnavailable);
        assert_eq!(reached(&ApiError::NotReached, true), Some(false));
        assert_eq!(reached(&ApiError::NotReached, false), None);
        for answered in [
            ApiError::ShardUnavailable,
            ApiError::ShardFailed("failed".into()),
            ApiError::Deadline,
            ApiError::Internal("one".into()),
        ] {
            assert_eq!(reached(&answered, true), Some(true), "{answered:?}");
            assert_eq!(reached(&answered, false), Some(true), "{answered:?}");
        }
    }

    /// thoth-ng-5eyq.26.1: below the level of the release that adds it, a search's round asks no
    /// Shard to answer stale.
    #[test]
    fn a_round_asks_no_shard_to_answer_stale_below_the_replication_level() {
        let mut catalog = Catalog {
            level: Some(Level(0, 0, 3)),
            ..Default::default()
        };
        let asked = |ask| Asked {
            ask,
            ..Asked::default()
        };
        let asked = AskedShards::from([(0, asked(Ask::FreshAgain)), (1, asked(Ask::Stale))]);
        assert_eq!(stale_of(&catalog, &asked, &[0, 1]), Vec::<bool>::new());
        catalog.level = Some(Level::REPLICATION);
        assert_eq!(stale_of(&catalog, &asked, &[0, 1]), [false, true]);
        assert_eq!(stale_of(&catalog, &asked, &[0]), Vec::<bool>::new());
    }

    /// thoth-ng-5eyq.26.3: a search's round asks a Node for the readiness hints of a replicated
    /// Shard only when the routing Node holds no Replica of it, and never below the level, so a
    /// Node holding a Replica of each Shard, which hears its probes, is sent none.
    #[test]
    fn a_round_asks_readiness_hints_only_of_a_replicated_shard_the_routing_node_holds_none_of() {
        let n = Uuid::from_u128;
        let mut catalog = Catalog {
            level: Some(Level(0, 0, 3)),
            ..Default::default()
        };
        let mut shards = crate::catalog::shard_ranges(3);
        shards[0].data_replicas = BTreeSet::from([n(1), n(2), n(3)]);
        shards[1].data_replicas = BTreeSet::from([n(2), n(3), n(4)]);
        shards[2].place(n(2));
        let c = Collection {
            tenant_id: 1,
            name: "hinted".into(),
            id: n(9),
            state: crate::catalog::CollectionState::Active,
            shards,
            fields: BTreeMap::new(),
            dropped_fields: BTreeSet::new(),
            field_ids: None,
            active: Vec::new(),
            reported: BTreeMap::new(),
            codebooks: BTreeMap::new(),
            version: 1,
            data_replicas: 3,
            search_replicas: None,
            activation_replicas: None,
        };
        let ats = [0, 1, 2];
        assert_eq!(hints_of(&catalog, (&c, n(1)), &ats), Vec::<bool>::new());
        catalog.level = Some(Level::REPLICATION);
        assert_eq!(hints_of(&catalog, (&c, n(1)), &ats), [false, true, false]);
        assert_eq!(hints_of(&catalog, (&c, n(2)), &ats), Vec::<bool>::new());
        assert_eq!(hints_of(&catalog, (&c, n(1)), &[0]), Vec::<bool>::new());
    }

    /// thoth-ng-5eyq.26.11: a Replica of a replicated Shard that holds no definition of a field
    /// this Node's Catalog declares (`NotIndexed`: its Node has not aligned the alter yet) is
    /// passed over as one that has not built it, recorded as `index_not_ready`; a Shard of one
    /// copy still answers it as the request's own, 400.
    #[test]
    fn a_replica_holding_no_definition_of_a_declared_field_is_passed_over_and_a_shard_of_one_copy_answers_400(
    ) {
        let dir = tempfile::tempdir().unwrap();
        let coordinator = open(dir.path());
        let n = Uuid::from_u128;
        let mut shards = crate::catalog::shard_ranges(2);
        shards[0].data_replicas = BTreeSet::from([n(1), n(2), n(3)]);
        shards[1].place(n(1));
        let c = Collection {
            tenant_id: 1,
            name: "behind".into(),
            id: n(9),
            state: crate::catalog::CollectionState::Active,
            shards,
            fields: BTreeMap::new(),
            dropped_fields: BTreeSet::new(),
            field_ids: None,
            active: Vec::new(),
            reported: BTreeMap::new(),
            codebooks: BTreeMap::new(),
            version: 1,
            data_replicas: 3,
            search_replicas: None,
            activation_replicas: None,
        };
        let not_indexed = || ApiError::NotIndexed("field `title` has no text definition".into());
        let (copies, why): ([Option<Uuid>; 2], Refusals) = ([Some(n(2)), None], Default::default());
        let passed = coordinator.unrouted(&c, ((&copies, &why), &[0]), false, not_indexed());
        assert!(matches!(passed, ApiError::NotPrimaryReplica { from, .. } if from == n(2)));
        let recorded = why.lock().unwrap().get(&(c.identity(0), n(2))).cloned();
        assert!(
            matches!(recorded, Some(ApiError::IndexNotReady(_))),
            "{recorded:?}"
        );
        let one_copy = coordinator.unrouted(&c, ((&copies, &why), &[1]), false, not_indexed());
        assert!(matches!(one_copy, ApiError::NotIndexed(_)), "{one_copy:?}");
    }

    /// thoth-ng-5eyq.26.3: a readiness hint is judged on the text and filter definitions a search
    /// reads: the active one of each field its text clause or its filter names, however deep,
    /// and no other.
    #[test]
    fn a_search_reads_the_active_definitions_of_the_fields_its_clauses_name() {
        use thoth_engine::search::FilterValue;
        let def = |field_id, kind| IndexDefinition { field_id, kind };
        let text = |field_id| def(field_id, IndexKind::Text(Default::default()));
        let vector = IndexKind::Vector {
            dims: 4,
            metric: thoth_format::Metric::Cosine,
        };
        let active = vec![
            text(1),
            def(2, IndexKind::Filter),
            text(3),
            def(4, IndexKind::Filter),
            def(5, vector),
        ];
        let c = Collection {
            tenant_id: 1,
            name: "read".into(),
            id: Uuid::from_u128(9),
            state: crate::catalog::CollectionState::Active,
            shards: Vec::new(),
            fields: BTreeMap::new(),
            dropped_fields: BTreeSet::new(),
            field_ids: None,
            active: active.clone(),
            reported: BTreeMap::new(),
            codebooks: BTreeMap::new(),
            version: 1,
            data_replicas: 3,
            search_replicas: None,
            activation_replicas: None,
        };
        let eq = Filter::Eq {
            field_id: 2,
            value: FilterValue::Int(1),
        };
        let deep = Filter::Not(Box::new(Filter::In {
            field_id: 2,
            values: Vec::new(),
        }));
        let clauses = Clauses {
            text: Some(TextQuery {
                text: "word".into(),
                fields: vec![FieldBoost {
                    field_id: 1,
                    boost: 1.0,
                }],
            }),
            vector: Some((5, vec![1.0; 4], None)),
            filter: Some(Filter::Or(vec![Filter::And(vec![eq]), deep])),
            rescore: None,
            top_k: 10,
            active: None,
        };
        let ids = |defs: &[IndexDefinition]| defs.iter().map(|d| d.definition_id()).collect();
        let read: Vec<u64> = ids(&active[..2]);
        assert_eq!(reads(&c, &clauses), read);
        let vector_only = Clauses {
            text: None,
            filter: None,
            ..clauses
        };
        assert_eq!(reads(&c, &vector_only), Vec::<u64>::new());
    }

    /// thoth-ng-5eyq.26.1: a Node's shard service, as the network between Nodes reaches it
    /// (`ShardService::handler`), answers its Replica's `NotPrimaryReplica` as `Misrouted` below
    /// the level of the release that adds it, which a Node of an earlier release reads; as it is
    /// once the level is raised. No cluster holds a replicated Shard below that level, so the
    /// test makes its one Shard replicated by hand, its Replica starting.
    #[test]
    fn the_shard_service_sends_not_primary_replica_as_misrouted_below_the_replication_level() {
        use crate::host::CollectionHost;
        use crate::shard_service::{Call, ShardRequest, ShardResponse};
        let dir = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        // A new Server held for an operator's raise: no cluster level.
        let c = tuned(dir.path(), |c| {
            c.server.raise_cluster_level = crate::config::RaiseClusterLevel::Manual;
        });
        let decl = json!({ "name": "notes", "shards": 1, "fields": {} });
        c.create("default", from(decl), far()).unwrap();
        let catalog = c.catalog();
        assert_eq!(catalog.level, None);
        let identity = catalog.collections[0].identity(0);
        let id = catalog.collections[0].id;
        {
            let mut hosts = lock(&c.hosts);
            let held = hosts.remove(&id).unwrap();
            let shard = Arc::clone(&held.shards[0].shard);
            let (fields, codec) = (Arc::clone(&held.fields), Arc::clone(&held.codec));
            drop(held);
            let schema = (&[][..], Vec::new(), &[][..], true);
            let host = ShardHost::over(shard, &c.engine_config, (identity, true), schema).unwrap();
            let shards = vec![Arc::new(host)];
            let host = CollectionHost {
                fields,
                codec,
                shards,
            };
            hosts.insert(id, Arc::new(host));
        }
        c.groups.starting(identity);
        let served = Arc::clone(&c.service).handler();
        // A Primary term the Catalog does not give it: refused as one of one copy, it goes to
        // the Replica, which names no Primary Replica yet.
        let get = ShardRequest::Get {
            shard: identity,
            primary_term: 7,
            pk: b"doc-1".to_vec(),
        };
        let mut request = Vec::new();
        ciborium::into_writer(&Call::ShardOp(&get), &mut request).unwrap();
        let answer = |request: &[u8]| {
            let answer = rt.block_on(served(request.to_vec()));
            ciborium::from_reader::<Result<ShardResponse, ApiError>, _>(&answer[..]).unwrap()
        };
        let version = c.catalog().version;
        assert_eq!(answer(&request), Err(ApiError::Misrouted(version)));
        rt.block_on(c.raise_level()).unwrap();
        assert!(c.catalog().at_least(Level::REPLICATION));
        let refused = answer(&request);
        assert!(
            matches!(refused, Err(ApiError::NotPrimaryReplica { shard, .. }) if shard == identity),
            "{refused:?}"
        );
    }
}
