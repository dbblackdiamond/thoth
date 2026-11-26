//! Search, query then fetch (design section 9.3): each Shard's clause lists through one view
//! per Shard, merged per clause by native score, fused once, then only the page's hits fetched
//! through the same views. Pages are stateless: each reruns the ranking for `top_k` and its
//! token holds the position reached and a fingerprint of the request. The empty search (no
//! clause, no filter) draws a random set from each Shard instead, from a seed the token keeps.
use super::{ApiError, Coordinator, Held, SEARCHES_IN_FLIGHT};
use crate::catalog::Collection;
use crate::codec::{rows, values, Codec, Document, VectorIn};
use crate::filter::FilterIn;
use crate::host::CollectionHost;
use crate::shard_ops::{self, Clauses};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use thoth_engine::config::TextIndexConfig;
use thoth_engine::hybrid::rrf;
use thoth_engine::log::SearchView;
use thoth_engine::search::{ClauseLists, FieldBoost, Rescore, TextBound, TextQuery};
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
    pub freshness: Vec<ShardFreshness>,
}

#[derive(Debug, Serialize)]
pub struct SearchHit {
    #[serde(flatten)]
    pub document: Document,
    pub score: f64,
}

/// What one Shard's part of a search covered (the engine's `Freshness`).
#[derive(Debug, Serialize)]
pub struct ShardFreshness {
    pub shard: u32,
    pub indexed_seq: u64,
    pub committed_seq: u64,
    pub visibility_seq: u64,
}

/// Where a page starts, for the request of `fingerprint`; `seed` is the empty search's.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Token {
    fingerprint: u64,
    position: u32,
    seed: u64,
}

impl Token {
    fn encode(&self) -> String {
        format!(
            "{:016x}{:08x}{:016x}",
            self.fingerprint, self.position, self.seed
        )
    }

    fn decode(text: &str) -> Option<Self> {
        if text.len() != 40 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        Some(Self {
            fingerprint: u64::from_str_radix(&text[..16], 16).ok()?,
            position: u32::from_str_radix(&text[16..24], 16).ok()?,
            seed: u64::from_str_radix(&text[24..], 16).ok()?,
        })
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

impl Coordinator {
    /// Searches a Collection: up to `top_k` hits, or the page of them the token names.
    pub async fn search(
        &self,
        (tenant, collection): (&str, &str),
        request: SearchRequest,
    ) -> Result<SearchResults, ApiError> {
        let catalog = self.catalog.snapshot();
        let (c, host) = self.hosted(&catalog, tenant, collection)?;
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
            },
            Some(text) => Token::decode(text)
                .filter(|t| t.fingerprint == fingerprint && t.position as usize <= request.top_k)
                .ok_or_else(|| {
                    ApiError::InvalidRequest(
                        "the pagination token was not issued for this request".into(),
                    )
                })?,
        };
        let clauses = clauses(&host.codec, &request, limits)?;
        check_returned(&host.codec, &request)?;
        let _permit = self
            .searches
            .try_acquire()
            .map_err(|_| ApiError::TooManySearches)?;
        let _in_flight = Held::new(metrics::gauge!(SEARCHES_IN_FLIGHT), 1.0);
        let internal = |e: tokio::task::JoinError| ApiError::Internal(e.to_string());
        // 1. Each Shard's clause lists, through one view per Shard, at once. The empty search
        // draws each Shard's random set from the token's seed, so its pages slice one ranking.
        let empty = clauses.text.is_none() && clauses.vector.is_none() && clauses.filter.is_none();
        if empty && clauses.rescore.is_some() {
            return refuse("a rescore needs a `text`, `vector` or `filter` clause".into());
        }
        // As one search: one turn, its Shards on this thread and the free rerank readers.
        // Several Shards leave the vector clause's rerank to `rerank_once`.
        let rerank = host.shards.len() == 1;
        let (engine, shards, seed) = (self.engine.clone(), host.shards.clone(), token.seed);
        let task = tokio::task::spawn_blocking({
            let clauses = clauses.clone();
            move || {
                // The text lists merge by score, cut at the window: the Shards prune together.
                let bound = (shards.len() > 1 && clauses.text.is_some()).then(TextBound::new);
                if !empty && !rerank {
                    // The Shards' clause work from one pool, under the one turn this takes.
                    let pooled = |_: &()| {
                        shard_ops::search_clauses_pooled(&shards, &clauses, bound.as_ref())
                    };
                    return engine.search_each(vec![()], pooled).pop().expect("one");
                }
                let shards = shards.into_iter().enumerate().collect();
                engine.search_each(shards, |(at, shard)| match empty {
                    true => shard_ops::search_random(
                        shard,
                        seed.wrapping_add(*at as u64),
                        clauses.top_k,
                    ),
                    false => {
                        shard_ops::search_clauses(shard, clauses.clone(), rerank, bound.as_ref())
                    }
                })
            }
        });
        let (mut views, mut lists) = (Vec::new(), Vec::new());
        for (at, searched) in task.await.map_err(internal)?.into_iter().enumerate() {
            let (view, l) = searched.map_err(|e| self.failed(c, at, e))?;
            views.push(Some(view));
            lists.push(l);
        }
        // 2 and 3. Merged per clause, fused once: the window, which is `top_k` without a
        // rescore.
        let window = request.rescore.as_ref().map_or(request.top_k, |r| r.window);
        if !rerank && clauses.vector.is_some() {
            views = self
                .rerank_once(c, &host, &clauses, window, views, &mut lists)
                .await?;
        }
        let rrf_k = self.engine_config.search.rrf_k;
        let (mut ranking, mut score_kind) = rank(&lists, window, rrf_k);
        let at_of: HashMap<u32, usize> = (c.shards.iter().enumerate())
            .map(|(at, s)| (s.shard_id, at))
            .collect();
        // The rescore: each Shard scores its part of the fused window through the view that
        // ranked it. MaxSim is absolute, so the Shards' scores merge as they are.
        if clauses.rescore.is_some() {
            let mut keys: Vec<Vec<DocKey>> = vec![Vec::new(); views.len()];
            for (key, _) in &ranking {
                keys[at_of[&key.origin_shard_id]].push(*key);
            }
            // As one search too: one turn for every Shard's part.
            let (engine, shards, clauses) =
                (self.engine.clone(), host.shards.clone(), clauses.clone());
            let rescore = move || {
                let parts = (keys.into_iter().enumerate())
                    .filter(|(_, keys)| !keys.is_empty())
                    .map(|(at, keys)| (at, views[at].as_ref().expect("ranked"), keys))
                    .collect();
                let scored = engine.search_each(parts, |(at, view, keys)| {
                    let scored =
                        shard_ops::rescore(&shards[*at], view, clauses.clone(), keys.clone());
                    (*at, scored)
                });
                (views, scored)
            };
            let scored;
            (views, scored) = tokio::task::spawn_blocking(rescore)
                .await
                .map_err(internal)?;
            ranking.clear();
            for (at, scored) in scored {
                ranking.extend(scored.map_err(|e| self.failed(c, at, e))?);
            }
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
        // 4. The page's hits, each from its Shard through the view that ranked it.
        let mut keys: Vec<Vec<DocKey>> = vec![Vec::new(); views.len()];
        for (key, _) in page {
            keys[at_of[&key.origin_shard_id]].push(*key);
        }
        let fields: Option<BTreeSet<String>> =
            (request.return_fields.clone()).map(BTreeSet::from_iter);
        let vectors: Option<BTreeSet<String>> =
            (request.return_vectors.clone()).map(BTreeSet::from_iter);
        let (fields, vectors) = (Arc::new(fields), Arc::new(vectors));
        let tasks: Vec<_> = (keys.into_iter().enumerate())
            .filter(|(_, keys)| !keys.is_empty())
            .map(|(at, keys)| {
                let view = views[at].take().expect("one fetch per Shard");
                let (host, fields, vectors) =
                    (Arc::clone(&host), Arc::clone(&fields), Arc::clone(&vectors));
                let fetch = move || {
                    let read = thoth_engine::fs::for_search(|| shard_ops::fetch(&view, keys))?;
                    let mut documents = Vec::with_capacity(read.len());
                    for (key, revision) in read {
                        // Pinned by the view, so always there; a cluster's newer view may miss it.
                        let Some(revision) = revision else { continue };
                        let mut document = host.codec.document(&revision, vectors.is_some())?;
                        if let Some(names) = &*fields {
                            document.fields.retain(|name, _| names.contains(name));
                        }
                        if let (Some(names), Some(of)) = (&*vectors, &mut document.vectors) {
                            of.retain(|name, _| names.contains(name));
                        }
                        documents.push((key, document));
                    }
                    Ok::<_, ApiError>(documents)
                };
                (at, tokio::task::spawn_blocking(fetch))
            })
            .collect();
        let mut documents = HashMap::new();
        for (at, task) in tasks {
            let read = task
                .await
                .map_err(internal)?
                .map_err(|e| self.failed(c, at, e))?;
            documents.extend(read);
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
        let next = Token {
            position: end as u32,
            ..token
        };
        self.stats.record_search();
        Ok(SearchResults {
            hits,
            pagination_token: (end < ranking.len()).then(|| next.encode()),
            score_kind,
            incomplete: lists.iter().any(|l| l.incomplete),
            freshness: (c.shards.iter().zip(&lists))
                .map(|(s, l)| ShardFreshness {
                    shard: s.shard_id,
                    indexed_seq: l.freshness.indexed_seq,
                    committed_seq: l.freshness.committed_seq,
                    visibility_seq: l.freshness.visibility_seq,
                })
                .collect(),
        })
    }

    /// The vector clause's rerank, once for a search of several Shards: their approximate
    /// candidates merged by code distance (comparable, the Collection's Shards sharing one
    /// Codebook, ADR-0015), the best `window` × `vector.rerank_factor` reranked, each through the
    /// view of the Shard that found it, into that Shard's vector list. Reranked per Shard, a
    /// search read and scored that many per Shard (thoth-ng-s2ev.2).
    async fn rerank_once(
        &self,
        c: &Collection,
        host: &CollectionHost,
        clauses: &Clauses,
        window: usize,
        views: Vec<Option<SearchView>>,
        lists: &mut [ClauseLists],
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
        // As one search too: one turn for every Shard's part.
        let (engine, shards, clauses) = (self.engine.clone(), host.shards.clone(), clauses.clone());
        let rerank = move || {
            let parts = (keys.into_iter().enumerate())
                .filter(|(_, keys)| !keys.is_empty())
                .map(|(at, keys)| (at, views[at].as_ref().expect("searched"), keys))
                .collect();
            let reranked = engine.search_each(parts, |(at, view, keys)| {
                let reranked = shard_ops::rerank(&shards[*at], view, clauses.clone(), keys.clone());
                (*at, reranked)
            });
            (views, reranked)
        };
        let (views, reranked) = tokio::task::spawn_blocking(rerank)
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))?;
        for (at, hits) in reranked {
            let hits = hits.map_err(|e| self.failed(c, at, e))?;
            lists[at].vector.get_or_insert_default().extend(hits);
        }
        Ok(views)
    }
}
