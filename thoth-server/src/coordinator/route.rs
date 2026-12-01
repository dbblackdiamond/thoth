//! Routing a shard op to the Node that serves it (clustering design section 6.1): a write, a
//! get or a Delete job's op goes to the Node holding its Shard's Primary Replica as this Node's
//! Catalog places it, a function call when that is this Node and a message through the
//! transport otherwise, and it carries the Shard's Primary term as that Catalog gives it. A Node
//! that does not hold the Replica at that Primary term refuses, naming its Catalog version; the
//! call is routed again once this Node's Catalog holds that version, and sent once more.
use super::*;
use crate::catalog::ShardRange;
use crate::shard_service::{self, ShardRequest, ShardResponse};
use crate::transport::{Handler, Network, Transport};
use std::sync::{OnceLock, Weak};
use thoth_engine::log::{Appended, ShardIdentity};

/// Whether Node `node` holds the Primary Replica of Shard `s` as `catalog` places it. A Node
/// alone in its Catalog holds every Shard, whatever its Placement names.
pub(crate) fn holds_primary(catalog: &Catalog, s: &ShardRange, node: Uuid) -> bool {
    catalog.nodes.len() < 2 || s.primary_replica == Some(node)
}

/// Where a shard op goes.
pub(crate) enum To {
    /// This Node, which hosts the Shard: a function call.
    Here(Arc<ShardHost>),
    /// Another Node, through the transport.
    Node(ShardClient),
}

/// The Collection of Shard `identity` in `catalog`, if active, and the Shard's position in it.
fn locate(catalog: &Catalog, identity: ShardIdentity) -> Option<(&Collection, usize)> {
    let c = (catalog.collections.iter())
        .find(|c| c.id.as_u128() == identity.collection_id && c.state == CollectionState::Active)?;
    let at = (c.shards.iter()).position(|s| s.shard_id == identity.shard_id)?;
    Some((c, at))
}

impl Coordinator {
    /// Where an op that Shard `at` of `c`'s Primary Replica serves goes, as `catalog` places it,
    /// with the Primary term it carries. 503 for a Shard with no Primary Replica, for one placed
    /// here and not open, and for one on a Node the Catalog has no cluster address for.
    pub(crate) fn primary(
        &self,
        catalog: &Catalog,
        c: &Collection,
        at: usize,
    ) -> Result<(To, u64), ApiError> {
        let s = &c.shards[at];
        let to = match holds_primary(catalog, s, self.node_id()) {
            true => To::Here(self.service.shard(c.identity(at))?),
            false => {
                let node = s.primary_replica.and_then(|n| catalog.nodes.get(&n));
                let address = node.and_then(|n| n.addr.cluster.as_deref());
                let address = address.ok_or(ApiError::ShardUnavailable)?;
                To::Node(ShardClient::new(self.catalog.transport(), address))
            }
        };
        Ok((to, s.primary_term))
    }

    /// The codec of `c`'s declared fields: its host's, or, on a Node holding none of its Shards,
    /// one from the Catalog's field ids. 503 for a Collection of before whose field dictionary
    /// the Catalog does not record yet.
    pub(crate) fn codec(&self, c: &Collection) -> Result<Arc<Codec>, ApiError> {
        if let Some(host) = lock(&self.hosts).get(&c.id) {
            return Ok(Arc::clone(&host.codec));
        }
        let ids = c.declared_ids().ok_or(ApiError::ShardUnavailable)?;
        Ok(Arc::new(Codec::new(&c.fields, &ids)))
    }

    /// Appends `mutations` as one Batch on Shard `at` of `c`, at its Primary Replica under its
    /// Primary term, both as `catalog` gives them (clustering design section 6.4).
    pub(crate) async fn append(
        &self,
        catalog: &Catalog,
        (c, at): (&Collection, usize),
        op_id: Vec<u8>,
        mutations: Vec<RecordBody>,
        wait: Duration,
    ) -> Result<Appended, ApiError> {
        let identity = c.identity(at);
        let (to, primary_term) = self.primary(catalog, c, at)?;
        let client = match to {
            To::Node(client) => client,
            To::Here(shard) => {
                let appended = match self.remote() {
                    Some(remote) => {
                        (remote.append(identity, primary_term, op_id, mutations, wait)).await
                    }
                    None => shard_ops::append(&shard, primary_term, op_id, mutations, wait).await,
                };
                return appended.map_err(|e| self.failed(c, at, e));
            }
        };
        let request = ShardRequest::append(identity, primary_term, op_id, mutations, wait)?;
        self.rerouted(client, request).await?.appended()
    }

    /// The answer to the op `request` makes for Shard `at` of `c` under the Primary term
    /// `catalog` gives, from the Node `catalog` places its Primary Replica on: this Node's shard
    /// service, or another Node's, sent once more on a stale route ([`Coordinator::rerouted`]).
    /// A Delete job's ops go this way (clustering design section 6.4).
    pub(crate) async fn on_primary(
        &self,
        catalog: &Catalog,
        c: &Collection,
        at: usize,
        request: impl FnOnce(ShardIdentity, u64) -> ShardRequest,
    ) -> Result<ShardResponse, ApiError> {
        let (to, primary_term) = self.primary(catalog, c, at)?;
        let request = request(c.identity(at), primary_term);
        let answer = match (to, self.remote()) {
            (To::Node(client), _) => return self.rerouted(client, request).await,
            (To::Here(_), Some(remote)) => remote.call(&request).await,
            (To::Here(_), None) => self.service.serve(request).await,
        };
        answer.map_err(|e| self.failed(c, at, e))
    }

    /// `request`, an op its Shard's Primary Replica serves, sent to `client`, the Node this
    /// Node's Catalog places that Replica on. Refused there, it is sent once more, once this
    /// Node's Catalog holds the version the refusal named, to the Node that Catalog then places
    /// the Replica on and under the Primary term it then gives, this Node's a function call; a
    /// second refusal, or a Catalog that does not reach the version within the request deadline,
    /// is a 503. Safe for a write: its Op id deduplicates it (clustering design section 6.1).
    pub(crate) async fn rerouted(
        &self,
        client: ShardClient,
        mut request: ShardRequest,
    ) -> Result<ShardResponse, ApiError> {
        let version = match self.sent(&client, &request).await {
            Err(ApiError::Misrouted(version)) => version,
            answer => return answer,
        };
        let catalog = self.catalog_at(version).await?;
        let (identity, primary_term) = request.primary_term().expect("a Primary Replica's op");
        let (c, at) = locate(&catalog, identity).ok_or(ApiError::ShardUnavailable)?;
        let (to, term) = self.primary(&catalog, c, at)?;
        *primary_term = term;
        let answer = match to {
            To::Here(_) => (self.service.serve(request).await).map_err(|e| self.failed(c, at, e)),
            To::Node(client) => self.sent(&client, &request).await,
        };
        answer.map_err(|e| match e {
            ApiError::Misrouted(_) => ApiError::ShardUnavailable,
            e => e,
        })
    }

    /// `request` sent to `client`. A Node that does not answer within the request deadline
    /// leaves a write's outcome unknown, as the deadline does.
    async fn sent(
        &self,
        client: &ShardClient,
        request: &ShardRequest,
    ) -> Result<ShardResponse, ApiError> {
        let answer = tokio::time::timeout(self.server.request_deadline, client.call(request));
        answer.await.unwrap_or(Err(ApiError::Deadline))
    }

    /// This Node's Catalog once it holds `version`, waited for up to the request deadline; 503
    /// if it does not by then.
    async fn catalog_at(&self, version: u64) -> Result<Arc<Catalog>, ApiError> {
        let until = Instant::now() + self.server.request_deadline;
        loop {
            let catalog = self.catalog.snapshot();
            if catalog.version >= version {
                return Ok(catalog);
            }
            if Instant::now() >= until {
                return Err(ApiError::ShardUnavailable);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Answers a shard op another Node sent ([`ShardService::serve`]). A Shard the op finds
    /// failed stops this Node, as a request made here does.
    async fn serve_shard(&self, mut request: ShardRequest) -> Result<ShardResponse, ApiError> {
        let shard = request.primary_term().map(|(identity, _)| identity);
        let answer = self.service.serve(request).await;
        if let (Err(e @ ApiError::ShardFailed(_)), Some(identity)) = (&answer, shard) {
            let catalog = self.catalog.snapshot();
            if let Some((c, at)) = locate(&catalog, identity) {
                self.failed(c, at, e.clone());
            }
        }
        answer
    }
}

/// A Node's side of the network between Nodes that serves, beside what its Catalog serves
/// there, the shard ops the other Nodes send its Coordinator, once that is open. A Node starting
/// or stopped answers them 503.
pub(super) struct ShardOps {
    pub(super) network: Arc<dyn Network>,
    pub(super) coordinator: Arc<OnceLock<Weak<Coordinator>>>,
}

impl Network for ShardOps {
    fn serve(&self, address: &str, rest: Handler) {
        let coordinator = Arc::clone(&self.coordinator);
        let serve = move |request| {
            // Held while the op runs, as a request's call holds it.
            let coordinator = coordinator.get().and_then(Weak::upgrade);
            async move {
                let coordinator = coordinator.ok_or(ApiError::ShardUnavailable)?;
                coordinator.serve_shard(request).await
            }
        };
        self.network
            .serve(address, shard_service::handler(serve, rest));
    }

    fn transport(&self, address: &str) -> Arc<dyn Transport> {
        self.network.transport(address)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::CollectionDecl;
    use crate::transport::Faults;
    use serde_json::json;
    use std::path::Path;
    use thoth_engine::fs::RealFs;

    /// A Node over `dir` on `network`, holding the tests' cluster key.
    fn open(dir: &Path, network: &Arc<InMemoryNetwork>) -> Arc<Coordinator> {
        let mut config = Config::default();
        config.server.data_dir = dir.to_owned();
        config.server.request_deadline = Duration::from_secs(5);
        // The test calls the coordinator directly, so no key is ever presented.
        for (file, name) in [
            (&mut config.server.management_key_file, "management.keys"),
            (&mut config.server.document_key_file, "document.keys"),
        ] {
            *file = dir.join(name);
            std::fs::write(&*file, "").unwrap();
        }
        config.server.cluster_key_file = dir.join("cluster.key");
        std::fs::write(&config.server.cluster_key_file, "cluster-key").unwrap();
        config.server.max_shards_per_collection = 4;
        config.validate().unwrap();
        Coordinator::open_on(Arc::new(RealFs), &config, Arc::clone(network)).unwrap()
    }

    fn put(c: &Coordinator, collection: &Collection, pk: &str) -> RecordBody {
        let document = serde_json::from_value(json!({ "fields": { "title": pk } })).unwrap();
        RecordBody::Put(c.codec(collection).unwrap().put(pk, document).unwrap())
    }

    #[test]
    fn a_call_on_a_stale_route_is_refused_and_sent_once_more_where_the_named_version_places_it() {
        let network = InMemoryNetwork::new(0, Faults::default());
        let dirs: Vec<_> = (0..4).map(|_| tempfile::tempdir().unwrap()).collect();
        let nodes: Vec<_> = dirs.iter().map(|d| open(d.path(), &network)).collect();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let ids: Vec<Uuid> = nodes.iter().map(|n| n.node_id()).collect();
        for node in &nodes[1..] {
            rt.block_on(node.join(ids[0].to_string())).unwrap();
        }
        let decl = json!({ "name": "notes", "shards": 4, "fields": { "title": {} } });
        let decl: CollectionDecl = serde_json::from_value(decl).unwrap();
        rt.block_on(nodes[0].create_collection("default", decl))
            .unwrap();
        // Node 1 routes a write to Shard `at`, held by Node 2, from a Catalog of its own that
        // places it on Node 3.
        let (a, catalog) = (&nodes[1], nodes[1].catalog());
        let tenant = a.server.tenant.id;
        let c = catalog.collection(tenant, "notes").unwrap();
        let at = (c
            .shards
            .iter()
            .position(|s| s.primary_replica == Some(ids[2])))
        .unwrap();
        let mut stale = (*catalog).clone();
        let i = stale.collections.iter().position(|s| s.id == c.id).unwrap();
        stale.collections[i].shards[at].primary_replica = Some(ids[3]);
        let wait = Duration::from_secs(5);
        let append = |op_id: &str, pk: &str| {
            let mutations = vec![put(a, c, pk)];
            let c = (&stale.collections[i], at);
            a.append(&stale, c, op_id.into(), mutations, wait)
        };
        // Node 3 refuses; Node 1 routes it again by its own Catalog, to Node 2.
        let appended = rt.block_on(append("op-1", "doc-1")).unwrap();
        assert!(!appended.deduped);
        let shard = nodes[2].service.shard(c.identity(at)).unwrap();
        assert!(shard.shard.get(b"doc-1").unwrap().is_some());

        // Node 1 no longer hears the Leader, Node 0, and lacks a change Node 3 holds: refused
        // naming that version, it waits until it holds it too, once healed.
        network.partition(&ids[1].to_string(), &ids[0].to_string());
        rt.block_on(nodes[0].drain(ids[3], true)).unwrap();
        let version = nodes[0].catalog().version;
        while nodes[3].catalog().version < version {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(a.catalog().version < version);
        let healing = Arc::clone(&network);
        let healer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            healing.heal();
        });
        let start = Instant::now();
        let appended = rt.block_on(append("op-2", "doc-2")).unwrap();
        assert!(start.elapsed() >= Duration::from_millis(300));
        assert!(!appended.deduped);
        assert!(a.catalog().version >= version);
        healer.join().unwrap();
        // The same write through another Node, routed by its own Catalog: deduplicated.
        let (d, mutations) = (&nodes[3], vec![put(a, c, "doc-2")]);
        let routed = d.catalog();
        let again = d.append(&routed, (c, at), "op-2".into(), mutations, wait);
        let again = rt.block_on(again).unwrap();
        assert_eq!((again.ack, again.deduped), (appended.ack, true));
    }
}
