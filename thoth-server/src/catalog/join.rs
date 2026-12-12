//! A Node joins a cluster (clustering design section 13): one call on the Node that joins,
//! naming the cluster address of any Node of the cluster, which passes it on to the Leader. The
//! Leader adds it as a non-voter, and it takes the cluster's Catalog in place of its own, which
//! must hold no Collection. The Leader then seats the voters the add makes due
//! ([`raft::seat_voters`]); the join does not wait for it.
//!
//! Its steps, and what a cut at each leaves:
//!
//! 1. Ask the Node named whether its cluster would add this one: not a member already (a member
//!    answers at once, so the call is safe to repeat). The Node named refuses the call itself
//!    unless both hold the same cluster key, as it refuses any. No write.
//! 2. Mark the join under way in `join`. A cut before the mark is durable leaves the Node a
//!    cluster of one, as it was: no other Node has heard of it.
//! 3. Drop its own Raft state, then mark that done. A cut before then drops it again at the
//!    start; no other Node has heard of it yet either.
//! 4. Ask again, to be added. The Leader adds it to the membership, a Catalog change.
//! 5. Wait until the Catalog it applies, the cluster's, lists it; then remove the mark.
//!
//! From step 2 on, a start with the mark finishes the join from where it stopped, and fails if
//! the cluster does not answer within the wait: a Node the Leader added must not start a cluster
//! of its own.
use super::*;
use crate::raft::{Join, JoinAnswer};
use crate::transport::Transport;
use openraft::async_runtime::WatchReceiver;
use std::time::Duration;

pub(super) const JOIN: &str = "join";

/// A join under way, as `join` holds it until the Node holds the cluster's Catalog.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Joining {
    /// The cluster address of the Node the join named.
    pub(crate) address: String,
    /// Whether the Node's own Raft state is dropped, so what its data directory holds now is
    /// the cluster's.
    pub(crate) dropped: bool,
}

fn refused(why: &str) -> CatalogError {
    CatalogError::JoinRefused(why.into())
}

impl CatalogStore {
    /// Joins the cluster of the Node at the cluster address `address`, and returns once this
    /// Node holds the cluster's Catalog, as a non-voter until the Leader promotes it. Refused if
    /// the two Nodes do not hold
    /// the same cluster key, or this Node holds a Collection or is a member of another cluster;
    /// nothing is changed then. A member of that cluster already succeeds at once. A join under
    /// way, one that did not finish, is finished whatever `address` names. Blocking.
    pub fn join(&self, address: &str) -> Result<(), CatalogError> {
        let (fs, dir) = (&*self.local.fs, &self.local.dir);
        if let Some(joining) = raft::load(fs, dir, JOIN)? {
            return self.finish_join(joining);
        }
        let (ask, transport) = (self.ask(false)?, self.transport());
        match self.local.block_on(raft::ask(&*transport, address, &ask)) {
            JoinAnswer::Member => return Ok(()),
            JoinAnswer::Welcome => {}
            JoinAnswer::Refused(why) => return Err(CatalogError::JoinRefused(why)),
            JoinAnswer::Retry(why) => return Err(CatalogError::Unavailable(why)),
        }
        let catalog = self.snapshot();
        if !catalog.collections.is_empty() {
            return Err(refused("this Node holds a Collection"));
        }
        if catalog.nodes.keys().any(|id| *id != self.local.id) {
            return Err(refused("this Node is a member of another cluster"));
        }
        let joining = Joining {
            address: address.to_owned(),
            dropped: false,
        };
        raft::save(fs, dir, (JOIN, "join"), &joining)?;
        self.finish_join(joining)
    }

    /// Steps 3 to 5 of a join, from where it stopped.
    pub(super) fn finish_join(&self, mut joining: Joining) -> Result<(), CatalogError> {
        let (fs, dir) = (&*self.local.fs, &self.local.dir);
        if !joining.dropped {
            let stopped = self.local.block_on(self.raft().shutdown());
            stopped.map_err(raft_error)?;
            // The entry the log is applied through first, then the log: a snapshot without its
            // log opens, a purged log without its snapshot does not, nor that entry without it.
            let names = fs.list(dir)?;
            for name in [raft::COMMITTED, raft::LOG, raft::SNAPSHOT] {
                if names.iter().any(|n| n == name) {
                    fs.remove(&dir.join(name))?;
                }
            }
            fs.sync_dir(dir)?;
            // The cluster's Catalog replaces this one, whose versions it does not continue.
            self.local.reconciled.send_replace(0);
            joining.dropped = true;
            raft::save(fs, dir, (JOIN, "join"), &joining)?;
            *lock(&self.group) = self.local.start()?;
        }
        let ask = self.ask(true)?;
        let (transport, raft, id) = (self.transport(), self.raft(), self.local.id);
        self.local.block_on(async {
            let deadline = tokio::time::Instant::now() + WAIT;
            let late = |why: String| match tokio::time::Instant::now() >= deadline {
                true => Err(CatalogError::Unavailable(why)),
                false => Ok(()),
            };
            loop {
                match raft::ask(&*transport, &joining.address, &ask).await {
                    JoinAnswer::Member => break,
                    JoinAnswer::Refused(why) => return Err(CatalogError::JoinRefused(why)),
                    JoinAnswer::Welcome => late("not added".into())?,
                    JoinAnswer::Retry(why) => late(why)?,
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            // Added: the cluster's Catalog arrives, and lists this Node once it holds the
            // change that added it.
            while !self.snapshot().nodes.contains_key(&id) {
                if let Err(e) = &raft.metrics().borrow_watched().running_state {
                    return Err(raft_error(e));
                }
                late("the cluster's Catalog did not arrive".into())?;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok(())
        })?;
        fs.remove(&dir.join(JOIN))?;
        fs.sync_dir(dir)?;
        let version = self.snapshot().version;
        tracing::info!(node = %id, address = joining.address, version, "the Node joined the cluster");
        Ok(())
    }

    /// The join this Node sends: to be added, or only asking whether it would be. Its network
    /// sends the cluster key with it.
    fn ask(&self, add: bool) -> Result<Join, CatalogError> {
        if self.local.cluster.key.is_none() {
            return Err(refused(
                "this Node has no cluster key: set `server.cluster_key_file`",
            ));
        }
        Ok(Join {
            id: self.local.id.as_u128(),
            addr: self.local.addr.clone(),
            add,
            forwarded: false,
        })
    }

    pub(crate) fn transport(&self) -> Arc<dyn Transport> {
        let name = self.local.addr.cluster.as_deref().unwrap_or_default();
        self.local.cluster.network.transport(name)
    }
}
