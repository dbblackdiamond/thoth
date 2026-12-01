//! One Codebook version across Nodes (clustering design section 7.3). For each vector
//! definition of a Collection one Node trains: the one holding the Primary Replica of the
//! Collection's lowest-numbered Shard ([`Catalog::trainer`]), so nothing is elected. It asks
//! every Shard what it holds and samples each, through the shard ops sent to whichever Node
//! holds its Primary Replica; trains the version above every Shard's floor; writes the file and
//! offers it; and names the version and the file's hash in the Catalog, one change
//! ([`Change::Codebook`]). Every Node holding a Replica of the Collection then copies the file
//! ([`file_copy::fetch`], which checks its hash) from that Node, else from another placed on the
//! Collection, installs the version on each Replica it holds below it, and offers the file in
//! turn: a Node that needs the version later copies it from any Node that holds it, the trainer
//! lost or gone.
//!
//! A Node's thread `thoth-trainer-codebooks` does both, off the lock Catalog changes hold: at
//! its start, after each change the Node applies, and every `vector.trainer_interval`. Each
//! step is idempotent, so a cut at any of them is finished by a later look: a file written and
//! not named is named as it is, a file named is offered again, a Replica below the version
//! named installs it.
use super::dropping::remove_tree;
use super::*;
use crate::catalog::CodebookVersion;
use crate::file_copy;
use crate::raft;
use crate::shard_service::ShardResponse;
use std::path::{Path, PathBuf};
use std::sync::mpsc::sync_channel;
use thoth_engine::fs::FsError;
use thoth_engine::vector::{sample_size, Held, VectorError, VectorIndex};

/// Where a Node keeps the Codebook files it trained or copied, in its data directory: one
/// directory per Collection, a file per definition and version.
const CODEBOOKS: &str = "codebooks";

/// What a look at one Collection's definition did not finish, and why.
type Look<T> = Result<T, String>;

/// The name a Codebook's file is offered under.
fn offered_name(collection: Uuid, definition: u64, version: u64) -> String {
    format!("codebook/{collection}/{definition}/{version}")
}

/// The whole file at `path`.
fn read_whole(fs: &dyn Fs, path: &Path) -> Result<Vec<u8>, FsError> {
    let file = fs.open(path)?;
    let mut bytes = vec![0; file.len() as usize];
    file.read_at(0, &mut bytes)?;
    Ok(bytes)
}

impl Coordinator {
    /// Starts the Node's Codebook thread. It holds the Coordinator only while it looks, and
    /// ends once the Coordinator is dropped or stops.
    pub(super) fn start_codebooks(self: &Arc<Self>) {
        let (wake, woken) = sync_channel(1);
        *lock(&self.codebooks) = Some(wake);
        let this = Arc::downgrade(self);
        let v = &self.engine_config.vector;
        let every = match v.trainer_interval.is_zero() {
            true => Duration::from_secs(1),
            false => v.trainer_interval,
        };
        let nice = self.engine_config.cpu.background_nice;
        let looks = move || {
            thoth_engine::cores::lower_priority(nice);
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime for the Codebook thread");
            loop {
                {
                    let Some(this) = this.upgrade() else { return };
                    if this.stopping().is_some() {
                        return;
                    }
                    this.look_at_codebooks(&rt);
                }
                if woken.recv_timeout(every) == Err(RecvTimeoutError::Disconnected) {
                    return;
                }
            }
        };
        let thread = std::thread::Builder::new().name("thoth-trainer-codebooks".into());
        thread.spawn(looks).expect("a thread for the Codebooks");
    }

    /// Has the Codebook thread look again now: the Node applied a change.
    pub(super) fn wake_codebooks(&self) {
        if let Some(wake) = &*lock(&self.codebooks) {
            let _ = wake.try_send(());
        }
    }

    /// One look: for each vector definition of each active Collection with a Replica here,
    /// installs the Codebook version the Catalog names on the Replicas below it, or proposes the
    /// first one when this Node trains the Collection's Codebooks; then offers each named version
    /// it holds, and removes the files of the Collections no longer active.
    fn look_at_codebooks(&self, rt: &tokio::runtime::Runtime) {
        let catalog = self.catalog.snapshot();
        let active = catalog.collections.iter();
        for c in active.filter(|c| c.state == CollectionState::Active) {
            let Some(host) = lock(&self.hosts).get(&c.id).cloned() else {
                continue;
            };
            for d in c.vector_definitions() {
                let looked = match c.codebooks.get(&d.definition_id()) {
                    Some(named) => (self.install_codebook(rt, &catalog, (c, &host), &d, named))
                        .map(|()| self.retrain_here(&catalog, (c, &host), &d, named)),
                    None if catalog.trainer(c) == Some(self.node_id()) => {
                        self.propose_codebook(rt, &catalog, (c, &host), &d)
                    }
                    None => Ok(()),
                };
                if let Err(cause) = looked {
                    tracing::warn!(collection = %c.name, collection_id = %c.id, definition = d.definition_id(), cause, "the Collection's Codebook is not in line here yet: the next look resumes");
                }
            }
        }
        self.offer_codebooks(&catalog);
    }

    /// Where this Node keeps the file of Codebook `version` of `collection`'s `definition`: its
    /// directory, and its name there.
    fn codebook_file(&self, collection: Uuid, definition: u64, version: u64) -> (PathBuf, String) {
        let dir = self.server.data_dir.join(CODEBOOKS);
        (
            dir.join(collection.to_string()),
            format!("{definition}-{version}.cbk"),
        )
    }

    /// Installs the Codebook version `named` on each Replica of `c` here whose version is below
    /// it: from the file here when it hashes as named, else copied from another Node
    /// ([`Self::copy_codebook`]).
    fn install_codebook(
        &self,
        rt: &tokio::runtime::Runtime,
        catalog: &Catalog,
        (c, host): (&Collection, &CollectionHost),
        d: &IndexDefinition,
        named: &CodebookVersion,
    ) -> Look<()> {
        let (definition, version) = (d.definition_id(), named.version);
        let (dir, file) = self.codebook_file(c.id, definition, version);
        let (path, name) = (dir.join(&file), offered_name(c.id, definition, version));
        let behind: Vec<(&Arc<ShardHost>, VectorIndex)> = (host.shards.iter())
            .filter_map(|s| Some((s, s.vector(d.field_id)?)))
            .filter(|(_, index)| index.held().floor < version)
            .collect();
        if behind.is_empty() {
            return Ok(());
        }
        let bytes = match read_whole(&*self.fs, &path) {
            Ok(bytes) if *blake3::hash(&bytes).as_bytes() == named.hash => bytes,
            _ => {
                self.fs.create_dir_all(&dir).map_err(|e| e.to_string())?;
                self.copy_codebook(rt, catalog, c, named, (&name, &path))?;
                read_whole(&*self.fs, &path).map_err(|e| e.to_string())?
            }
        };
        for (s, index) in &behind {
            let installed = index.install_version(&s.shard, version, &named.hash, &bytes);
            installed.map_err(|e| format!("Shard {}: {e}", s.identity.shard_id))?;
        }
        tracing::info!(collection = %c.name, collection_id = %c.id, definition, version, replicas = behind.len(), "installed the Codebook version the Catalog names");
        Ok(())
    }

    /// Copies the file of Codebook version `named` of `c`, offered as `name`, to `path`: from the
    /// Node that trained it, else from each other Node placed on `c` in turn, as each Node that
    /// holds it offers it ([`Self::offer_codebooks`]). A Node out of the cluster is skipped; the
    /// hash and length checked (MV3), any Node is a safe source.
    fn copy_codebook(
        &self,
        rt: &tokio::runtime::Runtime,
        catalog: &Catalog,
        c: &Collection,
        named: &CodebookVersion,
        (name, path): (&str, &Path),
    ) -> Look<()> {
        let placed = c.shards.iter().flat_map(|s| &s.placement);
        let mut tried = BTreeSet::from([self.node_id()]);
        let mut failed = Vec::new();
        for node in std::iter::once(&named.node).chain(placed) {
            if !tried.insert(*node) {
                continue;
            }
            let node = catalog.nodes.get(node);
            let Some(from) = node.and_then(|n| n.addr.cluster.as_deref()) else {
                continue;
            };
            let file = (&named.hash, named.bytes);
            let fetched = file_copy::fetch(&self.fs, &*self.transport, from, name, file, path);
            match rt.block_on(fetched) {
                Ok(()) => return Ok(()),
                Err(e) => failed.push(format!("from {from}: {e}")),
            }
        }
        let version = named.version;
        Err(match failed.is_empty() {
            true => format!("no Node in the cluster to copy Codebook v{version} from"),
            false => format!("copying Codebook v{version}: {}", failed.join("; ")),
        })
    }

    /// shortcut: a Collection whose Shards are all on this Node, as every Collection of a Node
    /// alone, keeps the Engine's retraining here (V9) once each Replica holds the version the
    /// Catalog names, to versions the Catalog does not name; a spread Collection is not
    /// retrained. Retraining through the Catalog is thoth-ng-yyyx.39.
    fn retrain_here(
        &self,
        catalog: &Catalog,
        (c, host): (&Collection, &CollectionHost),
        d: &IndexDefinition,
        named: &CodebookVersion,
    ) {
        let indexes: Vec<VectorIndex> = (host.shards.iter())
            .filter_map(|s| s.vector(d.field_id))
            .collect();
        let held = |i: &VectorIndex| i.held().floor >= named.version;
        if self.engine_config.vector.trainer_interval.is_zero()
            || indexes.len() < c.shards.len()
            || !c.shards.iter().all(|s| self.here(catalog, s))
            || !indexes.iter().all(held)
        {
            return;
        }
        match indexes[0].maintain() {
            Ok(_)
            | Err(
                VectorError::BackedOff
                | VectorError::Waiting(_)
                | VectorError::Stopped
                | VectorError::NotEnoughVectors { .. },
            ) => {}
            Err(error) => {
                tracing::warn!(%error, collection = %c.name, collection_id = %c.id, "the Codebook trainer failed")
            }
        }
    }

    /// Proposes the first Codebook version of `c`'s definition `d`, this Node training the
    /// Collection's Codebooks: the version above every Shard's floor, trained once the Shards
    /// reached hold `vector.training_sample_vectors` vectors together ([`Self::train_codebook`]);
    /// its file is written, offered, and named in the Catalog with its hash. A file written
    /// before a cut is named as it is, and so is the Codebook this Node's Replica of the lowest
    /// Shard holds already: a Collection of before, which the Engine trained.
    fn propose_codebook(
        &self,
        rt: &tokio::runtime::Runtime,
        catalog: &Catalog,
        (c, host): (&Collection, &CollectionHost),
        d: &IndexDefinition,
    ) -> Look<()> {
        if self.engine_config.vector.trainer_interval.is_zero() {
            return Ok(());
        }
        let lowest = (0..c.shards.len()).min_by_key(|at| c.shards[*at].shard_id);
        let identity = c.identity(lowest.ok_or("the Collection has no Shard")?);
        let own = host.shards.iter().find(|s| s.identity == identity);
        let own = own.ok_or_else(|| format!("Shard {} is not open here", identity.shard_id))?;
        let index = (own.vector(d.field_id)).ok_or("the definition has no handle here")?;
        let definition = d.definition_id();
        let (version, bytes, written) = match index.codebook().map_err(|e| e.to_string())? {
            Some(installed) => {
                let bytes = installed.encode().map_err(|e| e.to_string())?;
                (installed.version(), bytes, false)
            }
            None => {
                let held = self.held(rt, catalog, c, d.field_id);
                let version = held.iter().map(|(_, h)| h.floor).max().unwrap_or(0) + 1;
                let (dir, file) = self.codebook_file(c.id, definition, version);
                let trained = (c, d, version);
                match read_whole(&*self.fs, &dir.join(file)) {
                    Ok(bytes) => (version, bytes, true),
                    Err(_) => match self.train_codebook(rt, catalog, trained, &index, &held)? {
                        Some(bytes) => (version, bytes, false),
                        None => return Ok(()),
                    },
                }
            }
        };
        let (dir, file) = self.codebook_file(c.id, definition, version);
        if !written {
            self.fs.create_dir_all(&dir).map_err(|e| e.to_string())?;
            let wrote = raft::write_whole(&*self.fs, &dir, (&file, "codebook_file"), &[&bytes]);
            wrote.map_err(|e| format!("writing Codebook v{version}: {e}"))?;
        }
        let name = offered_name(c.id, definition, version);
        self.cluster.offers.offer(&name, &dir.join(&file));
        let codebook = CodebookVersion {
            version,
            hash: *blake3::hash(&bytes).as_bytes(),
            bytes: bytes.len() as u64,
            node: self.node_id(),
        };
        let change = Change::Codebook {
            id: c.id,
            definition,
            codebook,
        };
        let named = self.commit(change);
        let named = named.map_err(|e| format!("naming Codebook v{version} in the Catalog: {e}"))?;
        tracing::info!(collection = %c.name, collection_id = %c.id, definition, version, catalog_version = named, "the Catalog names the Codebook this Node trained");
        Ok(())
    }

    /// Codebook `version` of `c`'s definition `d` as its file, trained by `index`, this Node's
    /// handle on the lowest Shard, from a sample of each Shard reached, in proportion to the
    /// weight it `held`; `None` while those Shards hold fewer than
    /// `vector.training_sample_vectors` vectors together. A Shard not reached is left out of
    /// the sample, as the Engine's trainer leaves out a Shard that is closed.
    fn train_codebook(
        &self,
        rt: &tokio::runtime::Runtime,
        catalog: &Catalog,
        (c, d, version): (&Collection, &IndexDefinition, u64),
        index: &VectorIndex,
        held: &[(usize, Held)],
    ) -> Look<Option<Vec<u8>>> {
        let v = &self.engine_config.vector;
        let weight: u64 = held.iter().map(|(_, h)| h.weight).sum();
        if weight < u64::from(v.training_sample_vectors) {
            return Ok(None);
        }
        let entries = held.iter().map(|(_, h)| h.entries).sum();
        let (rows, seed) = (
            sample_size(v.training_sample_vectors),
            d.definition_id() ^ version.rotate_left(32),
        );
        let mut samples = Vec::new();
        for (at, h) in held.iter().filter(|(_, h)| h.weight > 0) {
            let want = rows.map(|r| (r as u64 * h.weight).div_ceil(weight) as usize);
            let request = ShardRequest::SampleVectors {
                shard: c.identity(*at),
                field_id: d.field_id,
                want,
                seed: seed ^ u64::from(c.shards[*at].shard_id),
            };
            match self.shard_call(rt, catalog, (c, *at), request) {
                Ok(answer) => samples.push(answer.sample().map_err(|e| e.to_string())?),
                Err(e) => {
                    let shard = c.shards[*at].shard_id;
                    tracing::info!(collection = %c.name, shard, error = %e, "a Shard not reached is left out of the Codebook's sample");
                }
            }
        }
        match index.train_version(version, entries, samples, seed) {
            Ok((file, _)) => Ok(Some(file)),
            // Tried again at the next look, as the Engine's trainer does.
            Err(
                VectorError::BackedOff
                | VectorError::Stopped
                | VectorError::NotEnoughVectors { .. },
            ) => Ok(None),
            Err(e) => Err(e.to_string()),
        }
    }

    /// What each Shard of `c` reached holds of the vector definition of field `field`, with its
    /// position in `c`'s Shards.
    ///
    /// shortcut: the trainer asks every Shard at each look until the Collection holds enough
    /// vectors, a call per Shard and second; have the Nodes report what they hold instead (the
    /// list-count schedule needs it, thoth-ng-yyyx.39) if idle Collections show in the traffic.
    fn held(
        &self,
        rt: &tokio::runtime::Runtime,
        catalog: &Catalog,
        c: &Collection,
        field: u16,
    ) -> Vec<(usize, Held)> {
        let held = (0..c.shards.len()).map(|at| {
            let request = ShardRequest::VectorHeld {
                shard: c.identity(at),
                field_id: field,
            };
            let answer = self.shard_call(rt, catalog, (c, at), request);
            (at, answer.and_then(ShardResponse::held))
        });
        let reached = held.filter_map(|(at, h)| match h {
            Ok(h) => Some((at, h)),
            Err(e) => {
                let shard = c.shards[at].shard_id;
                tracing::debug!(collection = %c.name, shard, error = %e, "a Shard not reached is left out of the Codebook's training");
                None
            }
        });
        reached.collect()
    }

    /// `request`, an op of Shard `at` of `c`, served where `catalog` places its Primary
    /// Replica: here by this Node's shard service, as another Node's serves it.
    fn shard_call(
        &self,
        rt: &tokio::runtime::Runtime,
        catalog: &Catalog,
        (c, at): (&Collection, usize),
        request: ShardRequest,
    ) -> Result<ShardResponse, ApiError> {
        let deadline = self.server.request_deadline;
        match self.primary(catalog, c, at)?.0 {
            To::Here(_) => match self.remote() {
                Some(remote) => rt.block_on(remote.call(&request)),
                None => rt.block_on(self.service.serve(request)),
            },
            To::Node(client) => rt.block_on(async {
                let answer = tokio::time::timeout(deadline, client.call(&request)).await;
                answer.unwrap_or(Err(ApiError::Deadline))
            }),
        }
    }

    /// Offers the file of each Codebook version the Catalog names that this Node holds, trained
    /// or copied here, placed on its Collection or not any more: a Node that needs it copies it
    /// from any Node that holds it, and the offers are in memory, so again at each look. Removes
    /// the files of each Collection no longer active, a dropped one, and offers them no more; a
    /// version the Catalog names keeps its file.
    fn offer_codebooks(&self, catalog: &Catalog) {
        let dir = self.server.data_dir.join(CODEBOOKS);
        let Ok(names) = self.fs.list(&dir) else {
            return;
        };
        for name in names {
            let active =
                |c: &&Collection| c.id.to_string() == name && c.state == CollectionState::Active;
            if let Some(c) = catalog.collections.iter().find(active) {
                let held = self.fs.list(&dir.join(&name)).unwrap_or_default();
                for (definition, named) in &c.codebooks {
                    let (at, file) = self.codebook_file(c.id, *definition, named.version);
                    if held.contains(&file) {
                        let offered = offered_name(c.id, *definition, named.version);
                        self.cluster.offers.offer(&offered, &at.join(file));
                    }
                }
                continue;
            }
            let files = self.fs.list(&dir.join(&name)).unwrap_or_default();
            for file in files.iter().filter_map(|f| f.strip_suffix(".cbk")) {
                if let Some((definition, version)) = file.split_once('-') {
                    let offered = format!("codebook/{name}/{definition}/{version}");
                    self.cluster.offers.withdraw(&offered);
                }
            }
            if let Err(error) = remove_tree(&*self.fs, &dir.join(&name)) {
                tracing::warn!(collection_id = name, %error, "the Codebook files of a Collection no longer active are not removed yet");
            }
        }
    }
}
