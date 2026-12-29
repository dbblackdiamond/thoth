//! One Codebook version across Nodes (clustering design section 7.3). For each vector
//! definition of a Collection one Node trains: the one holding the Primary Replica of the
//! Collection's lowest-numbered Shard ([`Catalog::trainer`]), so nothing is elected; a first
//! version, while the Leader counts that Node down, the next such Node up does
//! ([`Coordinator::stands_in`]). It asks
//! every Replica of every Shard what it holds, and samples each Shard through the shard ops
//! sent to whichever Node holds its Primary Replica; trains the version above every Shard's floor; writes the file and
//! offers it; and names the version and the file's hash in the Catalog, one change
//! ([`Change::Codebook`]). A replicated Collection's Shards have no Primary Replica in the
//! Catalog: its trainer is the lowest Node id among the Data Replicas of its lowest Shard, the
//! next Data Replica stands in, and each Shard is asked and sampled at any Data Replica, this
//! Node's first (thoth-ng-5eyq.19). Every Node holding a Replica of the Collection then copies the file
//! ([`file_copy::fetch`], which checks its hash) from that Node, else from another placed on the
//! Collection, a Node the Leader counts down skipped, installs the version on each Replica it
//! holds below it, and offers the file in turn: a Node that needs the version later copies it
//! from any Node that holds it, the trainer lost or gone.
//!
//! The trainer retrains the same way, once every Replica it reaches holds the version named and
//! one is due as the Engine's trainer judges it (V9): a Codebook lost on any Replica, fewer
//! lists than the list-count schedule wants for the entries of every Shard of the Collection,
//! as each Shard tells them, or new vectors drifted on a Node. The new version replaces the old on
//! every Replica, and the old version's file goes from each Node once the Catalog names the new.
//! It asks the Shards again only once something it sees changed, or after a back-off
//! ([`Coordinator::ask`]), and a training that fails backs off as the Engine's does. A version
//! named that no Replica it reaches holds, and that it could not copy, is lost with the Nodes
//! that held it, as when a Shard is reset onto it: it trains the next as soon as the Shards
//! reached hold a sample (clustering design section 13.4).
//!
//! A Node's thread `thoth-trainer-codebooks` does both, off the lock Catalog changes hold: at
//! its start, after each change the Node applies, and every `vector.trainer_interval`. Each
//! step is idempotent, so a cut at any of them is finished by a later look: a file written and
//! not named is named as it is, a file named is offered again, a Replica below the version
//! named installs it. No Replica installs a version before the Catalog names it.
use super::dropping::remove_tree;
use super::*;
use crate::catalog::CodebookVersion;
use crate::file_copy;
use crate::raft;
use crate::shard_service::ShardResponse;
use std::path::{Path, PathBuf};
use std::sync::mpsc::sync_channel;
use thoth_engine::config::VectorConfig;
use thoth_engine::fs::FsError;
use thoth_engine::vector::{sample_size, scheduled_lists, Held, Reason, VectorError, VectorIndex};
use thoth_format::Codebook;

/// Where a Node keeps the Codebook files it trained or copied, in its data directory: one
/// directory per Collection, a file per definition and version.
const CODEBOOKS: &str = "codebooks";

/// What a look at one Collection's definition did not finish, and why.
type Look<T> = Result<T, String>;

/// What the trainer last asked the Shards of a Collection's definition ([`Coordinator::ask`]).
struct Asked {
    /// The Collection's version then, and what this Node's Replica of its lowest Shard held.
    seen: (u64, Held),
    /// What each Replica reached answered.
    held: Vec<(usize, Held)>,
    /// Asks in a row before this one that found the same, up to 6.
    same: u32,
    /// When the Shards are asked again, though nothing in `seen` changed.
    next: Instant,
}

/// The trainer's last asks, by Collection and definition.
type Asks = HashMap<(Uuid, u64), Asked>;

/// The Nodes the Leader counts down, and when this Node last asked ([`Coordinator::stands_in`]).
type Down = Option<(Instant, Option<BTreeSet<Uuid>>)>;

/// What each Replica reached holds, by its Shard's position ([`Coordinator::held`]), and the
/// order each replicated Shard's Data Replicas were asked in, by position.
type Reached = (Vec<(usize, Held)>, Vec<Vec<Uuid>>);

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

/// The definition and version of the Codebook file named `file` ([`Coordinator::codebook_file`]).
fn file_version(file: &str) -> Option<(u64, u64)> {
    let (definition, version) = file.strip_suffix(".cbk")?.split_once('-')?;
    Some((definition.parse().ok()?, version.parse().ok()?))
}

/// Each Shard's answer in `held`, what each Replica reached holds by its Shard's position
/// ([`Coordinator::held`]): its Primary Replica's when reached, a replicated Shard's most
/// applied Data Replica's reached, as hinted ([`data_replicas`]). What the list-count schedule
/// counts and the sample weighs, a Shard once.
fn shards(held: &[(usize, Held)]) -> impl Iterator<Item = &(usize, Held)> {
    held.chunk_by(|a, b| a.0 == b.0)
        .map(|replicas| &replicas[0])
}

/// Why the trainer trains the next version of a definition the Catalog names at `named`, from
/// what each Replica reached `held`, its own Replica of the lowest Shard holding `installed`:
/// as the Engine's trainer judges a pass (V9), the entries counted over every Shard of the
/// Collection, a loss or a drift on any Replica. None while a Replica reached is below the
/// version named and another holds it: its Node installs that first, so a retrain is due once,
/// and a drift measured against the old version is not. A version named that no Replica reached
/// holds is lost, as with every Node that held it once a Shard is reset (clustering design
/// section 13.4): none can install it.
fn due(
    named: Option<&CodebookVersion>,
    installed: Option<&Codebook>,
    held: &[(usize, Held)],
    v: &VectorConfig,
) -> Option<Reason> {
    let Some(named) = named else {
        return Some(Reason::First);
    };
    let below = |(_, h): &(usize, Held)| h.floor < named.version;
    if held.iter().any(below) {
        return held.iter().all(below).then_some(Reason::Lost);
    }
    let entries = shards(held).map(|(_, h)| h.entries).sum();
    if held.iter().any(|(_, h)| h.lost) {
        Some(Reason::Lost)
    } else if installed.is_some_and(|cb| cb.nlist() < scheduled_lists(entries, v)) {
        Some(Reason::Schedule)
    } else {
        held.iter().any(|(_, h)| h.drifted).then_some(Reason::Drift)
    }
}

/// The Data Replicas of replicated Shard `at` of `c`, the one a readiness hint of `groups` says
/// applied most first ([`Groups::most_applied`]), then this Node's, then the others by Node id:
/// where a training asks what the Shard holds and samples it (thoth-ng-5eyq.19; most applied
/// first since thoth-ng-5eyq.26.3, where the first reached answered, however far behind).
fn data_replicas(groups: &Groups, c: &Collection, at: usize) -> Vec<Uuid> {
    let (here, s) = (groups.node(), &c.shards[at]);
    let own = s.data_replicas.contains(&here).then_some(here);
    let others = s.data_replicas.iter().copied().filter(|n| *n != here);
    groups.most_applied(c.identity(at), own.into_iter().chain(others))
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
            let (mut asks, mut down) = (Asks::new(), None);
            loop {
                {
                    let Some(this) = this.upgrade() else { return };
                    if this.stopping().is_some() {
                        return;
                    }
                    this.look_at_codebooks(&rt, (&mut asks, &mut down));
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
    /// installs the Codebook version the Catalog names on the Replicas below it, then, when this
    /// Node trains the Collection's Codebooks, or stands in for its trainer before a first
    /// version ([`Self::stands_in`]), proposes the next version once one is due, the version
    /// named installed or no file of it here; then offers each named version it holds, and
    /// removes the files of versions no longer needed.
    fn look_at_codebooks(
        &self,
        rt: &tokio::runtime::Runtime,
        (asks, down): (&mut Asks, &mut Down),
    ) {
        // Before the Catalog is read.
        let caught_up = self.catalog.caught_up();
        let catalog = self.catalog.snapshot();
        let active = catalog.collections.iter();
        let mut trained = BTreeSet::new();
        for c in active.filter(|c| c.state == CollectionState::Active) {
            let Some(host) = lock(&self.hosts).get(&c.id).cloned() else {
                continue;
            };
            let trainer = catalog.trainer(c) == Some(self.node_id());
            for d in c.vector_definitions() {
                let named = c.codebooks.get(&d.definition_id());
                let installed = match named {
                    Some(named) => self.install_codebook(rt, &catalog, (c, &host), &d, named),
                    None => Ok(()),
                };
                let trains =
                    trainer || (named.is_none() && self.stands_in(&catalog, (c, &host), &d, down));
                if trains {
                    trained.insert((c.id, d.definition_id()));
                }
                // A version not copied, its file not here, may be held by no Node left: the
                // trainer looks whether it is due again ([`due`]). One here that does not
                // install is not.
                let unheld = |n| self.codebook_here(c.id, d.definition_id(), n).is_none();
                let lost = trains && installed.is_err() && named.is_some_and(unheld);
                let looked = match (trains && installed.is_ok()) || lost {
                    true => (self.propose_codebook(rt, &catalog, (c, &host), &d, (named, asks)))
                        .and(installed),
                    false => installed,
                };
                if let Err(cause) = looked {
                    tracing::warn!(collection = %c.name, collection_id = %c.id, definition = d.definition_id(), cause, "the Collection's Codebook is not in line here yet: the next look resumes");
                }
            }
        }
        asks.retain(|key, _| trained.contains(key));
        self.offer_codebooks(&catalog, caught_up);
    }

    /// Whether this Node trains the first Codebook version of `c`'s definition `d` in place of
    /// its trainer, lost before naming one ([`Catalog::stand_in`]): this Node holds the Primary
    /// Replica of a Shard of `c`, or a Data Replica of a replicated one, and vectors of `d`, and
    /// the Leader counts down every Node before it in [`ShardRange::trainers`] order. The Leader
    /// is asked again once `down`, its last answer, is older than it takes to count a Node
    /// down, so a Collection that never holds a sample costs a call every few seconds, not one a
    /// look.
    fn stands_in(
        &self,
        catalog: &Catalog,
        (c, host): (&Collection, &CollectionHost),
        d: &IndexDefinition,
        down: &mut Down,
    ) -> bool {
        let here = self.node_id();
        let primary = (c.shards.iter()).any(|s| s.trainers().any(|n| n == here));
        let held = |s: &Arc<ShardHost>| s.vector(d.field_id).is_some_and(|i| i.held().weight > 0);
        if !primary || !host.shards.iter().any(held) {
            return false;
        }
        if down
            .as_ref()
            .is_none_or(|(at, _)| at.elapsed() >= raft::DOWN_AFTER)
        {
            *down = Some((Instant::now(), self.catalog.down()));
        }
        let down = down.as_ref().and_then(|(_, down)| down.as_ref());
        down.is_some_and(|down| catalog.stand_in(c, down) == Some(here))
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

    /// The file of Codebook version `named` of `collection`'s `definition` this Node holds,
    /// when it hashes as named.
    fn codebook_here(
        &self,
        collection: Uuid,
        definition: u64,
        named: &CodebookVersion,
    ) -> Option<Vec<u8>> {
        let (dir, file) = self.codebook_file(collection, definition, named.version);
        let bytes = read_whole(&*self.fs, &dir.join(file)).ok()?;
        (*blake3::hash(&bytes).as_bytes() == named.hash).then_some(bytes)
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
        let bytes = match self.codebook_here(c.id, definition, named) {
            Some(bytes) => bytes,
            None => {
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
    /// holds it offers it ([`Self::offer_codebooks`]). A Node out of the cluster is skipped, and
    /// so is one the Leader counts down, every Node tried when no Leader answers: a Node lost and
    /// still in the cluster, whose address may take calls and answer none, holds back no look
    /// (`thoth-ng-yyyx.94`), and once it answers the Leader again a later look copies from it. The
    /// hash and length checked (MV3), any Node is a safe source. A Node another follows is given
    /// up on once its calls go unanswered for about `server.request_deadline`, so a trainer lost
    /// and not counted down yet holds the next back seconds, not the 8 calls of 30 s a copy waits.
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
        let down = self.catalog.down().unwrap_or_default();
        let sources: Vec<&str> = (std::iter::once(&named.node).chain(placed))
            .filter(|node| tried.insert(**node) && !down.contains(*node))
            .filter_map(|node| catalog.nodes.get(node)?.addr.cluster.as_deref())
            .collect();
        let mut failed = Vec::new();
        for (at, from) in sources.iter().enumerate() {
            let wait = match at + 1 < sources.len() {
                true => self.server.request_deadline / file_copy::ATTEMPTS,
                false => file_copy::CALL_WAIT,
            };
            let file = (&named.hash, named.bytes);
            let (fs, transport, unpaced) = (&self.fs, &*self.transport, &Default::default());
            let to = (path, wait, unpaced);
            let fetched = file_copy::fetch_within(fs, transport, from, name, file, to);
            match rt.block_on(fetched) {
                Ok(()) => return Ok(()),
                Err(e) => failed.push(format!("from {from}: {e}")),
            }
        }
        let version = named.version;
        Err(match failed.is_empty() {
            true => format!("no Node in the cluster and up to copy Codebook v{version} from"),
            false => format!("copying Codebook v{version}: {}", failed.join("; ")),
        })
    }

    /// Proposes the next Codebook version of `c`'s definition `d`, the Catalog naming `named`,
    /// this Node training the Collection's Codebooks, or standing in for its trainer: the version
    /// above every Shard's floor and the one named, trained once one is due ([`due`]) and the
    /// Shards reached hold `vector.training_sample_vectors` vectors together
    /// ([`Self::train_codebook`]); its file is written, offered, and named in the Catalog with
    /// its hash, before any Replica installs it. It trains through this Node's Replica of the
    /// lowest Shard whose Primary Replica, or a Data Replica of which, is here: the lowest
    /// Shard, for the trainer ([`ShardRange::trainers`]). A file
    /// written before a cut is named as it is, and so is a Codebook that Replica holds above the
    /// version named: a Collection of before, which the Engine trained. The Shards are asked what
    /// they hold as [`Self::ask`] backs off, `asks` its record.
    fn propose_codebook(
        &self,
        rt: &tokio::runtime::Runtime,
        catalog: &Catalog,
        (c, host): (&Collection, &CollectionHost),
        d: &IndexDefinition,
        (named, asks): (Option<&CodebookVersion>, &mut Asks),
    ) -> Look<()> {
        let v = &self.engine_config.vector;
        if v.trainer_interval.is_zero() {
            return Ok(());
        }
        // Applying the change refuses it too, before any training.
        if let Some(why) = catalog.refuses_replicated(c.data_replicas, c.search_replicas) {
            return Err(why);
        }
        let here = |at: &usize| c.shards[*at].trainers().any(|n| n == self.node_id());
        let lowest = (0..c.shards.len())
            .filter(here)
            .min_by_key(|at| c.shards[*at].shard_id);
        let identity =
            c.identity(lowest.ok_or("no Replica of the Collection that trains is here")?);
        let own = host.shards.iter().find(|s| s.identity == identity);
        let own = own.ok_or_else(|| format!("Shard {} is not open here", identity.shard_id))?;
        let index = (own.vector(d.field_id)).ok_or("the definition has no handle here")?;
        let definition = d.definition_id();
        let at = named.map_or(0, |n| n.version);
        // An unreadable Codebook is a lost one: its Shard tells so, and the next is trained.
        let installed = index.codebook().ok().flatten();
        let (version, bytes, written) = match installed.as_ref().filter(|cb| cb.version() > at) {
            Some(before) => {
                let bytes = before.encode().map_err(|e| e.to_string())?;
                (before.version(), bytes, false)
            }
            None => {
                let Some((held, order)) = self.ask(rt, catalog, (c, d), index.held(), asks) else {
                    return Ok(());
                };
                let floor = held.iter().map(|(_, h)| h.floor).max().unwrap_or(0);
                let version = floor.max(at) + 1;
                let (dir, file) = self.codebook_file(c.id, definition, version);
                let trained = (c, d, version);
                match read_whole(&*self.fs, &dir.join(file)) {
                    Ok(bytes) => (version, bytes, true),
                    Err(_) => {
                        let Some(reason) = due(named, installed.as_deref(), &held, v) else {
                            return Ok(());
                        };
                        let held = (&held[..], &order[..]);
                        match self.train_codebook(rt, catalog, trained, &index, held)? {
                            Some(bytes) => {
                                tracing::info!(collection = %c.name, collection_id = %c.id, definition, version, ?reason, "trained the Collection's Codebook");
                                (version, bytes, false)
                            }
                            None => return Ok(()),
                        }
                    }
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
    /// handle on the Shard it trains through, from a sample of each Shard reached, in proportion to the
    /// weight it `held` ([`shards`]), each replicated one from its Data Replicas in `order`, as
    /// asked ([`Self::held`]), gathered under the index-build share the training holds,
    /// each Shard's share held from the pool of the Node serving it while it is drawn;
    /// `None` while those Shards hold fewer than `vector.training_sample_vectors` vectors
    /// together, or a Node serving one has no room for its share. A Shard not reached is left
    /// out of the sample, as the Engine's trainer leaves out a Shard that is closed.
    fn train_codebook(
        &self,
        rt: &tokio::runtime::Runtime,
        catalog: &Catalog,
        (c, d, version): (&Collection, &IndexDefinition, u64),
        index: &VectorIndex,
        (held, order): (&[(usize, Held)], &[Vec<Uuid>]),
    ) -> Look<Option<Vec<u8>>> {
        let v = &self.engine_config.vector;
        let weight: u64 = shards(held).map(|(_, h)| h.weight).sum();
        if weight < u64::from(v.training_sample_vectors) {
            return Ok(None);
        }
        let entries = shards(held).map(|(_, h)| h.entries).sum();
        let (rows, seed) = (
            sample_size(v.training_sample_vectors),
            d.definition_id() ^ version.rotate_left(32),
        );
        let want = |h: &Held| rows.map(|r| (r as u64 * h.weight).div_ceil(weight) as usize);
        let sampled: Vec<&(usize, Held)> = shards(held).filter(|(_, h)| h.weight > 0).collect();
        let most = sampled
            .iter()
            .map(|(_, h)| want(h).iter().sum::<usize>())
            .sum();
        let gather = || {
            let mut samples = Vec::new();
            for (at, h) in &sampled {
                let request = ShardRequest::SampleVectors {
                    shard: c.identity(*at),
                    field_id: d.field_id,
                    want: want(h),
                    seed: seed ^ u64::from(c.shards[*at].shard_id),
                };
                match self.shard_call(rt, catalog, (c, *at, &order[*at]), request) {
                    Ok(answer) => {
                        let sample = answer.sample();
                        samples.push(sample.map_err(|e| VectorError::Refused(e.to_string()))?);
                    }
                    // Its Node's index-build pool has no room for its share now: the training
                    // backs off, as one whose own share waits, rather than leave the Shard out.
                    Err(ApiError::Overloaded) => return Err(VectorError::BackedOff),
                    Err(e) => {
                        let shard = c.shards[*at].shard_id;
                        tracing::info!(collection = %c.name, shard, error = %e, "a Shard not reached is left out of the Codebook's sample");
                    }
                }
            }
            Ok(samples)
        };
        match index.train_version(version, entries, (most, gather), seed) {
            Ok((file, _)) => Ok(Some(file)),
            // Tried again at a later look, once a failure's wait ends, as the Engine's trainer
            // does: `train_version` counts the failures in the Engine's group.
            Err(
                VectorError::BackedOff
                | VectorError::Stopped
                | VectorError::Waiting(_)
                | VectorError::NotEnoughVectors { .. },
            ) => Ok(None),
            Err(e) => Err(e.to_string()),
        }
    }

    /// What each Replica of `c` reached holds of `d` ([`Self::held`]), asked again only once the
    /// Collection changed in the Catalog, `own`, what this Node's Replica of the Shard it trains
    /// through holds, changed (hash routing gives it its share of new vectors), or the back-off ended:
    /// `vector.trainer_interval` after an ask that found something else than the one before, and
    /// doubled for each that found the same, up to 64 times it. `None` while none of these is
    /// so: nothing is asked. With the order a training samples each replicated Shard's Data
    /// Replicas in, the one they were asked in.
    ///
    /// shortcut: an idle Collection still costs a call per Replica and definition every 64
    /// intervals, and a Codebook lost or drifting on another Node while the trainer's own Shard
    /// is idle is seen up to 64 intervals late; have the Nodes push their changes if either
    /// shows: each Node's look reads its own Replicas' `held()`, and one turned lost or drifted
    /// sends the trainer a shard op its Coordinator answers (`serve_shard`), which asks at once
    /// (thoth-ng-yyyx.63's comments).
    fn ask(
        &self,
        rt: &tokio::runtime::Runtime,
        catalog: &Catalog,
        (c, d): (&Collection, &IndexDefinition),
        own: Held,
        asks: &mut Asks,
    ) -> Option<Reached> {
        let (key, seen) = ((c.id, d.definition_id()), (c.version, own));
        let asked = asks.get(&key).filter(|a| a.seen == seen);
        if asked.is_some_and(|a| Instant::now() < a.next) {
            return None;
        }
        let (held, order) = self.held(rt, catalog, c, d.field_id);
        let same = asked
            .filter(|a| a.held == held)
            .map_or(0, |a| (a.same + 1).min(6));
        let next = Instant::now() + self.engine_config.vector.trainer_interval * (1 << same);
        let asked = Asked {
            seen,
            held: held.clone(),
            same,
            next,
        };
        asks.insert(key, asked);
        Some((held, order))
    }

    /// What each Replica of `c` reached holds of the vector definition of field `field`, with
    /// its Shard's position in `c`'s Shards, in that order, a Shard's Primary Replica first: a
    /// Codebook lost or drifting on a Secondary Replica is seen too (`thoth-ng-q7wx`). A
    /// replicated Shard's Data Replicas in the order of [`data_replicas`], returned by its
    /// position, empty for another Shard, for the training to sample them in the same order.
    fn held(
        &self,
        rt: &tokio::runtime::Runtime,
        catalog: &Catalog,
        c: &Collection,
        field: u16,
    ) -> Reached {
        let order: Vec<Vec<Uuid>> = (c.shards.iter().enumerate())
            .map(|(at, s)| match s.replicated() {
                true => data_replicas(&self.groups, c, at),
                false => Vec::new(),
            })
            .collect();
        let replicas = c.shards.iter().enumerate().flat_map(|(at, s)| {
            let secondary = |n: &&Uuid| s.primary_replica != Some(**n) && s.hosted_on(**n);
            let nodes: Vec<Option<Uuid>> = match s.replicated() {
                true => order[at].iter().copied().map(Some).collect(),
                false => (std::iter::once(None))
                    .chain(s.placement.iter().filter(secondary).map(|n| Some(*n)))
                    .collect(),
            };
            nodes.into_iter().map(move |node| (at, node))
        });
        let held = replicas.map(|(at, node)| {
            let request = ShardRequest::VectorHeld {
                shard: c.identity(at),
                field_id: field,
            };
            let answer = self.replica_call(rt, catalog, (c, at, node), request);
            (at, node, answer.and_then(ShardResponse::held))
        });
        let reached = held.filter_map(|(at, node, h)| match h {
            Ok(h) => Some((at, h)),
            Err(e) => {
                let shard = c.shards[at].shard_id;
                tracing::debug!(collection = %c.name, shard, ?node, error = %e, "a Replica not reached is left out of the Codebook's training");
                None
            }
        });
        let held = reached.collect();
        (held, order)
    }

    /// `request`, an op of Shard `at` of `c`, served where `catalog` places its Primary
    /// Replica: here by this Node's shard service, as another Node's serves it. A replicated
    /// Shard's, which has none in the Catalog, by each of its Data Replicas `order` gives in
    /// turn until one answers, the most applied as hinted first ([`data_replicas`]), so the
    /// sample lags the Shard's commits the least. One without room for it (`Overloaded`)
    /// answers for the Shard, as a Primary Replica does.
    fn shard_call(
        &self,
        rt: &tokio::runtime::Runtime,
        catalog: &Catalog,
        (c, at, order): (&Collection, usize, &[Uuid]),
        request: ShardRequest,
    ) -> Result<ShardResponse, ApiError> {
        let s = &c.shards[at];
        if !s.replicated() {
            return self.replica_call(rt, catalog, (c, at, None), request);
        }
        let mut answer = Err(ApiError::ShardUnavailable);
        for node in order.iter().copied() {
            answer = self.replica_call(rt, catalog, (c, at, Some(node)), request.clone());
            if matches!(answer, Ok(_) | Err(ApiError::Overloaded)) {
                break;
            }
        }
        answer
    }

    /// [`Self::shard_call`], served by `node`'s Replica of the Shard, or by its Primary Replica
    /// for none.
    fn replica_call(
        &self,
        rt: &tokio::runtime::Runtime,
        catalog: &Catalog,
        (c, at, node): (&Collection, usize, Option<Uuid>),
        request: ShardRequest,
    ) -> Result<ShardResponse, ApiError> {
        let deadline = self.server.request_deadline;
        let to = match node {
            None => self.primary(catalog, c, at)?.0,
            Some(n) if n == self.node_id() => To::Here(self.service.shard(c.identity(at))?),
            Some(n) => To::Node(self.client(catalog, Some(n))?),
        };
        match to {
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
    /// the file of a version below the one named once no Replica here is below it, the files of
    /// a definition the Collection no longer declares, its field dropped by an alter, and the
    /// files of each Collection no longer active, a dropped one, and offers them no more; a
    /// version the Catalog names keeps its file, and so does one above it, written and not named
    /// yet. Removes none unless this Node had `caught_up` with the Catalog since its start before
    /// it read `catalog`: an older one may lack the Collection or the field, and this may be the
    /// only file. The look that its catching up wakes does (thoth-ng-5eyq.104).
    fn offer_codebooks(&self, catalog: &Catalog, caught_up: bool) {
        let dir = self.server.data_dir.join(CODEBOOKS);
        let Ok(names) = self.fs.list(&dir) else {
            return;
        };
        for name in names {
            let active =
                |c: &&Collection| c.id.to_string() == name && c.state == CollectionState::Active;
            if let Some(c) = catalog.collections.iter().find(active) {
                let declared: Vec<u64> = (c.vector_definitions().iter())
                    .map(IndexDefinition::definition_id)
                    .collect();
                for file in self.fs.list(&dir.join(&name)).unwrap_or_default() {
                    let Some((definition, version)) = file_version(&file) else {
                        continue;
                    };
                    let named = c.codebooks.get(&definition).map(|n| n.version);
                    let (offered, path) = (
                        offered_name(c.id, definition, version),
                        dir.join(&name).join(&file),
                    );
                    let passed = |named| {
                        version < named
                            && (self.lowest_floor(c, definition)).is_none_or(|f| f >= version)
                    };
                    if named == Some(version) {
                        self.cluster.offers.offer(&offered, &path);
                    } else if caught_up
                        && (!declared.contains(&definition) || named.is_some_and(passed))
                    {
                        self.cluster.offers.withdraw(&offered);
                        if let Err(error) = self.fs.remove(&path) {
                            tracing::warn!(collection_id = name, file, %error, "the file of a Codebook version no longer named is not removed yet");
                        }
                    }
                }
                continue;
            }
            if !caught_up {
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

    /// The lowest version floor of `c`'s definition `definition` among its Replicas here; none
    /// without one.
    fn lowest_floor(&self, c: &Collection, definition: u64) -> Option<u64> {
        let d = (c.vector_definitions().into_iter()).find(|d| d.definition_id() == definition)?;
        let host = lock(&self.hosts).get(&c.id).cloned()?;
        let floors = (host.shards.iter()).filter_map(|s| Some(s.vector(d.field_id)?.held().floor));
        floors.min()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::groups::Ready;

    /// thoth-ng-5eyq.26.3: a training asks a replicated Shard what it holds, and samples it, at
    /// its most applied Data Replica first, as hinted, this Node's own lagging; without hints,
    /// this Node's first, then the others by Node id.
    #[test]
    fn a_training_asks_and_samples_the_most_applied_data_replica_first() {
        let n = Uuid::from_u128;
        let network = crate::transport::InMemoryNetwork::new(1, Default::default());
        let groups = Groups::new(
            n(2),
            Arc::new(thoth_engine::fs::RealFs),
            network.transport("2"),
            std::sync::Weak::new(),
            &EngineConfig::default(),
            Arc::default(),
        );
        let mut shards = crate::catalog::shard_ranges(1);
        shards[0].data_replicas = BTreeSet::from([n(1), n(2), n(3)]);
        let c = Collection {
            tenant_id: 1,
            name: "trained".into(),
            id: n(9),
            state: CollectionState::Active,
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
        assert_eq!(data_replicas(&groups, &c, 0), [n(2), n(1), n(3)]);
        let applied = |seq| Ready {
            generation: 0,
            applied: seq,
            covered: seq,
            confirmed: None,
            building: Vec::new(),
            codebooks: Vec::new(),
        };
        for (node, seq) in [(1, 40), (2, 10), (3, 30)] {
            (groups.hints).heard(c.identity(0), n(node), Instant::now(), applied(seq));
        }
        assert_eq!(data_replicas(&groups, &c, 0), [n(1), n(3), n(2)]);
    }
}
