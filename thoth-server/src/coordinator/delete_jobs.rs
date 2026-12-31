//! Delete jobs (sections 6.6 and 9.4): one job per Shard, all under the same job id, derived
//! from the Op id, each Shard's op sent to its Primary Replica on whichever Node holds it
//! (clustering design section 6.4); a replicated Shard's to the Primary Replica its group
//! elected, which proposes the job's command and each Batch that resolves it through the group's
//! history, and reads its state once its Visibility generation caught up with a Read barrier
//! (replication design section 9, "Background mutations"; INVARIANTS.md RS11). A Shard's job
//! state is read from its manifest, then from its Operation directory; the Collection's state is
//! combined from its Shards', a Shard reset since the submit counted done ([`combine`]), or
//! aborted if it was recovered from a survivor since, and skipped by a retry ([`lost_at_reset`]).
use super::{client_op_id, lock, ApiError, Coordinator};
use crate::catalog::{Catalog, Collection, ShardRange, StartedFrom};
use crate::filter::FilterIn;
use crate::shard_service::ShardRequest;
use futures_util::future::try_join_all;
use humantime_serde::re::humantime::format_rfc3339_seconds;
use serde::{Deserialize, Serialize};
use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant, UNIX_EPOCH};
use thoth_engine::manifest::{DeleteJobState, DeleteJobStatus};
use thoth_engine::search::{decode_filter, Filter};

/// How many finished jobs the list returns, the most recent.
const LISTED_FINISHED: usize = 100;

/// A Delete job request.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeleteJobIn {
    pub filter: FilterIn,
}

/// A Delete job as the API returns it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DeleteJob {
    pub job_id: String,
    pub state: &'static str,
    /// Documents deleted: so far while pending, final once completed; none once aborted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolved: Option<u64>,
    /// Once completed, or aborted once a Shard ended it: the latest of the Shards' finish times,
    /// in UTC.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
    /// A pending job's filter, in the list.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filter: Option<FilterIn>,
}

/// The job id of the Op id: `BLAKE3(op_id)`, first 8 bytes, so a retry names the same job on
/// every Shard and the engine deduplicates it.
pub(super) fn job_id_of(op_id: &[u8]) -> u64 {
    let hash = blake3::hash(op_id);
    u64::from_be_bytes(hash.as_bytes()[..8].try_into().expect("8 bytes"))
}

/// A job id as written, 16 hex digits; anything else names no job.
fn parse_job_id(text: &str) -> Option<u64> {
    if text.len() != 16 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    u64::from_str_radix(text, 16).ok()
}

/// A Shard's last reset, as it tells of the jobs the Shard does not know ([`lost_at_reset`]).
#[derive(Debug, Clone, Copy, Default)]
struct LastReset {
    /// The Catalog version that made it, if any ([`ShardRange::reset`]).
    at: Option<u64>,
    /// Whether the Shard's group started anew from a survivor since ([`ShardRange::started_from`]):
    /// a job it does not know may be one submitted since the reset, which went with the Replicas
    /// lost then, its documents there still.
    recovered: bool,
}

/// Whether Shard `at` lost a job at its reset, or at a recovery since, given each Shard's state of
/// the job, `None` for a Shard that does not know it, and each Shard's last reset: it was reset and
/// does not know the job, which some Shard knows and no Shard reset after it knows. A submit made
/// since its reset reaches it before any Shard reset earlier or never reset ([`submit_order`]), so
/// the job predates its reset and was lost with its documents, or it held the job since and lost it
/// at the recovery. A retry must not run it there: of the documents ingested since the reset, it
/// would delete some the job was not submitted to.
fn lost_at_reset(shards: &[Option<DeleteJobStatus>], resets: &[LastReset], at: usize) -> bool {
    let later = |j: usize| resets[j].at > resets[at].at && shards[j].is_some();
    shards[at].is_none()
        && resets[at].at.is_some()
        && shards.iter().any(Option::is_some)
        && !(0..shards.len()).any(later)
}

/// The Collection's state of a job from each Shard's, `None` for a Shard that does not know
/// it, given each Shard's last reset; `None` if no Shard knows it. Aborted if any Shard aborted,
/// completed when all completed, otherwise pending: a Shard that does not know the job has not run
/// it, unless it lost it at its reset ([`lost_at_reset`]). That counts done, deleting none; but
/// aborted where the Shard was recovered since, as whether the job predates the reset or was lost
/// at the recovery is not known, and with it whether it has documents left to delete there.
fn combine(shards: &[Option<DeleteJobStatus>], resets: &[LastReset]) -> Option<DeleteJobStatus> {
    let known = || shards.iter().flatten();
    known().next()?;
    let done = |at: usize| match shards[at] {
        Some(s) => s.state == DeleteJobState::Completed,
        None => lost_at_reset(shards, resets, at),
    };
    let in_doubt = |at: usize| resets[at].recovered && lost_at_reset(shards, resets, at);
    let aborted = known().any(|s| s.state == DeleteJobState::Aborted);
    let state = if aborted || (0..shards.len()).any(in_doubt) {
        DeleteJobState::Aborted
    } else if (0..shards.len()).all(done) {
        DeleteJobState::Completed
    } else {
        DeleteJobState::Pending
    };
    Some(DeleteJobStatus {
        state,
        resolved: match state {
            DeleteJobState::Aborted => None,
            _ => known().map(|s| s.resolved).sum(),
        },
        finished_at_ms: match state {
            DeleteJobState::Pending => None,
            _ => known().filter_map(|s| s.finished_at_ms).max(),
        },
    })
}

/// The order a submit reaches `shards` in: the reset ones first, the latest reset first, then the
/// others; a reset Shard that does not know a job a Shard after it knows lost it at its reset
/// ([`lost_at_reset`]).
fn submit_order(shards: &[ShardRange]) -> Vec<usize> {
    let mut order: Vec<usize> = (0..shards.len()).collect();
    order.sort_by_key(|&at| Reverse(shards[at].reset));
    order
}

/// The order a job is read from `shards` in, those reset in the reverse of [`submit_order`]: so a
/// job that a Shard read knows had reached each Shard its submit reaches before that one, which are
/// read after, and none under submit reads as lost there ([`lost_at_reset`]).
fn read_order(shards: &[ShardRange]) -> Vec<usize> {
    let mut order: Vec<usize> = (0..shards.len()).collect();
    order.sort_by_key(|&at| shards[at].reset);
    order
}

/// Each of `c`'s Shards' last reset.
fn resets(c: &Collection) -> Vec<LastReset> {
    c.shards.iter().map(last_reset).collect()
}

fn last_reset(s: &ShardRange) -> LastReset {
    LastReset {
        at: s.reset,
        recovered: matches!(s.started_from, Some(StartedFrom::Survivor { .. })),
    }
}

fn view(job_id: u64, s: DeleteJobStatus, filter: Option<FilterIn>) -> DeleteJob {
    let at = |ms| format_rfc3339_seconds(UNIX_EPOCH + Duration::from_millis(ms)).to_string();
    DeleteJob {
        job_id: format!("{job_id:016x}"),
        state: match s.state {
            DeleteJobState::Pending => "pending",
            DeleteJobState::Completed => "completed",
            DeleteJobState::Aborted => "aborted",
        },
        resolved: s.resolved,
        finished_at: s.finished_at_ms.map(at),
        filter,
    }
}

impl Coordinator {
    /// Starts a Delete job of `filter` on every Shard of the Collection, at its Primary Replica,
    /// and returns once each Shard's command is in its Committed prefix; each Shard's visibility
    /// worker runs it. The reset Shards come first, the latest reset first ([`submit_order`]),
    /// but for one that lost the job at its reset or at a recovery since, which a retry skips
    /// ([`lost_at_reset`]). A Shard not reached refuses the submit as an unavailable Shard does,
    /// leaving the job on the Shards before it.
    /// `{"all": true}` matches every document: an empty `and`, which the engine takes under any
    /// filter limits.
    pub async fn submit_delete_job(
        &self,
        (tenant, collection): (&str, &str),
        op_id: Option<Vec<u8>>,
        filter: FilterIn,
    ) -> Result<DeleteJob, ApiError> {
        let (start, catalog) = (Instant::now(), self.resolve(tenant, collection).await?);
        let c = self.active(&catalog, tenant, collection)?;
        let filter = match filter {
            FilterIn::All(true) => Filter::And(vec![]),
            FilterIn::All(false) => {
                return Err(ApiError::InvalidRequest("`all` takes only `true`".into()))
            }
            filter => {
                // The field ids a write encodes with, on a Node holding none of the Shards too.
                let codec = self.codec(c)?;
                let field_id = |name: &str| codec.declared(name).map(|(id, _)| id);
                let filter = filter.to_filter(&field_id, &self.engine_config.text_index);
                self.judged(c, &codec, filter).await?
            }
        };
        let job_id = job_id_of(&client_op_id(op_id)?);
        // The cap is the Collection's: the distinct jobs pending on its Shards, on every Node.
        // shortcut: counts the jobs the manifests hold, so a burst of submits faster than the
        // visibility workers consume them passes the cap; count submitted ones too if the cap
        // must be exact.
        let mut pending = HashSet::new();
        for at in 0..c.shards.len() {
            let request = |shard, primary_term| ShardRequest::PendingDeleteJobs {
                shard,
                primary_term,
            };
            let answer = self.on_primary(&catalog, c, at, start, request).await?;
            pending.extend(answer.pending_delete_jobs()?);
        }
        let max = self.server.max_pending_delete_jobs;
        if !pending.contains(&job_id) && pending.len() >= max {
            return Err(ApiError::PendingJobs(max));
        }
        // Who knows the job, as its state reads it: finished and unconsumed commands too, which
        // the pending ids leave out; a reset Shard that lost it is skipped.
        let (known, resets) = (
            self.job_states(&catalog, c, job_id, start).await?,
            resets(c),
        );
        // The ingest wait bounds the whole submit, not each Shard's. A Shard that refuses
        // leaves the job on the Shards before it; a retry with the same Op id converges.
        let deadline = Instant::now() + self.server.ingest_wait;
        // shortcut: one Shard after the other, a commit wait each, so up to 32 waits at the
        // default ceiling; submit them together if submits under load prove slow.
        let order = submit_order(&c.shards).into_iter();
        for at in order.filter(|&at| !lost_at_reset(&known, &resets, at)) {
            let wait = deadline.saturating_duration_since(Instant::now());
            let filter = filter.clone();
            let request = |shard, primary_term| ShardRequest::SubmitDeleteJob {
                shard,
                primary_term,
                job_id,
                filter,
                wait,
            };
            self.on_primary(&catalog, c, at, start, request)
                .await?
                .submitted()?;
        }
        let pending = DeleteJobStatus {
            state: DeleteJobState::Pending,
            resolved: None,
            finished_at_ms: None,
        };
        Ok(view(job_id, pending, None))
    }

    /// Delete job `job_id`'s state across the Collection's Shards; not found if no Shard knows
    /// it.
    pub async fn delete_job(
        &self,
        (tenant, collection): (&str, &str),
        job_id: &str,
    ) -> Result<DeleteJob, ApiError> {
        let (start, catalog) = (Instant::now(), self.resolve(tenant, collection).await?);
        let c = self.active(&catalog, tenant, collection)?;
        let not_found = || ApiError::NotFound(format!("no Delete job `{job_id}`"));
        let id = parse_job_id(job_id).ok_or_else(not_found)?;
        let shards = self.job_states(&catalog, c, id, start).await?;
        let combined = combine(&shards, &resets(c)).ok_or_else(not_found)?;
        Ok(view(id, combined, None))
    }

    /// Each of `c`'s Shards' state of job `job_id`, `None` for one that does not know it, read
    /// for a request begun at `start`: the Shards one after the other ([`read_order`]), all within
    /// one bound ([`Coordinator::on_primary`]).
    async fn job_states(
        &self,
        catalog: &Catalog,
        c: &Collection,
        job_id: u64,
        start: Instant,
    ) -> Result<Vec<Option<DeleteJobStatus>>, ApiError> {
        let mut shards = vec![None; c.shards.len()];
        for at in read_order(&c.shards) {
            shards[at] = self.job_state(catalog, (c, at), job_id, start).await?;
        }
        Ok(shards)
    }

    /// Shard `at` of `c`'s state of job `job_id`, `None` if it does not know it, for a request
    /// begun at `start`.
    async fn job_state(
        &self,
        catalog: &Catalog,
        (c, at): (&Collection, usize),
        job_id: u64,
        start: Instant,
    ) -> Result<Option<DeleteJobStatus>, ApiError> {
        let request = |shard, primary_term| ShardRequest::DeleteJobState {
            shard,
            primary_term,
            job_id,
        };
        let answer = self.on_primary(catalog, c, at, start, request).await?;
        answer.delete_job_state()
    }

    /// The pending Delete jobs, each with its filter, then the most recently finished, the most
    /// recent first. Read from the manifests only: a job whose command no visibility worker
    /// has consumed is not listed yet. One that some have, and that a reset Shard of one copy does
    /// not list, is asked of that Shard by its id: it may hold the command unconsumed, the job then
    /// pending, without its filter, rather than lost at the reset ([`lost_at_reset`]). A replicated
    /// Shard lists every job whose command it applied (`groups::jobs_read`).
    pub async fn delete_jobs(
        &self,
        (tenant, collection): (&str, &str),
    ) -> Result<Vec<DeleteJob>, ApiError> {
        let (start, catalog) = (Instant::now(), self.resolve(tenant, collection).await?);
        let c = self.active(&catalog, tenant, collection)?;
        // Each job, in the order first seen, with its state on each Shard and its encoded
        // filter if a Shard has it pending.
        let mut jobs = Vec::new();
        let mut index = HashMap::new();
        for at in read_order(&c.shards) {
            let request = |shard, primary_term| ShardRequest::DeleteJobs {
                shard,
                primary_term,
            };
            let listed = self
                .on_primary(&catalog, c, at, start, request)
                .await?
                .delete_jobs()?;
            for job in listed {
                let i = *index.entry(job.job_id).or_insert_with(|| {
                    jobs.push((job.job_id, vec![None; c.shards.len()], None));
                    jobs.len() - 1
                });
                jobs[i].1[at] = Some(job.status);
                jobs[i].2 = jobs[i].2.take().or(job.predicate);
            }
        }
        let limits = &self.engine_config.text_index;
        // The field dictionary, dropped fields included: this Node's copy, or the Catalog's on a
        // Node holding none of the Shards.
        let names = match lock(&self.hosts).get(&c.id) {
            Some(host) => host.fields.names(),
            None => c.field_names(),
        };
        let name = |id: u16| {
            (names.get(usize::from(id)).cloned()).unwrap_or_else(|| format!("field {id}"))
        };
        let (mut listed, mut finished, resets) = (Vec::new(), Vec::new(), resets(c));
        for (id, shards, predicate) in jobs {
            let status = combine(&shards, &resets).expect("a listed job is known");
            if status.state != DeleteJobState::Pending {
                finished.push((id, shards, status));
                continue;
            }
            let decode = |p: Vec<u8>| {
                decode_filter(&p, limits.max_filter_depth, limits.max_filter_leaves)
                    .map(|f| FilterIn::of(&f, &name))
                    .map_err(|e| ApiError::Internal(format!("Delete job {id:016x}: {e}")))
            };
            listed.push(view(id, status, predicate.map(decode).transpose()?));
        }
        // One aborted that no Shard ended yet, which others run still, comes first.
        finished.sort_by_key(|(.., s)| Reverse(s.finished_at_ms.unwrap_or(u64::MAX)));
        finished.truncate(LISTED_FINISHED);
        let (catalog, resets) = (&catalog, &resets);
        let asked = finished.into_iter().map(|(id, mut shards, _)| async move {
            for at in (0..shards.len()).filter(|&at| !c.shards[at].replicated()) {
                if lost_at_reset(&shards, resets, at) {
                    shards[at] = self.job_state(catalog, (c, at), id, start).await?;
                }
            }
            let status = combine(&shards, resets).expect("a listed job is known");
            Ok::<_, ApiError>((status.state, view(id, status, None)))
        });
        let (pending, finished): (Vec<_>, Vec<_>) = (try_join_all(asked).await?.into_iter())
            .partition(|(state, _)| *state == DeleteJobState::Pending);
        listed.extend(pending.into_iter().chain(finished).map(|(_, job)| job));
        Ok(listed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn reset_at(at: Option<u64>) -> LastReset {
        LastReset {
            at,
            recovered: false,
        }
    }

    fn status(state: DeleteJobState, resolved: u64, finished: Option<u64>) -> DeleteJobStatus {
        DeleteJobStatus {
            state,
            resolved: Some(resolved),
            finished_at_ms: finished,
        }
    }

    #[test]
    fn the_collections_state_combines_its_shards_states() {
        use DeleteJobState::*;
        let done = |r, at| Some(status(Completed, r, Some(at)));
        let never = [LastReset::default(); 3];
        assert_eq!(combine(&[None, None], &never[..2]), None);
        let all = combine(&[done(2, 10), done(3, 30), done(0, 20)], &never).unwrap();
        assert_eq!(all, status(Completed, 5, Some(30)));
        let part = [done(2, 10), Some(status(Pending, 1, None)), None];
        assert_eq!(combine(&part, &never).unwrap(), status(Pending, 3, None));
        assert_eq!(
            combine(&[done(2, 10), None], &never[..2]).unwrap(),
            status(Pending, 2, None)
        );
        let aborted = DeleteJobStatus {
            state: Aborted,
            resolved: None,
            finished_at_ms: Some(40),
        };
        let one_aborted = combine(&[done(2, 50), Some(aborted), None], &never).unwrap();
        assert_eq!((one_aborted.state, one_aborted.resolved), (Aborted, None));
        assert_eq!(one_aborted.finished_at_ms, Some(50));
    }

    #[test]
    fn a_reset_shard_that_does_not_know_a_job_counts_done_deleting_none_unless_a_shard_reset_after_it_knows_it(
    ) {
        use DeleteJobState::*;
        let done = |r, at| Some(status(Completed, r, Some(at)));
        // The third Shard, reset at version 7, does not know a job the others completed: the
        // job is completed, counting none of its documents.
        let reset = [None, None, Some(7)].map(reset_at);
        let job = combine(&[done(2, 10), done(3, 30), None], &reset).unwrap();
        assert_eq!(job, status(Completed, 5, Some(30)));
        let pending = [done(2, 10), Some(status(Pending, 1, None)), None];
        assert_eq!(combine(&pending, &reset).unwrap(), status(Pending, 3, None));
        assert_eq!(combine(&[None, None, None], &reset), None);
        // The second, reset at 9 after the third: a job the second knows was submitted after
        // both resets, so the third, which does not know it, has not run it.
        let versions = [None, Some(9), Some(7)];
        let resets = versions.map(reset_at);
        let after = combine(&[done(2, 10), done(1, 40), None], &resets).unwrap();
        assert_eq!(after, status(Pending, 3, None));
        // One the third knows and the second does not predates the second's reset.
        let before = combine(&[done(2, 10), None, done(1, 40)], &resets).unwrap();
        assert_eq!(before, status(Completed, 3, Some(40)));
        // A retry skips the Shards that lost the job at their reset, the same rule: the second
        // there, none for a job the second knows or no Shard knows.
        let skipped = |known: &[Option<DeleteJobStatus>]| -> Vec<usize> {
            (0..3)
                .filter(|&at| lost_at_reset(known, &resets, at))
                .collect()
        };
        assert_eq!(skipped(&[done(2, 10), None, done(1, 40)]), [1]);
        assert!(skipped(&[None, done(1, 40), None]).is_empty());
        assert!(skipped(&[None; 3]).is_empty());
        // A submit reaches them in that order: the second, the third, then the first.
        let mut shards = crate::catalog::shard_ranges(3);
        for (s, reset) in shards.iter_mut().zip(versions) {
            s.reset = reset;
        }
        assert_eq!(submit_order(&shards), [1, 2, 0]);
        assert_eq!(submit_order(&crate::catalog::shard_ranges(3)), [0, 1, 2]);
    }

    /// thoth-ng-5eyq.26.10: a Shard reset at version 7, then recovered from a survivor. A job it does
    /// not know was submitted before the reset, and has nothing left there, or since, and was lost
    /// at the recovery with its documents still there: it reads aborted, and a retry skips it. One
    /// that a Shard reset later knows was submitted since the reset: its submit stopped, or the
    /// recovery lost it, and its retry runs it. A Shard recovered and never reset holds one back.
    #[test]
    fn a_job_a_shard_reset_and_recovered_since_does_not_know_is_aborted_and_not_run_there() {
        use DeleteJobState::*;
        let done = |r, at| Some(status(Completed, r, Some(at)));
        let survivor = Some(StartedFrom::Survivor { node: Uuid::nil() });
        let mut shards = crate::catalog::shard_ranges(3);
        shards[1].reset = Some(7);
        let states = |known: &[_], shards: &[ShardRange]| {
            let resets: Vec<LastReset> = shards.iter().map(last_reset).collect();
            let skipped = (0..3).filter(|&at| lost_at_reset(known, &resets, at));
            let state = combine(known, &resets).unwrap().state;
            (state, skipped.collect::<Vec<_>>())
        };
        let known = [done(2, 10), None, done(0, 20)];
        assert_eq!(states(&known, &shards), (Completed, vec![1]), "reset");
        shards[1].started_from = survivor;
        assert_eq!(states(&known, &shards), (Aborted, vec![1]));
        // The others run on, and the job is aborted at once.
        let runs = [Some(status(Pending, 1, None)), None, done(0, 20)];
        assert_eq!(states(&runs, &shards), (Aborted, vec![1]));
        shards[2].reset = Some(9);
        assert_eq!(states(&known, &shards), (Pending, vec![]));
        (shards[1].reset, shards[2].reset) = (None, None);
        assert_eq!(states(&known, &shards), (Pending, vec![]), "never reset");
        // Known there, as a job submitted since the recovery, it is as anywhere.
        shards[1].reset = Some(7);
        assert_eq!(states(&[done(2, 10); 3], &shards), (Completed, vec![]));
    }

    /// A job under submit never reads as lost at a Shard, aborted or done there, whichever Shards
    /// were reset, and recovered since, wherever its submit stands or was cut, and however far it
    /// gets while a request reads the Shards one after the other: the submit reaches the reset
    /// ones first, the latest reset first, and a read takes them in the reverse order.
    #[test]
    fn a_job_under_submit_reads_as_lost_nowhere_wherever_its_submit_stands_as_each_shard_is_read() {
        const N: usize = 3;
        let pending = Some(status(DeleteJobState::Pending, 0, None));
        // Each Shard never reset, or reset at one of three versions, and recovered since or not.
        for mix in 0..8usize.pow(N as u32) {
            let mut shards = crate::catalog::shard_ranges(N as u32);
            for (at, s) in shards.iter_mut().enumerate() {
                let each = mix / 8usize.pow(at as u32) % 8;
                s.reset = [None, Some(5), Some(7), Some(9)][each / 2];
                let survivor = StartedFrom::Survivor { node: Uuid::nil() };
                s.started_from = (each % 2 == 1).then_some(survivor);
            }
            let mut versions: Vec<_> = shards.iter().filter_map(|s| s.reset).collect();
            versions.sort_unstable();
            if versions.windows(2).any(|w| w[0] == w[1]) {
                continue;
            }
            let resets: Vec<LastReset> = shards.iter().map(last_reset).collect();
            let (submit, read) = (submit_order(&shards), read_order(&shards));
            // How many Shards the submit reached as each is read, never fewer than before.
            for reached in 0..4usize.pow(N as u32) {
                let reached: Vec<_> = (0..N as u32).map(|k| reached / 4usize.pow(k) % 4).collect();
                if reached.windows(2).any(|w| w[0] > w[1]) {
                    continue;
                }
                let mut known = [None; N];
                for (at, reached) in read.iter().zip(&reached) {
                    known[*at] = submit[..*reached].contains(at).then_some(pending).flatten();
                }
                let what = format!("{resets:?} read {read:?} at {reached:?}: {known:?}");
                let lost = (0..N).find(|&at| lost_at_reset(&known, &resets, at));
                assert_eq!(lost, None, "{what}");
                let state = combine(&known, &resets).map(|s| s.state);
                assert!(state.is_none_or(|s| s == DeleteJobState::Pending), "{what}");
            }
        }
    }

    #[test]
    fn a_job_id_is_16_hex_digits_of_the_op_ids_hash() {
        let id = job_id_of(b"op-1");
        let text = format!("{id:016x}");
        assert_eq!(text, blake3::hash(b"op-1").to_hex()[..16]);
        assert_eq!(parse_job_id(&text), Some(id));
        for bad in [
            "",
            "+fffffffffffffff",
            "0123456789abcdeg",
            "0123456789abcdef0",
        ] {
            assert_eq!(parse_job_id(bad), None, "{bad}");
        }
    }
}
