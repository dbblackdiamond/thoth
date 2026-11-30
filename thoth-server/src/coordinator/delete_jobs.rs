//! Delete jobs (sections 6.6 and 9.4): one job per Shard, all under the same job id, derived
//! from the Op id. A Shard's job state is read from its manifest, then from its Operation
//! directory; the Collection's state is combined from its Shards'.
use super::{client_op_id, ApiError, Coordinator};
use crate::filter::FilterIn;
use crate::shard_ops;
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
    /// Once completed or aborted: the latest of the Shards' finish times, in UTC.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
    /// A pending job's filter, in the list.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filter: Option<FilterIn>,
}

/// The job id of the Op id: `BLAKE3(op_id)`, first 8 bytes, so a retry names the same job on
/// every Shard and the engine deduplicates it.
fn job_id_of(op_id: &[u8]) -> u64 {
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

/// The Collection's state of a job from each Shard's, `None` for a Shard that does not know
/// it; `None` if no Shard knows it. Aborted if any Shard aborted, completed when all
/// completed, otherwise pending: a Shard that does not know the job has not run it.
fn combine(shards: &[Option<DeleteJobStatus>]) -> Option<DeleteJobStatus> {
    let known = || shards.iter().flatten();
    known().next()?;
    let state = if known().any(|s| s.state == DeleteJobState::Aborted) {
        DeleteJobState::Aborted
    } else if (shards.iter()).all(|s| s.is_some_and(|s| s.state == DeleteJobState::Completed)) {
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
    /// Starts a Delete job of `filter` on every Shard of the Collection and returns once each
    /// Shard's command is in its Committed prefix; each Shard's visibility worker runs it.
    /// `{"all": true}` matches every document: an empty `and`, which the engine takes under any
    /// filter limits.
    pub async fn submit_delete_job(
        &self,
        (tenant, collection): (&str, &str),
        op_id: Option<Vec<u8>>,
        filter: FilterIn,
    ) -> Result<DeleteJob, ApiError> {
        let catalog = self.catalog.snapshot();
        let (c, host) = self.hosted(&catalog, tenant, collection)?;
        let filter = match filter {
            FilterIn::All(true) => Filter::And(vec![]),
            FilterIn::All(false) => {
                return Err(ApiError::InvalidRequest("`all` takes only `true`".into()))
            }
            filter => {
                let field_id = |name: &str| {
                    (c.fields
                        .contains_key(name)
                        .then(|| host.fields.id(name))
                        .flatten())
                    .ok_or_else(|| {
                        ApiError::InvalidRequest(format!("field `{name}` is not declared"))
                    })
                };
                filter.to_filter(&field_id, &self.engine_config.text_index)?
            }
        };
        let job_id = job_id_of(&client_op_id(op_id)?);
        // shortcut: counts the jobs the manifests hold, so a burst of submits faster than the
        // visibility workers consume them passes the cap; count submitted ones too if the cap
        // must be exact.
        let mut pending = HashSet::new();
        for (at, shard) in host.shards.iter().enumerate() {
            pending.extend(match self.remote() {
                Some(remote) => remote.pending_delete_jobs(c.identity(at)).await?,
                None => shard_ops::pending_delete_jobs(shard),
            });
        }
        let max = self.server.max_pending_delete_jobs;
        if !pending.contains(&job_id) && pending.len() >= max {
            return Err(ApiError::PendingJobs(max));
        }
        // The ingest wait bounds the whole submit, not each Shard's. A Shard that refuses
        // leaves the job on the Shards before it; a retry with the same Op id converges.
        let deadline = Instant::now() + self.server.ingest_wait;
        // shortcut: one Shard after the other, a commit wait each, so up to 32 waits at the
        // default ceiling; submit them together if submits under load prove slow.
        for (at, shard) in host.shards.iter().enumerate() {
            let wait = deadline.saturating_duration_since(Instant::now());
            let submitted = match self.remote() {
                Some(remote) => {
                    let filter = filter.clone();
                    (remote.submit_delete_job(c.identity(at), job_id, filter, wait)).await
                }
                None => {
                    let config = &self.engine_config;
                    shard_ops::submit_delete_job(shard, config, job_id, &filter, wait).await
                }
            };
            submitted.map_err(|e| self.failed(c, at, e))?;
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
        let catalog = self.catalog.snapshot();
        let (c, host) = self.hosted(&catalog, tenant, collection)?;
        let not_found = || ApiError::NotFound(format!("no Delete job `{job_id}`"));
        let id = parse_job_id(job_id).ok_or_else(not_found)?;
        let read = match self.remote() {
            Some(remote) => {
                let mut states = Vec::new();
                for at in 0..host.shards.len() {
                    states.push(remote.delete_job_state(c.identity(at), id).await);
                }
                states
            }
            // Reads each Shard's Operation directory: blocking.
            None => tokio::task::spawn_blocking(move || {
                let states = host
                    .shards
                    .iter()
                    .map(|s| shard_ops::delete_job_state(s, id));
                states.collect::<Vec<_>>()
            })
            .await
            .map_err(|e| ApiError::Internal(e.to_string()))?,
        };
        let mut shards = Vec::new();
        for (at, state) in read.into_iter().enumerate() {
            shards.push(state.map_err(|e| self.failed(c, at, e))?);
        }
        Ok(view(id, combine(&shards).ok_or_else(not_found)?, None))
    }

    /// The pending Delete jobs, each with its filter, then the most recently finished, the most
    /// recent first. Read from the manifests only: a job whose command no visibility worker
    /// has consumed is not listed yet.
    pub async fn delete_jobs(
        &self,
        (tenant, collection): (&str, &str),
    ) -> Result<Vec<DeleteJob>, ApiError> {
        let catalog = self.catalog.snapshot();
        let (c, host) = self.hosted(&catalog, tenant, collection)?;
        // Each job, in the order first seen, with its state on each Shard and its encoded
        // filter if a Shard has it pending.
        let mut jobs = Vec::new();
        let mut index = HashMap::new();
        for (at, shard) in host.shards.iter().enumerate() {
            let listed = match self.remote() {
                Some(remote) => remote.delete_jobs(c.identity(at)).await?,
                None => shard_ops::delete_jobs(shard),
            };
            for job in listed {
                let i = *index.entry(job.job_id).or_insert_with(|| {
                    jobs.push((job.job_id, vec![None; host.shards.len()], None));
                    jobs.len() - 1
                });
                jobs[i].1[at] = Some(job.status);
                jobs[i].2 = jobs[i].2.take().or(job.predicate);
            }
        }
        let limits = &self.engine_config.text_index;
        let name = |id: u16| {
            host.fields
                .name(id)
                .unwrap_or_else(|| format!("field {id}"))
        };
        let (mut listed, mut finished) = (Vec::new(), Vec::new());
        for (id, shards, predicate) in jobs {
            let status = combine(&shards).expect("a listed job is known");
            if status.state != DeleteJobState::Pending {
                finished.push((id, status));
                continue;
            }
            let decode = |p: Vec<u8>| {
                decode_filter(&p, limits.max_filter_depth, limits.max_filter_leaves)
                    .map(|f| FilterIn::of(&f, &name))
                    .map_err(|e| ApiError::Internal(format!("Delete job {id:016x}: {e}")))
            };
            listed.push(view(id, status, predicate.map(decode).transpose()?));
        }
        finished.sort_by_key(|(_, s)| Reverse(s.finished_at_ms));
        let finished = finished.into_iter().take(LISTED_FINISHED);
        listed.extend(finished.map(|(id, s)| view(id, s, None)));
        Ok(listed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(combine(&[None, None]), None);
        let all = combine(&[done(2, 10), done(3, 30), done(0, 20)]).unwrap();
        assert_eq!(all, status(Completed, 5, Some(30)));
        let part = [done(2, 10), Some(status(Pending, 1, None)), None];
        assert_eq!(combine(&part).unwrap(), status(Pending, 3, None));
        assert_eq!(
            combine(&[done(2, 10), None]).unwrap(),
            status(Pending, 2, None)
        );
        let aborted = DeleteJobStatus {
            state: Aborted,
            resolved: None,
            finished_at_ms: Some(40),
        };
        let one_aborted = combine(&[done(2, 50), Some(aborted), None]).unwrap();
        assert_eq!((one_aborted.state, one_aborted.resolved), (Aborted, None));
        assert_eq!(one_aborted.finished_at_ms, Some(50));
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
