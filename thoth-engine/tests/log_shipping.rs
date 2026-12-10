//! Log shipping (clustering design 8 step 3, 9.2): a Primary Replica's reader of its log from a
//! Seq, kept whole past a retention pin's Seq (CL9), and a Secondary Replica that appends the
//! shipped Batches as they are and derives, compacts and merges on its own (CL10).
mod common;
use ciborium::Value;
use common::derived::*;
use common::search::*;
use common::*;
use std::sync::Arc;
use std::time::Duration;
use thoth_engine::derived::Step;
use thoth_engine::fs::FaultFs;
use thoth_engine::log::{AppendError, CompactionOutcome, LogError, Revision, Shard};
use thoth_engine::manifest::{DeleteJobState, ReplicaRole, ReplicaState};
use thoth_engine::search::{FieldBoost, Filter, FilterValue, Query, TextQuery};
use thoth_engine::visibility::submit_delete_job;
use thoth_format::{encode_payload, DocKey, LogRecord, PayloadEncoding, Put, RecordBody};

fn primary(primary_term: u64) -> ReplicaState {
    ReplicaState {
        role: ReplicaRole::PrimaryReplica,
        primary_term,
        ..Default::default()
    }
}

fn secondary(primary_term: u64) -> ReplicaState {
    ReplicaState {
        role: ReplicaRole::SecondaryReplica,
        primary_term,
        ..Default::default()
    }
}

const TITLES: [&str; 4] = [
    "quick brown fox",
    "lazy dog",
    "the fox and the dog",
    "zebra",
];
const COLOURS: [&str; 3] = ["red", "green", "blue"];

fn doc(pk: usize, round: usize) -> RecordBody {
    let at = pk + round;
    RecordBody::Put(Put {
        pk: format!("pk-{pk}").into_bytes(),
        vectors: vec![],
        payload_encoding: PayloadEncoding::Cbor,
        payload: encode_payload(&[
            (TITLE, Value::Text(format!("{} {round}", TITLES[at % 4]))),
            (TAG, Value::Text(COLOURS[at % 3].into())),
        ]),
    })
}

/// Batch `i` of a round: three Puts over twelve keys, so each round rewrites every key twice,
/// and a DeleteById every fifth Batch.
fn batch(round: usize, i: usize) -> Vec<RecordBody> {
    let mut b: Vec<_> = (0..3).map(|j| doc((3 * i + j) % 12, round)).collect();
    if i % 5 == 4 {
        b.push(delete(&format!("pk-{}", (i + round) % 12)));
    }
    b
}

/// Eight Batches, sealed every four.
fn ingest(h: &Harness, shard: &Shard, round: usize) {
    for i in 0..8 {
        append(shard, &format!("r{round}-{i}"), batch(round, i)).unwrap();
        if i % 4 == 3 {
            seal_now(h, shard);
        }
    }
}

/// Ships `source`'s log to `to` from its next Seq, `max_bytes` at a time, until `to` holds
/// all of it; returns the shipments.
fn catch_up(source: &Shard, to: &Shard, max_bytes: u64) -> usize {
    for shipments in 0.. {
        let records = source.ship_log(to.committed_seq() + 1, max_bytes).unwrap();
        let Some(last) = records.last().map(|r| r.seq) else {
            assert_eq!(to.committed_seq(), source.committed_seq());
            return shipments;
        };
        assert!(matches!(records[0].body, RecordBody::BatchStart(_)));
        assert!(matches!(
            records.last().unwrap().body,
            RecordBody::BatchCommit(_)
        ));
        assert_eq!(block_on(to.append_shipped(records)).unwrap(), last);
    }
    unreachable!()
}

fn gets(shard: &Shard) -> Vec<Option<Revision>> {
    let get = |k| shard.get(format!("pk-{k}").as_bytes()).unwrap();
    (0..12).map(get).collect()
}

fn red() -> Filter {
    Filter::Eq {
        field_id: TAG,
        value: FilterValue::Text("red".into()),
    }
}

fn refused(r: Result<u64, AppendError>, next: u64) -> bool {
    matches!(r, Err(AppendError::ShipRefused { next_seq, .. }) if next_seq == next)
}

#[test]
fn a_compacted_log_ships_only_past_a_retention_pins_seq_which_compaction_keeps_whole() {
    let h = harness_with(derived_config(2));
    let shard = h.open_real();
    ingest(&h, &shard, 0);
    flush_for_compaction(&shard, &h.config);
    let ids: Vec<u64> = shard.packs().iter().map(|p| p.pack_id).collect();
    shard.compact_packs(&ids).unwrap();
    // Compaction dropped superseded Puts and DeleteByIds: no whole Batches from Seq 1.
    let gone = shard.ship_log(1, u64::MAX);
    assert!(
        matches!(gone, Err(LogError::NotShippable { seq: 1, .. })),
        "{gone:?}"
    );

    let pin = shard.take_retention_pin("move-1").unwrap();
    assert_eq!(
        pin.seq,
        shard.committed_seq(),
        "the pinned manifest's last Packed Seq"
    );
    let from = pin.seq + 1;
    ingest(&h, &shard, 1);
    seal_now(&h, &shard);
    flush_for_compaction(&shard, &h.config);
    let past = |shard: &Shard| -> Vec<u64> {
        let packs = shard.packs().into_iter().filter(|p| p.first_seq >= from);
        packs.map(|p| p.pack_id).collect()
    };
    let sealed = past(&shard);
    assert!(sealed.len() > 1, "{sealed:?}");
    let refused = shard.compact_packs(&sealed);
    assert!(
        matches!(refused, Err(LogError::CompactionRefused(_))),
        "{refused:?}"
    );
    // The triggers rewrite only Packs at or below the pin's Seq.
    for _ in 0..10 {
        if !matches!(shard.compact().unwrap(), CompactionOutcome::Compacted(_)) {
            break;
        }
    }
    assert_eq!(past(&shard), sealed, "the sealed Packs past the pin stay");

    let whole = shard.ship_log(from, u64::MAX).unwrap();
    assert_eq!(
        regroup_from(whole.clone(), from - 1),
        committed_from(&shard, from)
    );
    // Bounded reads end at a BatchCommit, and the next starts after it.
    let (mut shipped, mut next) = (Vec::new(), from);
    loop {
        let records = shard.ship_log(next, 1).unwrap();
        let Some(last) = records.last() else { break };
        assert!(matches!(last.body, RecordBody::BatchCommit(_)));
        next = last.seq + 1;
        shipped.extend(records);
    }
    assert_eq!(shipped, whole);
    let inside = shard.ship_log(from + 1, u64::MAX);
    assert!(
        matches!(inside, Err(LogError::NotShippable { .. })),
        "a Seq inside a Batch starts nothing: {inside:?}"
    );

    // Released, the Packs past it compact like any other, and the reader has lost its place.
    shard.release_retention_pin("move-1").unwrap();
    shard.compact_packs(&sealed).unwrap();
    let lost = shard.ship_log(from, u64::MAX);
    assert!(
        matches!(lost, Err(LogError::NotShippable { .. })),
        "{lost:?}"
    );
}

/// What `ship_log(from, max_bytes)` ships by its contract, out of `all`, the committed log as a
/// replay from Seq 1 reads it, every Pack from its start: `None` where it refuses.
fn shipped_by_scan(
    all: &[LogRecord],
    end: u64,
    from: u64,
    max_bytes: u64,
) -> Option<Vec<LogRecord>> {
    let (mut out, mut bytes) = (Vec::<LogRecord>::new(), 0);
    for r in all.iter().filter(|r| r.seq >= from) {
        let starts = matches!(r.body, RecordBody::BatchStart(_));
        if r.seq != from + out.len() as u64 || (out.is_empty() && !starts) {
            return None;
        }
        if let RecordBody::Put(p) = &r.body {
            bytes += p.record_bytes() as u64;
        }
        out.push(r.clone());
        if matches!(r.body, RecordBody::BatchCommit(_)) && bytes >= max_bytes {
            return Some(out);
        }
    }
    (from + out.len() as u64 > end).then_some(out)
}

/// A part of the log is read from the block of its Pack that holds its first Seq, as the Pack's
/// `.dir` places it, not from the Pack's start (thoth-ng-yyyx.81), and ships what a scan of the
/// whole log says it must: from every Seq, at several sizes, over a compacted Pack whose first
/// Seqs are gone and whose later ones are whole, two sealed Packs of many blocks, and the active
/// log. Its frames, shipped as stored (thoth-ng-yyyx.88), are the bytes those records encode to.
#[test]
fn a_part_of_the_log_is_read_from_the_block_holding_its_first_seq_and_ships_as_a_scan_says() {
    let mut config = derived_config(2);
    config.log.seal_size_bytes = 1 << 20;
    let h = harness_with(config);
    let fs = Arc::new(ReadCountingFs::default());
    let shard = h.open(fs.clone());
    // Batches of three keys written once each.
    let once = |batches: std::ops::Range<usize>| {
        for i in batches {
            let puts = (0..3).map(|j| doc(100 + 3 * i + j, 0)).collect();
            append(&shard, &format!("once-{i}"), puts).unwrap();
        }
    };
    // Keys rewritten and deleted, then keys written once, compacted together; then two sealed
    // Packs and the active log.
    ingest(&h, &shard, 0);
    once(0..40);
    seal_now(&h, &shard);
    flush_for_compaction(&shard, &h.config);
    let ids: Vec<u64> = shard.packs().iter().map(|p| p.pack_id).collect();
    shard.compact_packs(&ids).unwrap();
    for range in [40..80, 80..120] {
        once(range);
        seal_now(&h, &shard);
    }
    once(120..130);
    let packs = shard.packs();
    assert_eq!(packs.len(), 3, "{packs:?}");

    let mut all = Vec::new();
    shard.replay(1, |r| all.push(r.clone())).unwrap();
    let end = shard.committed_seq();
    let (mut shipped, mut refused) = (Vec::new(), 0);
    for from in 0..=end + 1 {
        for max_bytes in [1, 1000, u64::MAX] {
            let got = shard.ship_log(from, max_bytes);
            match (&got, shipped_by_scan(&all, end, from, max_bytes)) {
                (Ok(got), Some(want)) => {
                    assert_eq!(*got, want, "from Seq {from}, {max_bytes} bytes");
                    // The frames stored are those the records encode to: the same part's bytes.
                    let mut encoded = Vec::new();
                    want.iter().for_each(|r| r.encode(&mut encoded).unwrap());
                    let frames = shard.ship_frames(from, max_bytes).unwrap();
                    assert!(frames == encoded, "from Seq {from}, {max_bytes} bytes");
                    shipped.push(from);
                }
                (Err(LogError::NotShippable { seq, .. }), None) if *seq == from => refused += 1,
                (_, want) => panic!("from Seq {from}, {max_bytes} bytes: {got:?}, {want:?}"),
            }
        }
    }
    // Refused where compaction left gaps; shipped from inside each Pack, not only its first Seq.
    assert!(refused > 0 && shipped.contains(&(end + 1)));
    for p in &packs {
        let inside = |s: &&u64| (p.first_seq + 1..=p.last_seq).contains(*s);
        assert!(shipped.iter().any(|s| inside(&s)), "{p:?}");
    }

    // A part from a Batch in the last quarter of a Pack reads less than half of it.
    for p in &packs {
        let late = p.last_seq - (p.last_seq - p.first_seq) / 4..=p.last_seq;
        let from = *shipped.iter().find(|s| late.contains(s)).unwrap();
        let path = h.segments().join(format!("doc-{:06}.pack", p.pack_id));
        let before = fs.bytes_read(&path);
        shard.ship_log(from, 1).unwrap();
        let read = fs.bytes_read(&path) - before;
        assert!(read < p.bytes / 2, "{read} bytes from Seq {from}: {p:?}");
    }
}

#[test]
fn a_retention_pin_follows_its_replica_s_durable_seq_so_compaction_waits_only_for_the_rest() {
    let h = harness_with(derived_config(2));
    let shard = h.open_real();
    ingest(&h, &shard, 0);
    let taken = shard.take_retention_pin("move-1").unwrap();
    ingest(&h, &shard, 1);
    seal_now(&h, &shard);
    flush_for_compaction(&shard, &h.config);
    let past: Vec<_> = (shard.packs().into_iter())
        .filter(|p| p.first_seq > taken.seq)
        .collect();
    assert!(past.len() > 1, "{past:?}");

    // Its Replica holds the log through the first Pack past the pin: the pin moves onto the
    // committed manifest, its Seq there, and keeps the time it was taken.
    let through = past[0].last_seq;
    let moved = shard.follow_retention_pin("move-1", through).unwrap();
    let moved = moved.expect("a pin whose Seq rises moves");
    assert_eq!((moved.seq, moved.taken_at_ms), (through, taken.taken_at_ms));
    assert!(moved.manifest_id > taken.manifest_id, "{moved:?}");
    assert_eq!(shard.retention_pins(), std::slice::from_ref(&moved));
    // A Seq that would not rise publishes nothing.
    let manifest = shard.view_manifest_id();
    assert_eq!(
        shard.follow_retention_pin("move-1", through - 1).unwrap(),
        None
    );
    assert_eq!(shard.follow_retention_pin("move-1", through).unwrap(), None);
    assert_eq!(shard.view_manifest_id(), manifest);

    // Compaction may take the Pack the Replica holds, and nothing past it; the log past it
    // ships whole.
    let refused = shard.compact_packs(&[past[0].pack_id, past[1].pack_id]);
    assert!(
        matches!(refused, Err(LogError::CompactionRefused(_))),
        "{refused:?}"
    );
    let below: Vec<u64> = (shard.packs().into_iter())
        .filter(|p| p.last_seq <= through)
        .map(|p| p.pack_id)
        .collect();
    shard.compact_packs(&below).unwrap();
    let rest = shard.ship_log(through + 1, u64::MAX).unwrap();
    assert_eq!(
        regroup_from(rest, through),
        committed_from(&shard, through + 1)
    );

    // Held through the end of the log, the pin's Seq stops at the last Pack: the active log
    // is never compacted anyway.
    let packed = shard.packs().last().unwrap().last_seq;
    let moved = shard.follow_retention_pin("move-1", u64::MAX).unwrap();
    assert_eq!(moved.map(|p| p.seq), Some(packed));
    // A holder with no pin is refused, and nothing is published.
    let manifest = shard.view_manifest_id();
    let refused = shard.follow_retention_pin("move-2", packed);
    assert!(matches!(refused, Err(LogError::Manifest(_))), "{refused:?}");
    assert_eq!(shard.view_manifest_id(), manifest);
}

#[test]
fn a_retention_pin_follows_its_replica_only_past_the_end_of_a_pack() {
    let h = harness_with(derived_config(2));
    let shard = h.open_real();
    ingest(&h, &shard, 0);
    let taken = shard.take_retention_pin("move-1").unwrap();
    ingest(&h, &shard, 1);
    seal_now(&h, &shard);
    let next = (shard.packs().into_iter())
        .find(|p| p.first_seq > taken.seq)
        .unwrap();
    assert!(next.last_seq > next.first_seq, "{next:?}");
    // Held inside the first Pack past the pin, which compaction takes whole: nothing moves.
    let manifest = shard.view_manifest_id();
    let inside = shard
        .follow_retention_pin("move-1", next.last_seq - 1)
        .unwrap();
    assert_eq!(inside, None);
    assert_eq!(shard.view_manifest_id(), manifest);
    assert_eq!(shard.retention_pins(), [taken]);
    // Held past its end, the pin rises to the Seq held.
    let moved = shard
        .follow_retention_pin("move-1", next.last_seq + 1)
        .unwrap();
    assert_eq!(moved.map(|p| p.seq), Some(next.last_seq + 1));
}

#[test]
fn a_secondary_replica_fed_the_log_holds_its_seqs_and_answers_gets_searches_and_op_ids_alike() {
    let (hp, hs) = (
        harness_with(search_config(2)),
        harness_with(search_config(2)),
    );
    let source = hp.open_real();
    block_on(source.set_replica(primary(1))).unwrap();
    // A pin on the first manifest keeps the whole log shippable (CL9).
    assert_eq!(source.take_retention_pin("move-1").unwrap().seq, 0);
    let to = hs.open_real();
    block_on(to.set_replica(secondary(1))).unwrap();

    ingest(&hp, &source, 0);
    catch_up(&source, &to, 256);
    ingest(&hp, &source, 1);
    ingest(&hp, &source, 2);
    block_on(submit_delete_job(&source, &hp.config, 1, &red())).unwrap();
    settle(&source);
    let job = |s: &Shard| s.pin().manifest().visibility.delete_job(1).map(|j| j.state);
    assert_eq!(job(&source), Some(DeleteJobState::Completed));
    assert!(catch_up(&source, &to, 256) > 1, "bounded shipments");

    // The same Batches at the same Seqs, so the same DocKeys, and the same gets: the Delete
    // job's records retire its keys on the Secondary Replica too.
    assert_eq!(committed(&to), committed(&source));
    let records = source.ship_log(1, u64::MAX).unwrap();
    assert_eq!(
        to.ship_log(1, u64::MAX).unwrap(),
        records,
        "the frames as they are: commit times and checksums too"
    );
    assert_eq!(gets(&to), gets(&source));
    assert!(gets(&source).iter().any(Option::is_none), "deletes shipped");

    // Each Replica seals, derives, merges and compacts on its own.
    seal_now(&hs, &to);
    let (on_source, on_to) = (searcher(&hp, &source), searcher(&hs, &to));
    derive_all(&mut deriver_for(&hp, &source, &on_source), &source);
    let steps = derive_all(&mut deriver_for(&hs, &to, &on_to), &to);
    assert!(
        steps.iter().any(|s| matches!(s, Step::Merged { .. })),
        "{steps:?}"
    );
    assert_eq!(job(&to), Some(DeleteJobState::Completed));
    flush_for_compaction(&to, &hs.config);
    let ids: Vec<u64> = to.packs().iter().map(|p| p.pack_id).collect();
    let compacted = to.compact_packs(&ids).unwrap();
    assert!(matches!(compacted, CompactionOutcome::Compacted(_)));
    assert_eq!(gets(&to), gets(&source));

    let tagged = Query {
        filter: Some(Filter::Eq {
            field_id: TAG,
            value: FilterValue::Text("green".into()),
        }),
        top_k: 1000,
        ..Default::default()
    };
    let fox = Query {
        text: Some(TextQuery {
            text: "fox".into(),
            fields: vec![FieldBoost {
                field_id: TITLE,
                boost: 1.0,
            }],
        }),
        top_k: 1000,
        ..Default::default()
    };
    let hits = |s: &thoth_engine::search::Searcher, shard: &Shard, q: &Query| {
        let r = s.search(&shard.search_view(), q).unwrap();
        r.hits.iter().map(|h| h.doc_key).collect::<Vec<DocKey>>()
    };
    let green = hits(&on_source, &source, &tagged);
    assert!(!green.is_empty());
    assert_eq!(hits(&on_to, &to, &tagged), green);
    // Scores rest on each Replica's own Segments; the documents found do not.
    let sorted = |mut k: Vec<DocKey>| {
        k.sort();
        k
    };
    let foxes = sorted(hits(&on_source, &source, &fox));
    assert!(!foxes.is_empty());
    assert_eq!(sorted(hits(&on_to, &to, &fox)), foxes);

    // Named the Primary Replica, it dedupes a retry onto the Ack the source recorded, and
    // refuses the Op id with other content, as the source does.
    block_on(to.set_replica(primary(2))).unwrap();
    let retry = |s: &Shard, op: &str, content: Vec<RecordBody>| {
        let appended = s.append_batch_within(op.into(), content, Duration::ZERO);
        block_on(appended)
    };
    for (op, content) in [("r0-0", batch(0, 0)), ("r2-7", batch(2, 7))] {
        let a = retry(&source, op, content.clone()).unwrap();
        let b = retry(&to, op, content).unwrap();
        assert!(a.deduped && b.deduped, "{op}");
        assert_eq!(a.ack, b.ack, "{op}");
        for s in [&source, &to] {
            let other = retry(s, op, vec![doc(0, 9)]);
            assert!(matches!(other, Err(AppendError::OpIdConflict)), "{op}");
        }
    }
    // And each Op id expires at its BatchCommit's time plus the retention on both, though the
    // Secondary Replica's own clock stood earlier when it appended the Batch.
    let committed_at = records.iter().find_map(|r| match &r.body {
        RecordBody::BatchCommit(c) if c.op_id == b"r2-7" => Some(c.committed_at_ms),
        _ => None,
    });
    let expiry = committed_at.unwrap() + hp.config.log.op_id_retention.as_millis() as u64;
    for (now, deduped) in [(expiry - 1, true), (expiry, false)] {
        hp.clock.set(now);
        hs.clock.set(now);
        for s in [&source, &to] {
            let r = retry(s, "r2-7", batch(2, 7)).unwrap();
            assert_eq!(r.deduped, deduped, "at {now}, expiry {expiry}");
        }
    }
}

#[test]
fn shipped_records_that_do_not_continue_the_log_are_refused_and_append_nothing() {
    let (hp, hs) = (harness(), harness());
    let source = hp.open_real();
    for i in 0..3 {
        append(&source, &format!("b{i}"), batch(0, i)).unwrap();
    }
    let all = source.ship_log(1, u64::MAX).unwrap();
    let batches: Vec<Vec<LogRecord>> = {
        let ends = all
            .iter()
            .filter(|r| matches!(r.body, RecordBody::BatchCommit(_)));
        let mut start = 0;
        ends.map(|end| {
            let b = all[start..=(end.seq - 1) as usize].to_vec();
            start = end.seq as usize;
            b
        })
        .collect()
    };
    let to = hs.open_real();
    let ship = |records: Vec<LogRecord>| block_on(to.append_shipped(records));
    assert!(
        refused(ship(all.clone()), 1),
        "a Primary Replica writes its own log"
    );
    block_on(to.set_replica(secondary(1))).unwrap();

    let mut forged = batches[0].clone();
    if let RecordBody::Put(p) = &mut forged[1].body {
        p.pk = b"forged".to_vec();
    }
    let cut = batches[0][..batches[0].len() - 1].to_vec();
    for bad in [batches[1].clone(), cut, forged] {
        assert!(refused(ship(bad), 1));
        assert_eq!(to.committed_seq(), 0, "nothing appended");
    }
    assert_eq!(ship(vec![]).unwrap(), 0);
    let first_end = batches[0].last().unwrap().seq;
    assert_eq!(ship(batches[0].clone()).unwrap(), first_end);
    assert!(
        refused(ship(batches[0].clone()), first_end + 1),
        "held already"
    );
    assert!(
        refused(ship(batches[2].clone()), first_end + 1),
        "skips a Batch"
    );
    ship(all[first_end as usize..].to_vec()).unwrap();
    assert_eq!(committed(&to), committed(&source));
    assert_eq!(gets(&to), gets(&source));
}

/// A shipment carries its Primary Replica's Primary term: one below the Secondary Replica's
/// is refused, appending nothing; at or above it, appended (CL5).
#[test]
fn a_shipment_under_a_primary_term_below_the_secondary_replica_s_is_refused_and_appends_nothing() {
    let (hp, hs) = (harness(), harness());
    let source = hp.open_real();
    for i in 0..2 {
        append(&source, &format!("b{i}"), batch(0, i)).unwrap();
    }
    let all = source.ship_log(1, u64::MAX).unwrap();
    let to = hs.open_real();
    block_on(to.set_replica(secondary(3))).unwrap();
    let ship = |term, records| block_on(to.append_shipped_under(term, records)).map(|r| r.0);
    let stale = ship(2, all.clone());
    assert!(
        matches!(
            stale,
            Err(AppendError::StalePrimaryTerm {
                primary_term: 2,
                current: 3
            })
        ),
        "{stale:?}"
    );
    assert_eq!(to.durable_seq(), 0, "nothing appended");
    let last = all.last().unwrap().seq;
    assert_eq!(ship(3, all).unwrap(), last);
    assert_eq!(gets(&to), gets(&source));
}

#[test]
fn a_crash_on_either_side_resumes_from_the_last_durable_seq_with_nothing_duplicated_or_skipped() {
    for point in ["commit.appended", "commit.synced", "commit.recorded"] {
        secondary_crash(point);
        source_crash(point);
    }
}

/// Opens the source on `fs` as the Primary Replica under Primary term 1, its log pinned whole,
/// and the Secondary Replica on `to_fs`.
fn pair(
    hp: &Harness,
    hs: &Harness,
    fs: Arc<dyn thoth_engine::fs::Fs>,
    to_fs: Arc<dyn thoth_engine::fs::Fs>,
) -> (Shard, Shard) {
    let source = hp.open(fs);
    block_on(source.set_replica(primary(1))).unwrap();
    source.take_retention_pin("move-1").unwrap();
    let to = hs.open(to_fs);
    block_on(to.set_replica(secondary(1))).unwrap();
    (source, to)
}

/// A power cut at `point` while the Secondary Replica appends a shipment: it recovers the
/// shipment whole or not at all, refuses what it holds, and resumes from its next Seq.
fn secondary_crash(point: &str) {
    let (hp, hs) = (
        harness_with(derived_config(2)),
        harness_with(derived_config(2)),
    );
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let (source, to) = pair(&hp, &hs, unsynced_fs(), fault.clone());
    ingest(&hp, &source, 0);
    ingest(&hp, &source, 1);
    let first = source.ship_log(1, 256).unwrap();
    block_on(to.append_shipped(first.clone())).unwrap();
    let before = to.committed_seq();
    let shipment = source.ship_log(before + 1, 256).unwrap();
    let after = shipment.last().unwrap().seq;
    fault.arm_crash_point(point);
    let crashed = block_on(to.append_shipped(shipment));
    assert!(crashed.is_err() && fault.crashed(), "{point}: {crashed:?}");
    drop(to);

    let to = hs.open(fault.recover());
    let durable = to.committed_seq();
    let want = if point == "commit.appended" {
        before
    } else {
        after
    };
    assert_eq!(durable, want, "{point}: the shipment is whole or absent");
    assert_eq!(to.replica(), secondary(1), "{point}");
    let again = block_on(to.append_shipped(first));
    assert!(refused(again, durable + 1), "{point}: held already");
    catch_up(&source, &to, 256);
    assert_eq!(committed(&to), committed(&source), "{point}");
    assert_eq!(gets(&to), gets(&source), "{point}");
}

/// A power cut at `point` while the source commits a Batch, the Secondary Replica part way
/// behind: the source recovers its committed prefix and its retention pin, and the Secondary
/// Replica follows on from its own next Seq.
fn source_crash(point: &str) {
    let (hp, hs) = (
        harness_with(derived_config(2)),
        harness_with(derived_config(2)),
    );
    let fault = Arc::new(FaultFs::new(unsynced_fs()));
    let (source, to) = pair(&hp, &hs, fault.clone(), unsynced_fs());
    ingest(&hp, &source, 0);
    block_on(to.append_shipped(source.ship_log(1, 256).unwrap())).unwrap();
    assert!(to.committed_seq() < source.committed_seq());
    fault.arm_crash_point(point);
    assert!(append(&source, "in-doubt", batch(1, 0)).is_err(), "{point}");
    drop(source);

    let source = hp.open(fault.recover());
    assert_eq!(
        source.retention_pins().len(),
        1,
        "{point}: the pin survives"
    );
    for i in 1..8 {
        append(&source, &format!("r1-{i}"), batch(1, i)).unwrap();
    }
    seal_now(&hp, &source);
    flush_for_compaction(&source, &hp.config);
    let compacted = source.compact().unwrap();
    assert!(
        matches!(compacted, CompactionOutcome::Idle),
        "{point}: the pin holds the log"
    );
    catch_up(&source, &to, 256);
    let in_doubt = committed(&source).iter().any(|b| b.op_id == b"in-doubt");
    assert_eq!(in_doubt, point != "commit.appended", "{point}");
    assert_eq!(committed(&to), committed(&source), "{point}");
    assert_eq!(gets(&to), gets(&source), "{point}");
}
