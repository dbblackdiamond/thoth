//! Power cuts at every durable fs op while a schema change registers two definitions and
//! the Deriver backfills them (and, with `replace`, replaces one) over existing Segments.
mod common;
use ciborium::Value;
use common::derived::*;
use common::search::*;
use common::*;
use std::path::Path;
use std::sync::Arc;
use thoth_engine::derived::Step;
use thoth_engine::fs::{FaultFs, Fs, OpKind};
use thoth_engine::log::Shard;
use thoth_engine::schema::IndexState;
use thoth_engine::search::{AnalyzerConfig, IndexDefinition, Searcher};
use thoth_format::{encode_payload, PayloadEncoding, Put, RecordBody};

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let target = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &target);
        } else {
            std::fs::copy(e.path(), target).unwrap();
        }
    }
}

fn doc(i: usize) -> RecordBody {
    RecordBody::Put(Put {
        pk: format!("pk-{}", i % 7).into_bytes(),
        vectors: vec![],
        payload_encoding: PayloadEncoding::Cbor,
        payload: encode_payload(&[
            (
                TITLE,
                Value::Text(
                    if i.is_multiple_of(2) {
                        "fox run"
                    } else {
                        "lazy dog"
                    }
                    .into(),
                ),
            ),
            (BODY, Value::Text(format!("body {i}"))),
            (TAG, Value::Text(["red", "green"][i % 2].into())),
        ]),
    })
}

fn template() -> Harness {
    let h = harness_with(search_config(64));
    let shard = h.open(unsynced_fs());
    let s = Searcher::new(
        &shard,
        vec![IndexDefinition::text(BODY, AnalyzerConfig::default())],
        &h.config,
    )
    .unwrap();
    let mut d = deriver_for(&h, &shard, &s);
    for r in 0..3 {
        append(
            &shard,
            &format!("op-{r}"),
            (0..6).map(|i| doc(r * 4 + i)).collect(),
        )
        .unwrap();
        seal_now(&h, &shard);
    }
    derive_all(&mut d, &shard);
    h
}

fn fresh(t: &Harness) -> Harness {
    let h = harness_with(t.config.clone());
    copy_dir(&t.root, &h.root);
    h
}

fn drain(h: &Harness, shard: &Shard) {
    let s = Searcher::new(
        shard,
        vec![IndexDefinition::text(BODY, AnalyzerConfig::default())],
        &h.config,
    )
    .unwrap();
    let mut d = deriver_for(h, shard, &s);
    for _ in 0..200 {
        match d.step() {
            Ok(Step::Idle) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

fn defs() -> [IndexDefinition; 3] {
    [
        IndexDefinition::text(TITLE, AnalyzerConfig::default()),
        IndexDefinition::filter(TAG),
        // replaces the first: another analyzer on the same field and kind
        IndexDefinition::text(
            TITLE,
            AnalyzerConfig {
                stemmer: None,
                ..Default::default()
            },
        ),
    ]
}

/// Registers the definitions and drains; stops at the first error (the cut).
fn work(h: &Harness, shard: &Shard) {
    let s = match Searcher::new(
        shard,
        vec![IndexDefinition::text(BODY, AnalyzerConfig::default())],
        &h.config,
    ) {
        Ok(s) => s,
        Err(_) => return,
    };
    let Ok(mut d) = thoth_engine::derived::Deriver::new(
        shard,
        thoth_engine::derived::IndexBuildPool::new(&h.config),
        s.builders(),
        h.config.clone(),
    ) else {
        return;
    };
    for def in defs() {
        if shard.add_index(def).is_err() {
            return;
        }
        for _ in 0..200 {
            match d.step() {
                Ok(Step::Idle) => break,
                Err(_) => return,
                Ok(_) => {}
            }
        }
    }
}

fn check(h: &Harness, fs: Arc<dyn Fs>, what: &str) {
    let shard = h
        .try_open(fs)
        .unwrap_or_else(|e| panic!("{what}: reopen {e}"));
    for def in defs() {
        shard
            .add_index(def)
            .unwrap_or_else(|e| panic!("{what}: re-add {e}"));
    }
    drain(h, &shard);
    let pin = shard.pin();
    let m = pin.manifest();
    let live: Vec<_> = m.schema.live().collect();
    assert!(
        live.iter()
            .all(|i| m.index_state(i.definition_id) == Some(IndexState::Active)),
        "{what}: not all Active: {:?}",
        live.iter()
            .map(|i| (i.definition_id, m.index_state(i.definition_id)))
            .collect::<Vec<_>>()
    );
    for s in &m.segments {
        for i in &s.indexes {
            for f in &i.files {
                assert!(h.root.join(f).exists(), "{what}: {f} missing");
            }
        }
    }
    shard.publish(Default::default()).unwrap();
    shard.publish(Default::default()).unwrap();
    shard.gc().unwrap();
    let files: Vec<String> = shard.pin().manifest().derived_files().collect();
    for e in std::fs::read_dir(h.root.join("indexes")).unwrap() {
        let n = e.unwrap().file_name().into_string().unwrap();
        assert!(
            files.contains(&format!("indexes/{n}")),
            "{what}: indexes/{n} left behind"
        );
    }
}

#[test]
fn a_power_cut_anywhere_in_a_schema_change_and_its_backfill_recovers() {
    let t = template();
    let counts: Vec<(OpKind, u64, u64)> = {
        let h = fresh(&t);
        let fault = Arc::new(FaultFs::new(unsynced_fs()));
        let shard = h.open(fault.clone());
        let start: Vec<_> = OpKind::ALL
            .iter()
            .map(|&k| (k, fault.op_count(k)))
            .collect();
        work(&h, &shard);
        start
            .iter()
            .map(|&(k, b)| (k, b, fault.op_count(k) - b))
            .collect()
    };
    let mut cuts = 0;
    for (op, base, n) in &counts {
        if ![
            OpKind::Create,
            OpKind::Append,
            OpKind::SyncData,
            OpKind::Rename,
            OpKind::SyncDir,
            OpKind::Remove,
        ]
        .contains(op)
        {
            continue;
        }
        for nth in 1..=*n {
            let h = fresh(&t);
            let fault = Arc::new(FaultFs::with_partial_dir_entries(unsynced_fs(), nth));
            if let Ok(shard) = h.try_open(fault.clone()) {
                fault.crash_at(*op, base + nth);
                work(&h, &shard);
            }
            check(&h, fault.recover(), &format!("{op:?} #{nth}"));
            cuts += 1;
        }
    }
    assert!(cuts > 100, "{cuts} power cuts");
}
