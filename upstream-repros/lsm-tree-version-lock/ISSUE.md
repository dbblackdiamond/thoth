<!--
Not part of the issue. Open it at https://github.com/fjall-rs/lsm-tree/issues/new
- Title: the line below, without the "# ".
- Body: everything after the "---" line, to the end of this file.
-->

# Reads and writes block while a flush or compaction syncs the version file under the version history write lock

---

**Versions:** lsm-tree 3.1.10, used by fjall 3.1.13 (the latest releases on crates.io). lsm-tree `main` (fd142c54) has the same code. The [`v4` branch](https://github.com/fjall-rs/lsm-tree/tree/21db06118eebc76dfc1e29f9203ae7e22a221bb4) (4.0.0-rc.1) appears not to have the problem: it syncs the version before taking the lock (see possible fix 3).

## What happens

Installing a new version holds `version_history.write()` for the whole time the version file is written and synced. Every read and every write to the tree needs `version_history.read()`, so they all wait for that I/O to finish.

The flush path:

- `Tree::register_tables` (`src/tree/mod.rs:449-451`) takes the `compaction_state` mutex and then `version_history.write()`, and calls `SuperVersions::upgrade_version` (`src/tree/mod.rs:463`).
- `upgrade_version_with_seqno` (`src/version/super_version.rs:136-143`) calls `persist_version` before `append_version`.
- `persist_version` (`src/version/persist.rs:12-54`) creates `v{id}`, writes it, then calls `sync_all` (`:41`) and `fsync_directory` (`:44`). It then calls `rewrite_atomic` on `current` (`:51`).
- `rewrite_atomic` (`src/file.rs:112-140`) writes a temp file, calls `sync_all` (`:122`), renames it over `current` (`:123`), reopens it and calls `sync_all` again (`:128-129`), then calls `fsync_directory` (`:136`).
- After that, still under the same lock, `SuperVersions::maintenance` (`src/version/super_version.rs:70-105`) unlinks old `v{id}` files.

So one flush holds the write lock across five syncs, a rename and an unlink. On macOS each `sync_all` is `F_FULLFSYNC`.

Compaction installs its versions the same way:

- `move_tables`: `src/compaction/worker.rs:190`, `:225`
- `drop_tables`: `src/compaction/worker.rs:617`, `:655`
- `merge_tables`: `src/compaction/worker.rs:533` → `StandardCompaction::finish` (`src/compaction/flavour.rs:393-443`). Here the write lock is also held across `consume_writer` (`flavour.rs:406`). That call finishes the last output table, including its `sync_all` and directory fsync (`src/table/writer/mod.rs:519`, `:528`), and runs `Table::recover` on every output table.
- `Tree::clear` (`src/tree/mod.rs:266-279`) and ingestion (`src/tree/ingest.rs:277`) also persist under the write lock.

These callers wait on the lock:

- **Read lock:** `get` → `get_internal_entry` (`src/tree/mod.rs:157-166`), range and prefix iterators (`create_range`, `:884-889`), `current_version` (`:168-175`, used by `l0_run_count`, `table_count`, `disk_space`, …), `active_memtable` (`:541-548`), `sealed_memtable_count` (`:332-340`), `approximate_len` and `get_highest_memtable_seqno`. Writes take it too: `insert` and `remove` go through `append_entry` (`:915-923`).
- **Write lock** (queued behind the install): `rotate_memtable` (`:551-553`) and `get_version_history_lock` (`:95-99`). fjall takes the second one in `Keyspace::request_rotation` (fjall `src/keyspace/mod.rs:823-834`), which an insert calls when the memtable is full, and in `inner_rotate_memtable`'s version GC (`:772`).

In fjall the stall spreads to the whole database. `Keyspace::insert` (fjall `src/keyspace/mod.rs:924-952`) and `WriteBatch::commit` (fjall `src/batch/mod.rs:106-166`) call `tree.insert` while holding the journal mutex. An insert that is blocked on one tree's version lock therefore also blocks writers to every other keyspace.

## Impact

Every reader and writer of a tree waits as long as the slowest sync in a version install. Disk load from other processes on the same filesystem makes those syncs slower.

In a database built on fjall 3.1.13, on macOS (APFS, so `sync_all` is `F_FULLFSYNC`) with other disk load on the same volume, writes to one tree stopped for 9-13 s. Stack samples of the process showed the lock holder was a flush worker in `register_tables` → `upgrade_version` → `persist_version` → `rewrite_atomic` → `persist_temp_file` → `rename(2)` in 1263 of 1292 samples. Meanwhile the blocked threads were in `SuperVersions::read` (from `get_internal_entry`, `active_memtable`, `sealed_memtable_count`, `current_version`) or `SuperVersions::write` (from `rotate_memtable`).

On Linux (ext4 on NVMe) under heavy disk load, we have seen no stall over 1 s. Fsync is much cheaper there, but the lock is still held across every sync, and reads wait up to a few hundred milliseconds (see the reproduction below).

## Where we see it

We hit this in [Thoth](https://github.com/dbblackdiamond/thoth), a search and document database. Its storage engine keeps each shard's primary-key index, operation-id table (used to answer retried writes) and visibility state in fjall keyspaces ([`thoth-engine/src/log/engine.rs`](https://github.com/dbblackdiamond/thoth/blob/0f5bb37e08be368e60ccd8698a658d0bc1ad9807/thoth-engine/src/log/engine.rs#L545-L553)). Each shard has a single writer thread. For every batch it:

- looks the batch's operation ids up ([`ops.rs`](https://github.com/dbblackdiamond/thoth/blob/0f5bb37e08be368e60ccd8698a658d0bc1ad9807/thoth-engine/src/log/ops.rs#L87-L101));
- reads and writes those keyspaces;
- after the batch, rotates the largest memtables to keep them within a memory budget and counts the sealed ones ([`engine.rs`](https://github.com/dbblackdiamond/thoth/blob/0f5bb37e08be368e60ccd8698a658d0bc1ad9807/thoth-engine/src/log/engine.rs#L612-L629)), and waits while too many are sealed ([`engine.rs`](https://github.com/dbblackdiamond/thoth/blob/0f5bb37e08be368e60ccd8698a658d0bc1ad9807/thoth-engine/src/log/engine.rs#L583-L605));
- rotates its memtables once the shard has been quiet for a while ([`writer.rs`](https://github.com/dbblackdiamond/thoth/blob/0f5bb37e08be368e60ccd8698a658d0bc1ad9807/thoth-engine/src/log/writer.rs#L606-L613)).

While one of those keyspaces installs a version, the writer waits on its version lock, so the shard accepts no writes until the install's syncs finish. In a replicated build we are working on, the same writer applies writes the replicas have already agreed on. A 9-13 s stall there held a replica back long enough that a planned hand-over of the primary role to it failed. We have removed the waits on our own locks around these calls; the version lock is the one left.

## Reproduction

The repro is a standalone binary that depends only on fjall 3.1.13. Four reader threads do point reads every ~0.5 ms and time each one. One writer overwrites 5,000 keys of 1 KiB at ~2 MiB/s with 2 MiB memtables, so the tree flushes and compacts throughout the run. It prints p50, p99, p99.9, max, and the number of reads at or above 100 ms and 1 s.

(a) Deterministic, any OS: the same binary built against lsm-tree 3.1.10 with this sleep added to `rewrite_atomic`. The sleep stands in for one slow sync:

```diff
--- a/src/file.rs
+++ b/src/file.rs
@@ -120,6 +120,10 @@ pub fn rewrite_atomic(path: &Path, content: &[u8]) -> std::io::Result<()> {
     temp_file.write_all(content)?;
     temp_file.flush()?;
     temp_file.as_file_mut().sync_all()?;
+    // repro: stand-in for a slow sync (the caller holds the version history write lock)
+    if let Some(ms) = std::env::var("LSM_SLOW_SYNC_MS").ok().and_then(|v| v.parse().ok()) {
+        std::thread::sleep(std::time::Duration::from_millis(ms));
+    }
     persist_temp_file(temp_file, path)?;
```

(b) Unpatched, with and without a disk-load generator on the same filesystem. The generator runs 4 threads that rewrite a 256 KiB file atomically (write, fsync, rename, fsync dir) and 1 thread that streams writes with an fsync every 64 MiB.

Results on Linux 5.15 (Ubuntu 22.04), ext4 on LVM on an NVMe SSD, a 6-core desktop CPU, rustc 1.99.1; 4 readers, `get` latency, (a) 30 s and (b) 60 s a run:

| run | reads | p50 | p99 | p99.9 | max | reads ≥ 100 ms | reads ≥ 1 s |
|---|---|---|---|---|---|---|---|
| (a) delay 0 | 188,875 | 0.004 ms | 0.022 ms | 0.184 ms | 11.0 ms | 0 | 0 |
| (a) delay 200 ms | 152,490 | 0.004 ms | 0.028 ms | 0.188 ms | 405.2 ms | 115 | 0 |
| (a) delay 1 s | 88,118 | 0.004 ms | 0.030 ms | 0.161 ms | 1,011.4 ms | 64 | 64 |
| (b) no disk load | 378,715 | 0.004 ms | 0.023 ms | 0.191 ms | 6.4 ms | 0 | 0 |
| (b) disk load, 4 threads | 377,963 | 0.005 ms | 0.028 ms | 0.065 ms | 241.7 ms | 28 | 0 |
| (b) disk load, 16 threads | 362,217 | 0.004 ms | 0.034 ms | 0.069 ms | 432.3 ms | 96 | 0 |

With the injected delay, the slowest read is the delay itself, or twice it when two installs come back to back (flush then compaction: 405 ms at 200 ms); with none, reads stay under 11 ms. Unpatched, a point read whose median is 4 µs waits up to 242 ms beside the 4-thread disk load (whose own fsyncs reach p99 128 ms, max 613 ms) and up to 432 ms beside 16 threads (fsync p99 183 ms, max 463 ms): one slow sync during a version install stops every reader for its length. Inserts show the same maxima (596 ms and 432 ms). On macOS, where each `sync_all` is `F_FULLFSYNC`, the same pattern reached seconds in the database described above.

The full repro is below: a `Cargo.toml` and one `src/main.rs`.

<details>
<summary>How to run it</summary>

```sh
cargo run --release                          # (b) no disk load
DISK_LOAD_THREADS=4 cargo run --release      # (b) with disk load
SECS=60 READERS=4 cargo run --release        # other settings: see the top of src/main.rs

# (a) the injected delay: copy lsm-tree 3.1.10 next to Cargo.toml and apply the diff above
cp -r ~/.cargo/registry/src/index.crates.io-*/lsm-tree-3.1.10 lsm-tree
#   (apply the diff to lsm-tree/src/file.rs), then add to Cargo.toml:
#   [patch.crates-io]
#   lsm-tree = { path = "lsm-tree" }
LSM_SLOW_SYNC_MS=200 cargo run --release
```

The database and the load files go in `target/repro-data` (set `DIR` to put them on another filesystem); it is removed before and after a run and stays under ~2 GB.

</details>

<details>
<summary>Cargo.toml</summary>

```toml
[package]
name = "lsm-tree-version-lock"
version = "0.1.0"
edition = "2021"
publish = false

[[bin]]
name = "repro"
path = "src/main.rs"

[dependencies]
fjall = "=3.1.13" # resolves lsm-tree 3.1.10
```

</details>

<details>
<summary>src/main.rs</summary>

```rust
//! Point reads on a fjall keyspace while a writer keeps the tree flushing and
//! compacting; prints each operation's latency distribution.
//!
//! Environment (all optional):
//!   SECS (30)              measured run length
//!   READERS (4)            reader threads, each doing a point read every ~0.5 ms
//!   MEMTABLE_KIB (2048)    max memtable size: small, so flushes are frequent
//!   WRITE_KIB_PER_MS (2)   writer pace, in 1 KiB values per millisecond
//!   DISK_LOAD_THREADS (0)  threads rewriting a 256 KiB file atomically in a loop
//!                          (write, fsync, rename, fsync dir), plus one thread
//!                          streaming writes with an fsync every 64 MiB, beside the db
//!   DIR (target/repro-data) where the db and the load files go (removed first and after)
use fjall::{Database, KeyspaceCreateOptions};
use std::{
    env, fs,
    io::{Seek, Write},
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering::Relaxed},
        Arc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const KEYS: u64 = 5_000;

type Samples = JoinHandle<Vec<Duration>>;

fn var(name: &str, default: u64) -> u64 {
    env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn main() -> fjall::Result<()> {
    let secs = var("SECS", 30);
    let readers = var("READERS", 4);
    let memtable_kib = var("MEMTABLE_KIB", 2048);
    let kib_per_ms = var("WRITE_KIB_PER_MS", 2).max(1);
    let load_threads = var("DISK_LOAD_THREADS", 0);
    let dir = PathBuf::from(env::var("DIR").unwrap_or_else(|_| "target/repro-data".into()));
    println!(
        "os={} secs={secs} readers={readers} memtable_kib={memtable_kib} \
         write_kib_per_ms={kib_per_ms} disk_load_threads={load_threads} LSM_SLOW_SYNC_MS={}",
        env::consts::OS,
        env::var("LSM_SLOW_SYNC_MS").unwrap_or_else(|_| "-".into()),
    );

    let _ = fs::remove_dir_all(&dir);
    let db = Database::builder(dir.join("db")).open()?;
    let ks = db.keyspace("data", || {
        KeyspaceCreateOptions::default().max_memtable_size(memtable_kib << 10)
    })?;
    let value = vec![7u8; 1024];
    for k in 0..KEYS {
        ks.insert(k.to_be_bytes(), &value)?;
    }

    let stop = Arc::new(AtomicBool::new(false));
    let load_dir = dir.join("load");
    fs::create_dir_all(&load_dir)?;
    let rewrites: Vec<Samples> = (0..load_threads)
        .map(|i| spawn_rewrite(load_dir.clone(), i, stop.clone()))
        .collect();
    let stream = (load_threads > 0).then(|| spawn_stream(load_dir.clone(), stop.clone()));

    let reads: Vec<Samples> = (0..readers)
        .map(|r| {
            let (ks, stop) = (ks.clone(), stop.clone());
            thread::spawn(move || {
                let mut x = r * 7919 + 1; // xorshift state, never 0
                let mut lat = vec![];
                while !stop.load(Relaxed) {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    let t = Instant::now();
                    ks.get((x % KEYS).to_be_bytes()).expect("get");
                    lat.push(t.elapsed());
                    thread::sleep(Duration::from_micros(500));
                }
                lat
            })
        })
        .collect();

    let writes: Samples = {
        let (ks, stop) = (ks.clone(), stop.clone());
        thread::spawn(move || {
            let mut lat = vec![];
            let mut i = 0u64;
            while !stop.load(Relaxed) {
                let t = Instant::now();
                ks.insert((i * 7 % KEYS).to_be_bytes(), &value)
                    .expect("insert");
                lat.push(t.elapsed());
                i += 1;
                if i.is_multiple_of(kib_per_ms) {
                    thread::sleep(Duration::from_millis(1));
                }
            }
            lat
        })
    };

    thread::sleep(Duration::from_secs(secs));
    stop.store(true, Relaxed);

    report("get", join_all(reads));
    report("insert (incl. fjall throttling)", writes.join().unwrap());
    report("load fsync, 256 KiB rewrite", join_all(rewrites));
    report("load fsync, 64 MiB stream", join_all(stream));

    drop(ks);
    drop(db);
    let _ = fs::remove_dir_all(&dir);
    Ok(())
}

fn join_all(handles: impl IntoIterator<Item = Samples>) -> Vec<Duration> {
    handles
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect()
}

fn report(name: &str, mut lat: Vec<Duration>) {
    if lat.is_empty() {
        return;
    }
    lat.sort();
    let ms = |d: Duration| d.as_secs_f64() * 1e3;
    let q = |p: f64| ms(lat[((lat.len() - 1) as f64 * p) as usize]);
    let over = |limit: u64| lat.iter().filter(|d| ms(**d) >= limit as f64).count();
    println!(
        "{name:<32} n={:<8} p50={:.3}ms p99={:.3}ms p99.9={:.3}ms max={:.1}ms >=100ms={} >=1s={}",
        lat.len(),
        q(0.5),
        q(0.99),
        q(0.999),
        q(1.0),
        over(100),
        over(1000),
    );
}

/// Rewrites a 256 KiB file atomically in a loop, timing each fsync.
fn spawn_rewrite(dir: PathBuf, i: u64, stop: Arc<AtomicBool>) -> Samples {
    thread::spawn(move || {
        let blob = vec![1u8; 256 << 10];
        let (tmp, dst) = (dir.join(format!("a{i}.tmp")), dir.join(format!("a{i}")));
        let mut lat = vec![];
        while !stop.load(Relaxed) {
            let mut f = fs::File::create(&tmp).unwrap();
            f.write_all(&blob).unwrap();
            lat.push(timed(|| f.sync_all()));
            fs::rename(&tmp, &dst).unwrap();
            lat.push(timed(|| fs::File::open(&dir)?.sync_all()));
        }
        lat
    })
}

/// Streams 4 MiB writes over a 1 GiB file, timing an fsync every 64 MiB.
fn spawn_stream(dir: PathBuf, stop: Arc<AtomicBool>) -> Samples {
    thread::spawn(move || {
        let blob = vec![2u8; 4 << 20];
        let mut f = fs::File::create(dir.join("stream")).unwrap();
        let mut lat = vec![];
        let mut written: u64 = 0;
        while !stop.load(Relaxed) {
            f.write_all(&blob).unwrap();
            written += blob.len() as u64;
            if written.is_multiple_of(64 << 20) {
                lat.push(timed(|| f.sync_all()));
            }
            if written.is_multiple_of(1 << 30) {
                f.rewind().unwrap();
            }
        }
        lat
    })
}

fn timed(op: impl FnOnce() -> std::io::Result<()>) -> Duration {
    let t = Instant::now();
    op().unwrap();
    t.elapsed()
}
```

</details>

## Possible fixes (suggestions)

1. **Write and sync the version file before taking the write lock.** Take the write lock only to swap the in-memory version. A sketch:
   - Serialize installers with a mutex of their own. `compaction_state` already serializes flush and compaction installs; `clear` and ingestion would need to take it too.
   - Under that mutex, compute the next `Version` from the latest one and call `persist_version`.
   - Then take `version_history.write()`, build the new `SuperVersion` from the then-latest one, `append_version`, and bump `visible_seqno`.

   Constraints we see:
   - **Version ids:** these stay monotonic, and the persisted version is the one that gets installed, as long as every path that changes the on-disk `Version` goes through the installer mutex.
   - **Memtable changes:** `rotate_memtable` and `clear_active_memtable` change the latest `SuperVersion`'s memtables without persisting anything. The installer's own memtable edit (dropping the flushed sealed memtables) has to be applied to the latest `SuperVersion` under the write lock, not to the one it read before persisting.
   - **Seqno:** the version file does not encode the `SuperVersion` seqno, so `seqno.next()` can still be taken under the write lock at install time.
   - **Crash safety:** unchanged. `v{id}` and `current` are synced before the in-memory swap, as today. A crash between persist and swap leaves a durable version that recovery loads, which can already happen between `persist_version` and `append_version`.
2. **Move the rest of the I/O out from under the lock.** In `merge_tables`, call `consume_writer` before taking the write lock, since finishing the last table and recovering the outputs do not need the version. Also move the unlinks in `maintenance` after the lock is released (#328 does this for freeing memtables).
3. **Backport the v4 design.** The `v4` branch (4.0.0-rc.1) seems to do this already. Its [`register_flush`](https://github.com/fjall-rs/lsm-tree/blob/21db06118eebc76dfc1e29f9203ae7e22a221bb4/src/version_set/io.rs#L213-L244) and [`register_compaction`](https://github.com/fjall-rs/lsm-tree/blob/21db06118eebc76dfc1e29f9203ae7e22a221bb4/src/version_set/io.rs#L178-L206) call `persister.persist(..)` first, and only then hand the result to the in-memory version set, which takes its write lock for the install alone ([`mem.rs`](https://github.com/fjall-rs/lsm-tree/blob/21db06118eebc76dfc1e29f9203ae7e22a221bb4/src/version_set/mem.rs#L279-L305)). A 3.x fix would help users who cannot move to 4 yet.

Related: fjall-rs/fjall#347 is about the same kind of stall in fjall, where the journal mutex is held across the flush worker's journal fsync (fjall `src/worker_pool.rs:192`, `:227`). That one blocks writers only.
