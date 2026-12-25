# lsm-tree version lock held across the version file's syncs

A standalone reproduction for the upstream report in `ISSUE.md`. It depends only on fjall 3.1.13, which uses lsm-tree 3.1.10. It has its own `[workspace]` table, so it is not part of the surrounding workspace.

The binary (`src/main.rs`) works like this:

- It opens a keyspace with 2 MiB memtables and writes 5,000 keys of 1 KiB.
- One writer overwrites those keys at ~2 MiB/s, so the tree flushes and compacts throughout the run.
- Four readers each do a point read every ~0.5 ms and time it.
- At the end it prints n, p50, p99, p99.9, max, and the counts of reads at or above 100 ms and 1 s, for:
  - `get` (the signal to look at);
  - `insert`, which also includes fjall's own deliberate write throttling;
  - the disk-load threads' own fsyncs, when there is disk load.

Settings come from environment variables, listed at the top of `src/main.rs`.

## Run everything

```sh
./run.sh OUT_DIR
```

You need cargo and python3. The script:

1. builds the binary;
2. copies lsm-tree 3.1.10 out of cargo's registry into `vendor/` and applies the patch below with python3;
3. builds the binary again in `patched/` against that copy;
4. runs the five cases below and writes `OUT_DIR/<case>.txt` and `OUT_DIR/summary.txt`, which records the date, `uname -a`, rustc version and filesystem.

The db and the load files go in `OUT_DIR/data`, so put `OUT_DIR` on the filesystem under test. Disk use stays under ~2 GB. The whole run takes about 4-5 minutes; set `SECS_A` and `SECS_B` to change the run lengths.

| case | build | env | length |
|---|---|---|---|
| `a-delay-0` | patched | `LSM_SLOW_SYNC_MS=0` | 30 s |
| `a-delay-200` | patched | `LSM_SLOW_SYNC_MS=200` | 30 s |
| `a-delay-1000` | patched | `LSM_SLOW_SYNC_MS=1000` | 30 s |
| `b-no-load` | unpatched | — | 60 s |
| `b-disk-load` | unpatched | `DISK_LOAD_THREADS=4` | 60 s |

(a) is deterministic on any OS: the sleep stands in for one slow sync inside `rewrite_atomic`, which runs under `version_history.write()`.

(b) is the published code. With `DISK_LOAD_THREADS=4`, four threads rewrite a 256 KiB file atomically (write, fsync, rename, fsync dir) and one streams 4 MiB writes over a 1 GiB file with an fsync every 64 MiB, all beside the db.

The patch `run.sh` applies to lsm-tree 3.1.10:

```diff
--- a/src/file.rs
+++ b/src/file.rs
@@ -120,6 +120,10 @@
     temp_file.write_all(content)?;
     temp_file.flush()?;
     temp_file.as_file_mut().sync_all()?;
+    // repro: stand-in for a slow sync (the caller holds the version history write lock)
+    if let Some(ms) = std::env::var("LSM_SLOW_SYNC_MS").ok().and_then(|v| v.parse().ok()) {
+        std::thread::sleep(std::time::Duration::from_millis(ms));
+    }
     persist_temp_file(temp_file, path)?;
 
     // TODO: not sure why it fails on Windows...
```

## Results

Linux 5.15 (Ubuntu 22.04), ext4 on LVM on an NVMe SSD, a 6-core desktop CPU, rustc 1.99.1, 2026-12-25 (`./run.sh OUT`, plus one (b) run at `DISK_LOAD_THREADS=16`):

```
== a-delay-0
get                              n=188875   p50=0.004ms p99=0.022ms p99.9=0.184ms max=11.0ms >=100ms=0 >=1s=0
insert (incl. fjall throttling)  n=52404    p50=0.006ms p99=0.027ms p99.9=0.779ms max=10.6ms >=100ms=0 >=1s=0
== a-delay-200
get                              n=152490   p50=0.004ms p99=0.028ms p99.9=0.188ms max=405.2ms >=100ms=115 >=1s=0
insert (incl. fjall throttling)  n=42278    p50=0.006ms p99=0.029ms p99.9=0.744ms max=404.7ms >=100ms=28 >=1s=0
== a-delay-1000
get                              n=88118    p50=0.004ms p99=0.030ms p99.9=0.161ms max=1011.4ms >=100ms=64 >=1s=64
insert (incl. fjall throttling)  n=24466    p50=0.006ms p99=0.030ms p99.9=0.716ms max=1011.2ms >=100ms=16 >=1s=16
== b-no-load
get                              n=378715   p50=0.004ms p99=0.023ms p99.9=0.191ms max=6.4ms >=100ms=0 >=1s=0
insert (incl. fjall throttling)  n=104980   p50=0.006ms p99=0.027ms p99.9=0.734ms max=6.2ms >=100ms=0 >=1s=0
== b-disk-load (4 threads)
get                              n=377963   p50=0.005ms p99=0.028ms p99.9=0.065ms max=241.7ms >=100ms=28 >=1s=0
insert (incl. fjall throttling)  n=65300    p50=0.006ms p99=0.063ms p99.9=78.169ms max=595.8ms >=100ms=28 >=1s=0
load fsync, 256 KiB rewrite      n=18732    p50=1.403ms p99=128.199ms p99.9=230.580ms max=613.4ms >=100ms=328 >=1s=0
load fsync, 64 MiB stream        n=599      p50=76.335ms p99=238.882ms p99.9=581.634ms max=613.8ms >=100ms=110 >=1s=0
== b-disk-load-16
get                              n=362217   p50=0.004ms p99=0.034ms p99.9=0.069ms max=432.3ms >=100ms=96 >=1s=0
insert (incl. fjall throttling)  n=61020    p50=0.006ms p99=0.065ms p99.9=91.244ms max=431.7ms >=100ms=53 >=1s=0
load fsync, 256 KiB rewrite      n=34148    p50=5.164ms p99=182.708ms p99.9=293.730ms max=463.5ms >=100ms=1458 >=1s=0
load fsync, 64 MiB stream        n=545      p50=79.302ms p99=248.002ms p99.9=300.329ms max=463.1ms >=100ms=117 >=1s=0
```

A smoke run on macOS 27.2 (Apple silicon, APFS) only confirmed that both builds work. It used `SECS_A=8 SECS_B=5` on a machine busy with other work, so these are not results:

```
a-delay-0     get  n=44306  p50=0.004ms  p99=0.024ms  max=23.0ms    >=100ms=0   >=1s=0
a-delay-200   get  n=38124  p50=0.004ms  p99=0.023ms  max=376.5ms   >=100ms=12  >=1s=0
a-delay-1000  get  n=31623  p50=0.004ms  p99=0.023ms  max=1194.7ms  >=100ms=8   >=1s=8
b-no-load     get  n=26231  p50=0.003ms  p99=0.024ms  max=94.9ms    >=100ms=0   >=1s=0
b-disk-load   get  n=23871  p50=0.004ms  p99=0.026ms  max=506.6ms   >=100ms=4   >=1s=0
              (load fsync max 147.5 ms)
```
