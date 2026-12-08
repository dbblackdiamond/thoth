# thoth's data volume in Kubernetes: choosing the StorageClass

How to choose and tune the StorageClass behind the thoth Server's data volume on AWS (EKS), GCP
(GKE) and DigitalOcean (DOKS). It builds on `docs/operations/kubernetes.md`: the StatefulSet `thoth` of one
replica, whose `volumeClaimTemplates` entry `data` becomes the claim `data-thoth-0`, mounted at
`/var/lib/thoth/data`. The base names no StorageClass, so the claim gets the cluster's default.

```text
deploy/kubernetes/storage/
  aws-gp3.yaml                  thoth-gp3: EBS gp3, 6,000 IOPS, 250 MiB/s, xfs, Retain
  gcp-hyperdisk-balanced.yaml   thoth-hyperdisk-balanced: 6,000 IOPS, 300 MiB/s, xfs, Retain
  gcp-pd-ssd.yaml               thoth-pd-ssd: for node series that take Persistent Disk
  overlay-example/              an overlay that sets the claim's storageClassName
  fio-job.yaml                  measures a class with fio, in a namespace of its own
```

On DigitalOcean no new class is needed: use the cluster's `do-block-storage-xfs-retain`.

**Read this first.** thoth has been measured only on local NVMe (plexsrv, everest, the
DigitalOcean droplets; `docs/performance/workload-sensitivities.md`) and on a Mac SSD. It has **not** been
measured on network block storage: EBS, Persistent Disk, Hyperdisk or DigitalOcean Volumes. What
this document expects there comes from the providers' documented limits and latencies, not from
a thoth run. Measure the class you pick (section 10) before you rely on it.

Provider limits change. Every figure below is **as of 2026-11-25**, from the page linked in the
provider's sources list; check that page before you size a volume.

## In short

| | Small trial | Ingest-heavy | Search-heavy, data larger than memory |
|---|---|---|---|
| **AWS** | Any gp3 class, nothing provisioned (3,000 IOPS, 125 MiB/s) | `thoth-gp3` (6,000 IOPS, 250 MiB/s) | Memory first; then `thoth-gp3` with IOPS raised to the instance's EBS baseline (12,000 on an m6i/m7i.2xlarge); io2 Block Express if read latency matters more than cost |
| **GCP** | `standard-rwo` (pd-balanced, built in), 10 GiB or more | `thoth-hyperdisk-balanced` (C3, C4, N4, ...), or `thoth-pd-ssd` (N2, E2) | Memory first; then Hyperdisk Balanced with IOPS raised toward the VM's cap (30,000 on n4-*-8, 50,000 on c3-*-8) |
| **DigitalOcean** | `do-block-storage-xfs-retain` | The same class, on dedicated-CPU nodes (10,000 IOPS, 450 MB/s instead of 7,500 and 300) | Memory first (Memory-Optimized nodes): nothing on a Volume can be tuned |

Local NVMe (instance store, Local SSD) is faster than all of them, and loses its data with the
node: section 7.

## 1. What thoth asks of its volume

**M** is measured (the citation names the doc section or bead). **D** is from the design (the
citation names the code or ADR). The measured runs are on local NVMe.

### Ingest: small appends, one fdatasync per group commit

- **D.** Each Shard's log writer takes every queued Batch as one group, appends it to
  `docs/active.log` and calls `sync_data` (fdatasync) once, then acknowledges the group
  (`thoth-engine/src/log/writer.rs`, line 356; `log/active.rs`; INVARIANTS L2). A slower sync
  makes larger groups rather than fewer acknowledged documents, until the device's flush rate is
  the limit. The sync's latency is exported as the histogram `thoth_log_sync_seconds` on
  `/metrics`.
- **M.** On Linux NVMe fdatasync took 1.7 to 2 ms and burst ingest was CPU-bound, at 34-38k
  docs/s whatever the Shard count (thoth-ng-5bq; `docs/performance/workload-sensitivities.md`, "Burst
  ingest").
- **M.** Where the flush is slow it binds: macOS F_FULLFSYNC costs 4.1 ms alone and 16 ms each at
  8 at once, and the drive's flush rate capped multi-Shard ingest (11.5k docs/s at 8 Shards)
  until syncs were coalesced per device (thoth-ng-1cb; same section). On Linux the engine issues
  a plain `fdatasync` per file; there is no such coalescing (`thoth-engine/src/fs/real.rs`).
- **M.** Sustained ingest (once the Ingest throttle engages) is bound by the index builds' CPU,
  not the drive: the droplet's NVMe was 15-18% utilised, writing 72 MB/s, with build threads
  ~0% blocked on I/O (thoth-ng-weod, thoth-ng-o1qu; "Sustained ingest", "Drive and ingest").

### Background writes: seals, builds, manifests, compaction

- **D.** A seal appends a footer and a `.dir` to the rotated log and renames it into a Pack
  (`log/sealer.rs`, `log/pack.rs`, ADR-0008): at most 256 MiB or 5 s of log per Shard
  (`log.seal_size_bytes`, `log.seal_age`; `docs/operations/configuration.md` section 3). Segment builds and
  merges write Rowsets, Projection chunks and index files, then sync them (`derived/`). Every
  manifest publish writes and syncs a `MANIFEST-*`, renames `CURRENT` and syncs the directory
  (`manifest.rs`; `docs/design/architecture.md` 3.5). Compaction rewrites Packs
  (`log/compaction.rs`, 3.6). Every file is staged, synced, renamed and its directory synced
  before a manifest names it (`docs/design/architecture.md` section 6).
- **D.** Appended files start writeback every 8 MiB (`sync_file_range`, as RocksDB's
  `bytes_per_sync`), so a file's final sync flushes at most ~2 chunks
  (`fs/real.rs`, `WRITE_BEHIND_CHUNK`, thoth-ng-hmyj). These writes are large and sequential.
- **M.** Compaction's writes widen read latency once the data outgrows RAM: at 10M documents on
  plexsrv, data 1.7x RAM, get p99 rose from ~0.07 ms to 1.5-2.9 ms with the NVMe near 100%
  utilised at ~16k reads/s (thoth-ng-8dy; "Compaction").

### Search: random reads once the data outgrows the page cache

- **D.** Rerank reads each candidate's raw vector from its Pack, one frame through the frame
  table and the block cache (ADR-0009, `log/read.rs`): a few KB each (a 1024-dim f32 vector is
  4 KiB), at random over the Packs. Text postings, bitmaps and numeric blocks are positioned
  reads from the Segment files (`search/read.rs`). IVF lists come from memory
  (`memory.ann_resident_bytes`) or the lists file. So past the page cache, search issues random
  reads of roughly 4 to 64 KiB, several at once (`cpu.rerank_readers`, 70% of the cores).
- **D.** The Server does **not** bypass the page cache on Linux: there is no `O_DIRECT` or
  `F_NOCACHE` in the engine. Every read is buffered. The engine's only hints are
  `posix_fadvise(WILLNEED)` ahead of reads it knows it will make (Pack blocks a build feeds on,
  `log/pack.rs`; a merged Segment warmed before its publish, `derived/warm.rs`). The O_DIRECT and
  F_NOCACHE reads in the repo are the bench's ANN prototype (`thoth-bench/src/ann/packs.rs`),
  not the Server.
- **M.** At 10M documents in RAM block-cache hits were 0.3-2%: rerank reads fall at random over
  tens of GB (thoth-ng-d9ev). At 20M on plexsrv (31 GB RAM, ~130 GB of data) the device read
  163-238 MB/s during search, and p50 latencies were 30-50% above a host with the data in RAM
  (thoth-ng-o1qu, cross-host, confounded; "Memory: page cache, and the drive behind it").

### Capacity

- **M.** About 2.9 KB per document on the MS MARCO API set (29 GB at 9.97M;
  `docs/performance/benchmark-msmarco-api.md` section 11) and about 6.5 KB on the soak's documents (130 GB
  at 20M, thoth-ng-cw3p). A 40M soak asked for 305 GiB free (`docs/performance/droplet-baseline.md`).

### What matters, in order

1. **fdatasync latency**, for burst ingest. Below ~2 ms it did not bind; at 4-16 ms it did.
   Network block volumes sit between the two (section 2 to 4): expect it to matter, and measure.
2. **Random-read IOPS and latency**, for search once the data no longer fits in the page cache.
   Before that point the volume barely matters to search. Plexsrv's NVMe was saturated at ~16k
   reads/s; a network volume of a few thousand IOPS reaches its cap far sooner.
3. **Throughput**, for seals, builds and compaction: 72 MB/s sustained in the soak, in bursts
   above that. Every class below gives at least 125 MiB/s.
4. **Capacity**, at 3 to 6.5 KB per document, plus room for compaction to write a Pack before
   it removes the old ones.

**Memory is often the better buy.** Search reads go through the page cache, and the pod's memory
limit beyond the engine budget (2.25 GiB in the base) and the request budget (256 MiB) is that cache
(`docs/operations/kubernetes.md`, "Sizing"). Data that fits in it makes the volume's read IOPS irrelevant to
search; ingest needs no more memory than the default (`docs/performance/workload-sensitivities.md`, "Memory
and ingest"). Buy IOPS when the data cannot fit in memory you can afford.

## 2. AWS (EKS)

### Volume types

| Type | Size | Baseline | Maximum | How it scales | Latency (AWS's words) | Charged for |
|---|---|---|---|---|---|---|
| **gp3** | 1 GiB to 64 TiB | 3,000 IOPS and 125 MiB/s, included | 80,000 IOPS; 2,000 MiB/s | IOPS and throughput provisioned apart from size; at most 500 IOPS per GiB and 0.25 MiB/s per IOPS; no burst | "single-digit millisecond" | GB-month, IOPS above 3,000, MiB/s above 125 |
| **io2 Block Express** | 4 GiB to 64 TiB | what you provision | 256,000 IOPS; 4,000 MiB/s | provisioned IOPS, at most 1,000 per GiB | "sub-millisecond", "average latency under 500 microseconds for 16KiB I/O" | GB-month and every provisioned IOPS (tiered) |
| **Instance store NVMe** | fixed by instance type | per instance type | per instance type | none: comes with the instance | local | included in the instance price |

- gp3 is delivered 99% of the time, io2 99.9%. AWS's own advice: "For latency-sensitive
  workloads, we recommend that you use io2 Block Express volumes." Since 2025-04-30 every io2
  volume is Block Express.
- Example rates on the pricing page (no region named, so not confirmed for yours): gp3
  $0.08/GB-month, $0.005 per IOPS-month above 3,000, $0.06 per MB/s-month above 125; io2
  $0.125/GB-month and $0.065 per IOPS-month for the first 32,000. At those rates 16,000 io2 IOPS
  cost about $1,040 a month; 16,000 gp3 IOPS (13,000 above the included) about $65.
- **Instance store** is NVMe on the host: on the `d` variants (m6id, c6id, r6id, m8id, ...) and
  the storage-optimised families (i4i, i7ie, i8g, ...). It survives a reboot and is lost on stop,
  hibernate, terminate, a change of instance type, a disk failure and automatic recovery. It
  cannot be detached or moved, and the EBS CSI driver does not provision it. See section 7.

### The instance caps the volume

"An instance's EBS performance is bounded by the instance type's performance limits, or the
aggregated performance of its attached volumes, whichever is smaller." Smaller sizes have a
baseline and a burst they "can sustain ... for 30 minutes at least once every 24 hours":

| Instance | MB/s (128 KiB), baseline / burst | IOPS (16 KiB), baseline / burst |
|---|---|---|
| m6i.large | 81.25 / 1,250 | 3,600 / 40,000 |
| m6i.2xlarge, m7i.2xlarge | 312.5 / 1,250 | 12,000 / 40,000 |
| m7i.4xlarge | 625 / 1,250 | 20,000 / 40,000 |

So the base's 8 CPUs on an m6i/m7i.2xlarge sustain 12,000 IOPS and 312.5 MB/s to EBS in total,
whatever the volume is provisioned for. Provisioning past the instance's baseline pays for
burst only.

### The EBS CSI driver's StorageClass

Provisioner `ebs.csi.aws.com` (the EKS add-on; on EKS Auto Mode `ebs.csi.eks.amazonaws.com`,
which creates no StorageClass for you).

| Parameter | Values |
|---|---|
| `type` | `gp3` (the default), `gp2`, `io1`, `io2`, `st1`, `sc1`, `standard` |
| `iops` | io1, io2, gp3: the IOPS to provision. Not with `iopsPerGB` |
| `iopsPerGB` | io1, io2, gp3: IOPS per GiB of the claim, capped at the type's maximum. With `allowAutoIOPSPerGBIncrease: "true"`, raised to the type's minimum on small volumes |
| `throughput` | gp3 only, MiB/s; default 125 |
| `csi.storage.k8s.io/fstype` | `ext4` (default), `xfs`, `ext3` |
| `encrypted`, `kmsKeyId` | `"true"` encrypts with the account's default `aws/ebs` key, or the key ARN in `kmsKeyId` |
| `blockSize`, `inodeSize`, `bytesPerInode`, `numberOfInodes`, `ext4BigAlloc`, `ext4ClusterSize` | mkfs options |
| `tagSpecification_N` | `"key=value"` tags on the volume |

- EBS volumes are zonal ("The volume and instance must be in the same Availability Zone"): use
  `volumeBindingMode: WaitForFirstConsumer`, which the driver recommends.
- A volume's type, IOPS and throughput can be changed in place: with a `VolumeAttributesClass`
  (Kubernetes 1.31+, beta, feature gates on) or the driver's older PVC annotations, which EKS
  calls deprecated. EBS allows four modifications per volume in a rolling 24 hours (the old
  6-hour wait is gone), and a large volume can take hours to finish one.
- Whether a standard (non-Auto Mode) EKS cluster still ships a default `gp2` class with the
  in-tree provisioner could not be confirmed (the EKS page did not render). Check
  `kubectl get storageclass`.

### AWS sources (retrieved 2026-11-25)

- Volume types: https://docs.aws.amazon.com/ebs/latest/userguide/ebs-volume-types.html
- gp3: https://docs.aws.amazon.com/ebs/latest/userguide/general-purpose.html
- io2 Block Express: https://docs.aws.amazon.com/ebs/latest/userguide/provisioned-iops.html
- Pricing: https://aws.amazon.com/ebs/pricing/
- Instance store: https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/InstanceStorage.html,
  https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/instance-store-lifetime.html
- Per-instance EBS limits: https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ebs-optimized.html
- Modifying a volume: https://docs.aws.amazon.com/ebs/latest/userguide/ebs-modify-volume.html
- Zonal: https://docs.aws.amazon.com/ebs/latest/userguide/ebs-volumes.html
- Driver parameters: https://github.com/kubernetes-sigs/aws-ebs-csi-driver/blob/master/docs/parameters.md
- Driver volume modification: https://github.com/kubernetes-sigs/aws-ebs-csi-driver/blob/master/docs/modify-volume.md
- EKS Auto Mode classes: https://docs.aws.amazon.com/eks/latest/userguide/create-storage-class.html
- Snapshot controller: https://docs.aws.amazon.com/eks/latest/userguide/csi-snapshot-controller.html

## 3. GCP (GKE)

`cloud.google.com/compute/docs/...` now redirects to `docs.cloud.google.com/...`.

### Disk types

| Type | Size | Baseline | Maximum per disk | How it scales | Latency (Google's words) |
|---|---|---|---|---|---|
| **pd-balanced** | 10 GiB to 64 TiB | 3,000 IOPS, 140 MiB/s | 80,000 IOPS; 1,200 MiB/s | with size: +6 IOPS and +0.28 MiB/s per GiB | "designed for sub-millisecond latencies" |
| **pd-ssd** | 10 GiB to 64 TiB | 6,000 IOPS, 240 MiB/s | 100,000 IOPS; 1,200 MiB/s | with size: +30 IOPS and +0.48 MiB/s per GiB | sub-millisecond (performance page); "single-digit millisecond" (PD overview) |
| **Hyperdisk Balanced** | 4 GiB to 64 TiB | default 6 x GiB + 3,000 IOPS and min(2,400, 1.5 x GiB + 140) MiB/s | 160,000 IOPS; 2,400 MiB/s | provisioned: 3,000 to 160,000 IOPS (at most 500 per GiB); MiB/s between max(140, IOPS / 256) and min(2,400, IOPS / 4) | "designed for sub-millisecond latencies" |
| **Hyperdisk Extreme** | 64 GiB to 64 TiB | default min(350,000, 100 x GiB) IOPS | 350,000 IOPS; 5,000 MiB/s | provisioned IOPS | "designed for sub-millisecond latencies" |
| **Local SSD** | 375 GiB a disk (larger on Z3, Z4) | one NVMe disk: 170k read / 90k write IOPS, 660 / 350 MiB/s | per machine type | count of disks | "very low" |

- The two latency statements for pd-ssd disagree, and neither gives a number.
- **Hyperdisk Extreme** attaches only to large VMs (C3 from 88 vCPUs, C4 from 96, N2 from 80):
  not for the sizes `deploy/kubernetes/` runs. **Hyperdisk Throughput** has "average read
  latency of 10 to 30 milliseconds": not for thoth.
- **Which series take which disk.** N4, N4D, C4, C4A, C4D and others take **no** Persistent Disk.
  C3 takes both. Hyperdisk Balanced works on C3, C3D, C4, C4A, C4D, N4, N4D, M1-M4, Z3 and
  others; on N1, N2, N2D, E2 and C2D only through your account team. So the node pool's machine
  series picks between `thoth-hyperdisk-balanced` and `thoth-pd-ssd`.
- Hyperdisk Balanced is charged for capacity plus the IOPS above 3,000 and the MiB/s above 140,
  while it exists (also unattached). Its size can change twice in 4 hours, its performance once
  every 4 hours. **Prices could not be confirmed**: the pricing page renders with JavaScript.

### The VM caps the disk

"Actual Performance = MIN (disk performance limit, VM machine type limit)":

| VM | Persistent Disk (pd-balanced, pd-ssd) | Hyperdisk Balanced |
|---|---|---|
| N2, 2 to 7 vCPUs | 15,000 IOPS, 240 MiB/s | (account team) |
| N2, 8 to 15 vCPUs | 15,000 IOPS, 800 MiB/s | (account team) |
| n4-*-4 / n4-*-8 | none | 30,000 IOPS, 240 / 480 MiB/s |
| c3-*-4 / c3-*-8 | not checked here | 25,000 / 50,000 IOPS, 400 / 800 MiB/s |
| c4-*-4 / c4-*-8 | none | 50,000 IOPS, 400 / 800 MiB/s |

Google's own example: a 1,000 GiB pd-ssd on a 4-vCPU N2 would get 36,000 read IOPS from its
size, and the VM caps it at 15,000.

### The PD CSI driver's StorageClass

Provisioner `pd.csi.storage.gke.io`.

| Parameter | Values |
|---|---|
| `type` | `pd-standard` (the default), `pd-balanced`, `pd-ssd`, `pd-extreme`, `hyperdisk-balanced`, `hyperdisk-extreme`, `hyperdisk-throughput`, `hyperdisk-balanced-high-availability` (GKE 1.33+) |
| `provisioned-iops-on-create` | Hyperdisk: IOPS as a plain number, e.g. `"6000"` |
| `provisioned-throughput-on-create` | Hyperdisk: MiB/s with the unit, e.g. `"300Mi"` |
| `replication-type` | `none` (default) or `regional-pd` |
| `disk-encryption-kms-key` | a Cloud KMS key's resource ID; without it Google's default encryption |
| `labels` | `k1=v1,k2=v2` |
| `csi.storage.k8s.io/fstype` | `ext4` (default); `xfs` "as long as your node image supports it" |

- GKE's built-in classes: `standard-rwo` is pd-balanced with `WaitForFirstConsumer`;
  `premium-rwo` is pd-ssd (its binding mode could not be confirmed); `standard` is the old
  in-tree plugin. Both `-rwo` classes delete the disk with the claim.
- Disks are zonal: use `WaitForFirstConsumer`, as GKE's own example class does.
- Changing a Hyperdisk's IOPS or throughput: GKE's CSI page describes `VolumeAttributesClass`
  (GKE 1.34+, parameters `iops` and `throughput`), while the Hyperdisk page says to change them
  through Compute Engine. The pages disagree; try it on a test cluster first.
- `enable-confidential-storage` is not in the driver's README or the GKE page read: not
  confirmed.

### GCP sources (retrieved 2026-11-25)

- Performance and per-VM limits: https://docs.cloud.google.com/compute/docs/disks/performance
- Persistent Disk: https://docs.cloud.google.com/compute/docs/disks/persistent-disks
- Hyperdisk: https://docs.cloud.google.com/compute/docs/disks/hyperdisks
- Hyperdisk Balanced: https://docs.cloud.google.com/compute/docs/disks/hd-types/hyperdisk-balanced
- Hyperdisk Extreme: https://docs.cloud.google.com/compute/docs/disks/hd-types/hyperdisk-extreme
- Hyperdisk Throughput: https://docs.cloud.google.com/compute/docs/disks/hd-types/hyperdisk-throughput
- Hyperdisk per-VM limits: https://docs.cloud.google.com/compute/docs/disks/hyperdisk-perf-limits
- Local SSD: https://docs.cloud.google.com/compute/docs/disks/local-ssd
- GKE PD CSI driver: https://docs.cloud.google.com/kubernetes-engine/docs/how-to/persistent-volumes/gce-pd-csi-driver
- GKE Hyperdisk: https://docs.cloud.google.com/kubernetes-engine/docs/how-to/persistent-volumes/hyperdisk
- GKE Local SSD: https://docs.cloud.google.com/kubernetes-engine/docs/how-to/persistent-volumes/local-ssd,
  https://docs.cloud.google.com/kubernetes-engine/docs/how-to/persistent-volumes/local-ssd-raw
- GKE snapshots: https://docs.cloud.google.com/kubernetes-engine/docs/how-to/persistent-volumes/backup-pd-volume-snapshots
- Snapshot consistency: https://docs.cloud.google.com/compute/docs/disks/snapshot-best-practices
- Driver: https://github.com/kubernetes-sigs/gcp-compute-persistent-disk-csi-driver
- Pricing (not readable as text): https://cloud.google.com/compute/disks-image-pricing

## 4. DigitalOcean (DOKS)

### Volumes Block Storage

One type, Standard: SSD-backed, on Ceph, replicated across hosts, encrypted with LUKS. **Nothing
can be provisioned or tuned per volume.** Its limits depend on the type of the Droplet (the DOKS
node) it is attached to:

| Node type | IOPS | Throughput | Burst (up to 60 s) |
|---|---|---|---|
| Shared CPU (Basic) | 7,500 | 300 MB/s | 10,000 IOPS, 450 MB/s |
| Dedicated CPU (General Purpose, CPU-, Memory-, Storage-Optimized) | 10,000 | 450 MB/s | 15,000 IOPS, 525 MB/s |

- Size 1 GiB to 16 TiB on the Volumes page; the DOKS how-to says 1 GB to 10,000 GB. Use 10,000
  GB as the DOKS maximum. Up to 15 volumes per node.
- $0.10 per GiB-month, attached or not; snapshots $0.06 per GiB-month.
- **Not confirmed:** whether a volume's performance depends on its size (the docs tie it to the
  Droplet type only), a per-Droplet total across volumes, how burst credit refills, and any
  latency figure. DigitalOcean publishes none.
- **High Performance volumes** (NVMe over TCP, up to 60,000 IOPS and 1,200 MB/s) are in private
  preview since 2026-11-07, in a few regions, with "no DOKS support". Not an option for thoth on
  DOKS today.
- Local disks: a DOKS node's local disk is lost when the node is upgraded or replaced, and
  DigitalOcean advises against keeping anything but temporary data on it. No DigitalOcean page
  documents local PersistentVolumes on DOKS.

### The DigitalOcean CSI driver and the existing classes

Provisioner `dobs.csi.digitalocean.com`. The cluster already has:

| Class | Default | Reclaim | Filesystem |
|---|---|---|---|
| `do-block-storage` | yes | Delete | ext4 |
| `do-block-storage-retain` | | Retain | ext4 |
| `do-block-storage-xfs` | | Delete | xfs |
| `do-block-storage-xfs-retain` | | Retain | xfs |

- All bind `Immediate` and allow expansion. DigitalOcean's classes set the filesystem with the
  bare `fstype` parameter (whether `csi.storage.k8s.io/fstype` works too is not confirmed); the
  driver formats with `mkfs.ext4 -F` or `mkfs.xfs` and no tuning.
- `Immediate` is fine here: the driver's topology is the region only, and a DOKS cluster lives in
  one region, so the volume can attach to any node (inferred from the driver's code; DigitalOcean
  does not say it).
- Encryption is always on; there is no parameter for it.
- Expansion: the README warns that "only expansion of the underlying persistent volume is
  guaranteed. We do not guarantee to automatically expand the filesystem." After growing a claim,
  check `df` in the pod.
- StorageClass `mountOptions` reach the node plugin. DigitalOcean recommends none.

**Use `do-block-storage-xfs-retain`.** It is what this document would write as a new class: xfs,
Retain. Since nothing on the volume can be tuned, there is no other class to make.

### DigitalOcean sources (retrieved 2026-11-25)

- Limits: https://docs.digitalocean.com/products/volumes/details/limits/
- Features (performance, burst, Ceph, encryption, High Performance):
  https://docs.digitalocean.com/products/volumes/details/features/
- Release notes: https://docs.digitalocean.com/products/volumes/
- Pricing: https://docs.digitalocean.com/products/volumes/details/pricing/,
  https://docs.digitalocean.com/products/snapshots/details/pricing/
- DOKS volumes: https://docs.digitalocean.com/products/kubernetes/how-to/add-volumes/
- DOKS upgrades and node disks: https://docs.digitalocean.com/products/kubernetes/how-to/upgrade-cluster/,
  https://docs.digitalocean.com/products/kubernetes/details/features/
- Node plans: https://docs.digitalocean.com/products/kubernetes/concepts/choosing-a-plan/,
  https://docs.digitalocean.com/products/droplets/concepts/choosing-a-plan/
- Snapshot consistency: https://docs.digitalocean.com/products/snapshots/how-to/snapshot-volumes/
- Driver: https://github.com/digitalocean/csi-digitalocean (README; `deploy/kubernetes/releases/csi-digitalocean-dev/driver.yaml`
  for the classes; `driver/driver.go`, `driver/mounter.go`, `driver/controller.go`)

## 5. Filesystem and mount options

**xfs**, on every provider. Not measured for thoth; the reasons:

- **Space.** `mkfs.ext4` reserves 5% of the blocks for root by default, and neither the EBS nor
  the DigitalOcean driver changes that. The thoth user (uid 10001) cannot use them: 5 GiB of a
  100 GiB volume. xfs reserves none.
- **The write pattern.** Both are journalled filesystems that make an append durable with one
  journal commit and a cache flush per fdatasync (the file's size changes, so the size must be
  logged). Neither is known to be faster at thoth's group commit; measure both with the fdatasync
  test in section 10 if it matters. For large sequential writes (Packs, Segments) xfs's delayed,
  extent-based allocation is its strong suit, and ext4 does the same well enough.
- **Growth.** Both grow online, which is what `allowVolumeExpansion` needs. Neither can shrink.
- DigitalOcean's own `-xfs` classes already exist, which keeps the three providers alike.

ext4 is a fine choice too: thoth's DigitalOcean test ran on the ext4 `do-block-storage`
(`docs/operations/kubernetes.md`, "Tested").

**Mount options.**

| Option | Verdict |
|---|---|
| `noatime` | Harmless, small gain. The kernel's default `relatime` already writes a file's atime at most once a day (or after a write); Packs and Segments are read often and never rewritten, so `noatime` saves those few writes. Set in the manifests here. |
| `nobarrier`, `barrier=0` | **Never.** It lets the drive reorder or drop cache flushes, so fdatasync no longer means durable, and thoth's acknowledgement of a Batch means nothing (INVARIANTS L2). xfs removed the option in Linux 4.19. |
| `data=writeback` (ext4) | **No.** Weakens the ordering between data and metadata after a crash. |
| `commit=N` (ext4) | Folklore for thoth: fdatasync forces a commit anyway. |
| `discard` | Not needed on EBS, Persistent Disk or DO Volumes; the provider tracks blocks itself. Can cost latency. |
| `logbsize`, `allocsize`, `inode64`, `largeio` (xfs) | Defaults are fine; no thoth measurement says otherwise. |

The block device's scheduler and read-ahead belong to the node, not to a pod: leave them unless
fio on the node shows a problem.

## 6. Recommendations

Read section 1's "Memory is often the better buy" first. The parameters below are starting points
from the providers' limits, not thoth measurements: measure (section 10), then watch
`thoth_log_sync_seconds` and the node's disk utilisation under your load.

### AWS

- **(a) Small trial.** Any gp3 class with nothing provisioned: 3,000 IOPS and 125 MiB/s
  included, at any size, including the `small/` overlay's 1 GiB. `thoth-gp3` itself needs 12 GiB
  or more (6,000 IOPS at 500 per GiB).
- **(b) Ingest-heavy.** `thoth-gp3` (`deploy/kubernetes/storage/aws-gp3.yaml`): `type: gp3`,
  `iops: "6000"`, `throughput: "250"`, xfs, Retain, `WaitForFirstConsumer`. The extra
  throughput covers seals, builds and compaction beside the log (the soak wrote 72 MB/s
  sustained); the extra IOPS keep the log's syncs from queueing behind them. IOPS do not shorten
  gp3's latency, which AWS calls "single-digit millisecond": in the range where macOS's 4-16 ms
  flushes capped ingest. If burst ingest matters and the fio fdatasync p99 is above a few
  milliseconds, io2 Block Express (`type: io2`, `iops: "8000"` or more; under 500 microseconds
  average) is AWS's own answer, at many times the price. Sustained ingest is CPU-bound and gains
  nothing from either.
- **(c) Search-heavy, data larger than memory.** First more memory: an r-family instance and a
  higher pod memory limit, so the page cache holds what search reads. Then `thoth-gp3` with
  `iops` raised to the instance's EBS baseline and `throughput` to match (on an m6i/m7i.2xlarge:
  `iops: "12000"`, `throughput: "300"`); past the baseline you pay for a 30-minute burst. For
  lower read latency, io2 Block Express or instance store (section 7).

### GCP

- **(a) Small trial.** `standard-rwo` (pd-balanced, built in): 3,000 IOPS and 140 MiB/s plus a
  little per GiB. Persistent Disk starts at 10 GiB, so set the `small/` overlay's claim to 10Gi.
  It deletes the disk with the claim; use `thoth-pd-ssd` or a Retain copy if the data matters.
- **(b) Ingest-heavy.** On C3, C4 or N4 nodes `thoth-hyperdisk-balanced`
  (`gcp-hyperdisk-balanced.yaml`): `provisioned-iops-on-create: "6000"`,
  `provisioned-throughput-on-create: "300Mi"`, xfs, Retain, `WaitForFirstConsumer`; 12 GiB or
  more. On N2 or E2 nodes `thoth-pd-ssd` (`gcp-pd-ssd.yaml`): 9,000 IOPS and 288 MiB/s at 100 GiB,
  under the N2's 15,000 IOPS cap. Google calls both sub-millisecond; measure fdatasync anyway.
- **(c) Search-heavy, data larger than memory.** First memory (a highmem machine type, a higher
  pod limit). Then Hyperdisk Balanced with IOPS raised toward the VM's cap, e.g.
  `"20000"` and `"480Mi"` on an n4-*-8 (cap 30,000 IOPS, 480 MiB/s), which needs 40 GiB or more.
  pd-ssd buys IOPS only with size and stops at the N2's 15,000. Local SSD (section 7) for the
  lowest latency.

### DigitalOcean

- **(a) Small trial.** `do-block-storage-xfs-retain`, any size (`overlay-example/` does this
  with `small/`).
- **(b) Ingest-heavy.** The same class, on dedicated-CPU nodes: the volume gets 10,000 IOPS and
  450 MB/s instead of 7,500 and 300, and sustained ingest wants dedicated cores anyway
  (`docs/performance/workload-sensitivities.md`, "Sustained ingest").
- **(c) Search-heavy, data larger than memory.** Memory: Memory-Optimized nodes and a higher pod
  memory limit. The volume cannot be tuned, a larger one is not documented to be faster, and one
  data directory cannot be striped across volumes. If the data cannot fit in memory and search
  latency matters, DOKS is the weakest of the three for thoth today; the droplets thoth was
  measured on used local NVMe outside Kubernetes (`docs/performance/droplet-baseline.md`).

## 7. Local NVMe

Instance store (AWS) and Local SSD (GCP) are NVMe on the host: the kind of drive every thoth
measurement ran on, with latencies a network volume does not reach. Using one for thoth:

- **How.** Not through the cloud CSI drivers. The node exposes the disks (GKE: a node pool
  created with `--local-nvme-ssd-block`; EKS: an instance type with instance store, formatted at
  boot), and a local PersistentVolume names one disk on one node: by hand, or with the community
  local static provisioner (Google notes it is "not maintained or supported by Google"). The
  StorageClass uses `provisioner: kubernetes.io/no-provisioner` and `WaitForFirstConsumer`, and
  the claim pins the pod to that node.
- **The trade-off.** The data lives and dies with the node. AWS loses instance store on stop,
  terminate, instance-type change and disk failure; GKE deletes the VM, and the Local SSD data
  with it, on every node upgrade and repair, and Google advises turning off auto-upgrade and
  auto-repair for such pools. On DOKS nodes are replaced at every upgrade and no local-PV setup is
  documented. v1 has no replication, so a lost node is a lost index: you restore from a backup
  and lose what was written since.
- **When it is worth it.** When search past memory, or burst ingest, needs the latency, and you
  can restore from backups (section 9, which local volumes do not support through CSI snapshots:
  you need a copy of the data directory instead). No manifests are included for it.

## 8. Choose the class in an overlay

The base takes the cluster's default class. To name one, patch the claim template as
`deploy/kubernetes/small/kustomization.yaml` patches its size. `deploy/kubernetes/storage/overlay-example/`
does exactly this, on top of `small/`:

```yaml
resources:
  - ../../small            # or ../../base, or your overlay
patches:
  - target:
      kind: StatefulSet
      name: thoth
    patch: |-
      - op: add            # add, not replace: the base sets no storageClassName
        path: /spec/volumeClaimTemplates/0/spec/storageClassName
        value: do-block-storage-xfs-retain    # or thoth-gp3, thoth-hyperdisk-balanced, thoth-pd-ssd
```

```bash
kubectl apply -f deploy/kubernetes/storage/aws-gp3.yaml --context <cluster>   # AWS or GCP: the class first
kubectl apply -k deploy/kubernetes/storage/overlay-example --context <cluster>
```

- Apply the StorageClass on its own, not from the overlay: it is cluster-wide, and
  `kubectl delete -k` on the overlay should not delete it.
- Mind the class's minimum size: 12 GiB for `thoth-gp3` and `thoth-hyperdisk-balanced` as
  written, 10 GiB for any Persistent Disk. Patch the size too (as `small/` does) if your overlay
  asks for less.
- **Only for a new StatefulSet.** A StatefulSet's `volumeClaimTemplates` cannot be changed once
  it exists (the apply is refused), and an existing claim keeps the class it was made with. To
  move a running thoth to another class: stop it, copy the data (or restore a snapshot into a
  claim of the new class, same driver), delete the StatefulSet, and apply the overlay with the
  new claim named `data-thoth-0`.
- With a `Retain` class, deleting the namespace leaves the PersistentVolume `Released` and the
  disk billed. Delete the PersistentVolume and the disk yourself when you no longer want them.

## 9. Backups: volume snapshots

Each driver snapshots through a `VolumeSnapshotClass` (`snapshot.storage.k8s.io/v1`):

| Provider | `driver` | Notes |
|---|---|---|
| AWS | `ebs.csi.aws.com` | Needs the snapshot controller and its CRDs (the EKS add-on; Auto Mode does not include it). Snapshots are point-in-time, incremental, kept in S3. |
| GCP | `pd.csi.storage.gke.io` | Create the class as GKE's page shows (`deletionPolicy: Delete`, optional `storage-locations`). Google calls a snapshot of a running disk "crash consistent". |
| DigitalOcean | `dobs.csi.digitalocean.com` | DOKS ships the class `do-block-storage` (default, `deletionPolicy: Delete`). DigitalOcean calls volume snapshots "crash-consistent": writes are frozen at a point in time without the OS's or the application's help. |

A snapshot of a running thoth volume is crash-consistent: it holds what a power cut at that
instant would leave. thoth is built to recover from exactly that. On open it scans the active
log's committed prefix, cuts an incomplete trailing Batch, reconciles the Packs with the manifest
and re-seals a leftover `sealing.log` (`docs/design/architecture.md` 3.2). Everything under
`directories/` (fjall's PK and Operation directories) is derived and rebuilt from the log
(INVARIANTS S1, L6). The crash tests cut power at every filesystem operation and keep random
unsynced bytes, and recover the committed prefix (INVARIANTS L7). What that means for a restore:

- Every Batch acknowledged before the snapshot is in it: a Batch is acknowledged only after its
  group's fdatasync (INVARIANTS L2). Batches in flight at the instant may or may not be; their
  clients saw no success, and a retry with the same Op id is deduplicated if it did land.
- Writes after the snapshot are lost on restore. The whole data directory is one volume, so one
  snapshot is consistent with itself; there is no multi-volume problem.
- The restored Server replays on open, so its first start takes longer; `/readyz` keeps it out of
  the Service until it is done. For a snapshot that needs no replay, take it with the StatefulSet
  stopped (`kubectl -n thoth scale statefulset/thoth --replicas=0`, an outage), then scale back
  to 1.
- Restore into a new claim with `dataSource` naming the `VolumeSnapshot`, then name that claim
  `data-thoth-0` (or restore into a fresh namespace) before the StatefulSet starts.

## 10. How to measure a volume

Measure the class on the node type thoth will run on: the instance or VM caps the volume. fio is
the tool. Each test below mimics one part of thoth's I/O; compare the numbers with section 1's.

**Not beside production.** fio drives the volume to its limits for minutes. The instance's or
Droplet's storage limits are shared by every volume attached to it (EBS bandwidth per instance,
GCP limits per VM, DigitalOcean's limits per Droplet), so other pods' volumes on that node slow
down while it runs. Run it on a node with no production workload (a `nodeSelector` or a separate
node pool), or when a slowdown is acceptable.

```bash
# Ingest: small appends, fdatasync after each (the log's group commit). Read the "sync
# percentiles" block (fsync/fdatasync/sync_file_range), not the write latency. Also with --bs=64k.
fio --name=fdatasync --directory=/data --filename=fio-log --size=256m --rw=write --bs=4k \
    --ioengine=sync --fdatasync=1 --runtime=60 --time_based

# Search past the page cache: random reads, O_DIRECT so no cache answers. 4k and 64k, at queue
# depth 1 (one reader's latency) and 16 (several readers at once).
fio --name=randread --directory=/data --filename=fio-read --size=8g --rw=randread --bs=4k \
    --direct=1 --ioengine=libaio --iodepth=1 --runtime=60 --time_based

# Seals, builds and compaction: large sequential writes.
fio --name=seqwrite --directory=/data --filename=fio-seq --size=8g --rw=write --bs=1m \
    --direct=1 --ioengine=libaio --iodepth=8 --runtime=60 --time_based
```

What to look for:

- **fdatasync p50 and p99.** thoth's own fdatasyncs took 1.7-2 ms on Linux NVMe and did not bind;
  4-16 ms flushes on macOS did. Several milliseconds at p99 means burst ingest will be held by
  the volume; sustained ingest is CPU-bound either way.
- **Random-read latency at depth 1, IOPS at depth 16.** Depth-1 latency adds to every search
  that misses the page cache; depth-16 IOPS is how many misses the volume absorbs before reads
  queue (plexsrv's NVMe saturated at ~16k reads/s).
- **Sequential write MB/s**, against the soak's 72 MB/s sustained, with room for compaction.
- Once thoth runs, its own numbers are better than fio's: `thoth_log_sync_seconds` on `/metrics`
  is the log's fdatasync time.

**In Kubernetes:** `deploy/kubernetes/storage/fio-job.yaml` runs all seven tests (fdatasync at 4k
and 64k, random reads at 4k and 64k at depths 1 and 16, the sequential write) against a 100 GiB
claim of the class you set in it, about 8 minutes plus writing the 8 GiB read file.

```bash
kubectl apply -f deploy/kubernetes/storage/fio-job.yaml --context <cluster>
kubectl -n thoth-fio wait --for=condition=complete job/fio --timeout=30m --context <cluster>
kubectl -n thoth-fio logs job/fio --context <cluster>
kubectl delete -f deploy/kubernetes/storage/fio-job.yaml --context <cluster>
```

- It runs in its own namespace, `thoth-fio`, at the baseline Pod Security Standard: it installs
  fio from Debian (`debian:12.12-slim`) as root, which the `thoth` namespace's restricted
  standard refuses.
- Set `storageClassName` and the size in the claim, and uncomment the `nodeSelector` to land on
  thoth's node type. With a `Retain` class, delete the released PersistentVolume and its disk
  afterwards.
- On pd-balanced and pd-ssd the performance grows with the size: test at the size thoth will
  get.
