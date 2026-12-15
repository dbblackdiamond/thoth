# thoth-server in Kubernetes

Kustomize manifests for the thoth Server (the API and the engine in one process), from the
published image `dbblackdiamond/thoth` (`docs/operations/docker.md`).

```text
deploy/kubernetes/
  base/                  the Server, sized for a real host (8 CPUs, 8 GiB, 100 GiB)
    kustomization.yaml   namespace, generators, image tag
    namespace.yaml       namespace thoth, Pod Security "restricted"
    services.yaml        thoth (API), thoth-admin (admin), thoth-headless (the StatefulSet's)
    statefulset.yaml     one replica, probes, resources, security context, its volume
    thoth-server.yaml    the Server's config, made into the thoth-config ConfigMap
    keys/                your key files, made into the thoth-keys Secret (not committed)
  small/                 an overlay for a small cluster or a trial (1 CPU, 768 MiB, 1 GiB)
  cluster/               an overlay: 3 pods, each a Node, forming one cluster (below)
    keys/                your cluster key, added to the thoth-keys Secret (not committed)
```

## Why a StatefulSet of one replica

One process owns one data directory, and v1 has no replication. A second replica would be a
second, unrelated Server with its own data. So the workload is a StatefulSet with exactly one
replica and its own PersistentVolumeClaim (`data-thoth-0`), not a Deployment:

- A Deployment's rolling update starts the new pod while the old one still runs. On a
  ReadWriteOnce volume the new pod cannot attach, or, on the same node, it fails to open the data
  (fjall's lock file refuses a second open). The StatefulSet stops the old pod first.
- An update or a restart is therefore a short outage: the Server serves 5 s more (Why a pod
  waits 5 seconds to stop, below), then SIGTERM, the requests in flight finish (up to
  `server.request_deadline`, 30 s; the pod gets 60 s in all), then the new pod recovers and
  turns ready. `/readyz` keeps it out of the Service until its Coordinator is open.
- Do not scale it, and do not add a HorizontalPodAutoscaler. Several Nodes in one cluster are
  the `cluster/` overlay (A cluster of several Nodes, below).

## What each piece does

| Object | Name | What it does |
|---|---|---|
| Namespace | `thoth` | Enforces the restricted Pod Security Standard, which the pod meets. |
| ConfigMap | `thoth-config-<hash>` | `thoth-server.yaml`, mounted at `/etc/thoth/config/`. Its name carries a content hash, so an edit restarts the pod. |
| Secret | `thoth-keys-<hash>` | `management.keys` and `document.keys`, mounted read-only (mode 0440, group of the `thoth` user) at `/etc/thoth/keys/`. Hashed like the ConfigMap. |
| Service | `thoth` | The API, port 8080. The one to expose outside the cluster, if any. |
| Service | `thoth-admin` | `/livez`, `/readyz`, `/stats`, `/metrics` on 8081, no key. Keep it inside the cluster. |
| Service | `thoth-headless` | The StatefulSet's governing Service: the pod's DNS name `thoth-0.thoth-headless.thoth.svc`. |
| StatefulSet | `thoth` | The pod `thoth-0`: the image's `thoth` user (uid 10001), read-only root filesystem, no capabilities, readiness on `/readyz`, liveness on `/livez`, a 5-second `preStop` hook (below), Prometheus annotations for `/metrics`. |
| PersistentVolumeClaim | `data-thoth-0` | The data directory, `/var/lib/thoth/data`. From the cluster's default StorageClass unless you name one. |

## Why a pod waits 5 seconds to stop

When a pod is deleted, by an update, a restart or a node drain, Kubernetes takes it out of the
Services' endpoints and stops its containers at the same time. Each node's kube-proxy drops the pod
a moment later. Until then it can still send a new connection to the pod's address, and once the
pod's network is gone that connection gets no answer and no refusal: the client waits for its own
timeout (`thoth-ng-5jsm.3`). On kind, without the hook, 16 searches of about 2,150 waited so
during 9 pod restarts, in windows up to 0.7 s long (Tested, below).

So the thoth container has a `preStop` hook, `sleep 5`, and the Server gets SIGTERM only after
it: it keeps taking requests for those 5 seconds, by which time the endpoints have dropped the
pod, then stops as before. The 5 seconds count in `terminationGracePeriodSeconds` (60): the hook,
then, in a cluster, the change of each of the pod's Primary Replicas (at most 5 s, usually well
under a second; A cluster of several Nodes, below), then up to `server.request_deadline` (30 s) of
requests in flight, then the Shards' close.

- **A rollout takes 5 seconds longer per pod**: 32 seconds for the `cluster/` overlay's three
  pods on kind, against 18 without the hook.
- **Raise the sleep** where the endpoints take longer to reach every client, as behind a cloud
  load balancer or in a cluster with many Services; keep it, those 5 s and
  `server.request_deadline` under the grace period.
- **With one replica** the pod is the Service's last endpoint, and Kubernetes keeps sending it
  connections while it stops: the Server answers them through the hook, and for a fraction of a
  second after it exits a connection can still wait (on kind, at 10 searches a second, 1 or 2
  searches a restart, against 9 or 10 without the hook). Give clients a connect timeout of a
  second or two, and retry. A cluster's rollout always leaves ready pods, which kube-proxy sends
  every connection to instead.

## Deploy

The image runs on **linux/amd64 and linux/arm64 nodes** from `3b1af0c` (v0.0.1) on. (Of the
older tags, `1dd45be` is amd64 only and `635b173` arm64 only; see `docs/operations/docker.md`.)

1. **Make the keys** (once). A key is any string on a line; the document key file may be empty.

   ```bash
   mkdir -p deploy/kubernetes/base/keys
   ( umask 077
     openssl rand -hex 32 > deploy/kubernetes/base/keys/management.keys
     : > deploy/kubernetes/base/keys/document.keys )
   ```

2. **Pick the image tag** in `base/kustomization.yaml` (`images:`, `newTag`): a published
   tag, the main commit it was built from. The default is `20dba8b`, v0.0.3. Moving a Server of
   v0.0.1 or v0.0.2 to it is one way: copy its volume first if you may need to go back (Change
   it, The image).

3. **Apply**, naming the cluster explicitly:

   ```bash
   kubectl apply -k deploy/kubernetes/base --context <cluster>      # or deploy/kubernetes/small
   kubectl -n thoth rollout status statefulset/thoth --context <cluster>
   ```

4. **Check it:**

   ```bash
   kubectl -n thoth port-forward svc/thoth-admin 8081:8081 --context <cluster> &
   curl -s 127.0.0.1:8081/readyz
   curl -s 127.0.0.1:8081/stats
   ```

   Inside the cluster the API is `http://thoth.thoth.svc:8080`. `kubectl port-forward` binds to
   one pod: after the pod is replaced, start it again.

## Sizing

The base asks for 8 CPUs, 8 GiB and 100 GiB, as Guaranteed QoS (requests equal limits).

- **CPU.** The engine counts the CPUs its cgroup allows and sizes itself from them: 50% for
  indexing, 50% (at least 2) for searching, 70% for rerank readers, and the Server's search cap
  at 4 x the searching cores (one more search is answered 429). At 8 CPUs: 4, 4, 5 and 16
  searches at once.
  Set a CPU limit, or the engine sizes itself for the whole node.
- **Memory.** The engine's pools are capped at `memory.engine_budget_bytes` and the request
  bodies at `server.request_bytes` (256 MiB). The rest of the limit is page cache for the data,
  which search benefits from once the data outgrows it (`docs/performance/workload-sensitivities.md`).
  The budget is a cap, not a target: a larger one measured nothing for ingest or text search, as
  it only moves bytes out of the page cache. The one pool worth growing with the pod is
  `memory.ann_resident_bytes`, the IVF lists kept in memory (~84 B per vector entry): with every
  list of a 10M Collection resident, vector p50 fell 23% (thoth-ng-1n3k). The base's
  `thoth-server.yaml` sets it to 1 GiB (lists of ~12M documents) and the budget to 2.25 GiB,
  the default plus the difference; for a larger Collection raise both by entries x 84 B. Raise
  the pod's limit for search-heavy use; ingest does not need it.
- **Storage.** About 3 KB per document on the MS MARCO set (29 GB at 10M documents). Prefer a
  StorageClass on local or low-latency SSDs: ingest waits on fsync latency, and search on random
  reads once the data no longer fits in memory. Set `storageClassName` in the volume claim to
  choose one. Which class on AWS, GCP and DigitalOcean, and how to measure it:
  `docs/operations/kubernetes-storage.md`.
- **The small overlay** sets 250m CPU requested and 1 CPU limit, 768 MiB, a 1 GiB volume, and an
  engine budget of 512 MiB (the `gate-512m` pools) with a 64 MiB request budget. At 1 CPU the
  engine runs 1 indexing core, 2 searching cores and 1 rerank reader, and takes 8 searches at once.
  For some thousands to a few hundred thousand documents; not for benchmarks.

## Change it

- **The config.** Edit `base/thoth-server.yaml` (or, in your own overlay, replace it as `small/`
  does), then `kubectl apply -k`. The ConfigMap gets a new name and the pod restarts with it.
  What each option does: `docs/operations/configuration.md`.
- **The keys.** Edit the files under `base/keys/`, then apply. The Secret gets a new name and the
  pod restarts, since the Server reads its keys only at start.
- **The image.** Change `newTag`, or run
  `kustomize edit set image dbblackdiamond/thoth=dbblackdiamond/thoth:<tag>` in `base/`, then
  apply. A short outage, as above. From v0.0.1 (`3b1af0c`) to v0.0.2 the change is one way:
  v0.0.2 converts the data directory at its first start, and v0.0.1 started on it afterwards
  finds no Collection, though the Shards' data is still on the volume. If you may need to go
  back, keep a copy of `data-thoth-0` first, a VolumeSnapshot (`docs/operations/kubernetes-storage.md`
  section 9) or a copy of its files; going back means restoring that copy, not setting the old
  tag again. From v0.0.2 to v0.0.3 the change is one way too, once 0.0.3 raises the cluster level
  at its first start, unless `raise_cluster_level: manual` holds it (Going back after an upgrade,
  below).
- **Your own sizes.** Copy `small/` as a starting point: it shows how to replace the config and
  patch the resources and the volume size. The volume size is fixed when the claim is made; to
  grow an existing one, edit the PersistentVolumeClaim if its StorageClass allows expansion.

## Expose it

- Expose only the `thoth` Service (an Ingress, or `type: LoadBalancer`), with TLS at the Ingress.
  The API needs a key on every call, but it speaks plain HTTP.
- Keep `thoth-admin` inside the cluster: it takes no key and its metrics name Tenants,
  Collections and Shards. A NetworkPolicy that admits port 8081 only from your monitoring
  namespace is a good addition; it is not included, since it depends on the cluster.

## A cluster of several Nodes

The `cluster/` overlay runs the StatefulSet as a cluster: three pods, each a Node with its own
volume, that form one cluster by themselves (`docs/design/clustering-design.md` sections 4 and 13).

**No high availability.** This stage keeps one copy of each Shard, on one Node. While a Node is
down, restarting or lost, its Shards answer 503 `shard_unavailable`, and every Collection with a
Shard there is unsearchable: a search answers whole or not at all. The other Shards' writes and
gets go on. A Node lost for good, its volume gone, takes its Shards' documents with it. More Nodes
make room for new Collections; the Shards placed before stay where they are until moved.
From 0.0.4 a Collection may ask for `"replicas": 2` or more at its create, once the cluster level
is 0.0.4 (`GET /cluster/nodes`): each Shard then has a Secondary Replica on other Nodes that
follows its log, listed under `secondary_replicas` by `GET /cluster/placement`, and under
`catching_up` until it enters the Shard's `in_sync` set. From then on a write is acknowledged once
every Replica of the set holds it, so it survives the loss of any one Node; a Replica of the set
that stops answering, its pod restarting or cut off, holds the Shard's writes for about
`server.replica_lag_timeout` (5 s), then leaves the set by a Catalog change, and enters it again by
itself once back and caught up. `"min_in_sync": 2` makes a Shard refuse writes, 503
`in_sync_below_min`, while fewer Replicas are in sync, so with `"replicas": 2` a pod restart
refuses its Shards' writes until it is back: `thoth_cluster_shards_below_min_in_sync` counts such
Shards. Any Shard whose `in_sync` set is smaller than its Collection's `replicas`, its redundancy
reduced while a Replica is out of the set (cut off, restarting, catching up or being added), is
counted by `thoth_cluster_shards_below_replicas{collection}`, named under `below_replicas` in
`/readyz`'s body (its `count`, and the first 10 by Collection and Shard; left out while there is
none) and marked `"below_replicas": true` in `GET /cluster/placement`. `/readyz` stays 200 for it:
the pod serves the Shard as before, and taking it out of the Service would only reduce redundancy
further. Every pod reports both series from its own Catalog, the same values: alert on one pod's
value or the maximum, not the sum. `thoth_log_commit_wait_seconds` is how long writes waited on
their In-sync set, `thoth_cluster_replica_lag_seconds` how long each Secondary Replica has lacked a write,,
`thoth_cluster_replica_pin_held_back_bytes` the log kept for it from compaction, which a pod down past
`server.replica_pin_timeout` (5 min) no longer holds back: back, it is copied anew from files, and
`thoth_cluster_in_sync_changes_total` each Replica leaving or entering a set. A get is answered
by the Shard's Primary Replica only while each other Replica of the set grants it a lease,
renewed by a heartbeat between their pods every second: a pod cut off from the set's others
answers its Shards' gets 503 `no_lease` within `server.replica_lease` (4 s), retryable. A pod holding a Shard's
Primary Replica that stops answering the Leader for `server.primary_replica_timeout` (10 s) is
replaced: the Leader names another Replica of the set the Primary Replica, by a Catalog change,
and the stopped pod's Replica follows it once back. A pod that answers but whose Shard is stuck,
its disk hung or failed, has its own Primary Replica replaced the same way, within about the
same time, and stays in the cluster. Meanwhile the Shard's writes and gets are
answered 503 `failover` with `Retry-After: 1`, through every pod, from the moment its Primary
Replica's pod is not reached until the Replica named in its place takes over, once the lease it
granted the lost one has run out (`server.replica_lease`, which with the defaults has by then):
about 10 s in all with the defaults, which a client retries through, writes with the same Op id.
A pod that stops cleanly, on SIGTERM as at a rollout, or for a failed Shard, does not wait for
the Leader: before its Shards close it names another Replica of each set the Primary Replica of
each Shard it leads, the same change, so the Shard answers `failover` only until that Replica's
lease has run out, about `server.replica_lease` (4 s; 3.7 to 4.4 s measured), not 10 s after the
pod has exited. It logs each change at WARN (`cause` `node_stopping`), then `the Node stopping
had its Primary Replicas replaced, its Shards close now` at INFO with how many (`replaced`,
`of`) and how long (`seconds`, at most 5). A change not made by then, as with no Leader reached, is
left to the Leader as for a pod lost. A Shard whose Secondary Replica the pod holds still holds
its writes about `server.replica_lag_timeout` (5 s), a second or three more when the pod
stopping is the Leader.
A code other than `failover` is not a failover: `in_sync_below_min`, for one, lasts until a
Replica catches up. Its searches go on, answered 200 by its other Replica, the Shard
flagged `"failover": true` in `freshness` while that Replica is out of touch with its Primary
Replica or waiting out its lease: such a search may miss the writes acknowledged just before the
loss until the new Primary Replica takes over. A Collection of one Replica has no failover: its
Shard on a pod not reached answers 503 `shard_unavailable`, until the pod is back;
`thoth_cluster_primary_replica_changes_total` counts each change. A Shard with Secondary Replicas
cannot be moved yet.

**The image.** The overlay needs an image with clustering: v0.0.2 (`ddee55c`) or later, as
v0.0.3 (`20dba8b`, the base's pin). v0.0.1 (`3b1af0c`) has none: its Server refuses `cluster_key_file` as an unknown field and
exits 2. To run another build, push it (`docs/operations/docker.md`, Build and publish) and run
`kustomize edit set image dbblackdiamond/thoth=dbblackdiamond/thoth:<tag>` in `cluster/`.

What the overlay changes:

| Object | Change |
|---|---|
| StatefulSet `thoth` | 3 replicas, `podManagementPolicy: Parallel`: pods start and stop at once (OrderedReady would hold every pod behind a broken one). Each pod on its own Kubernetes node where the scheduler can (Spread over Kubernetes nodes, below). The Server listens on 8082 too, the cluster listener. A second container, `join`, joins the Node (below). |
| ConfigMap `thoth-config` | `cluster/thoth-server.yaml`: the base's config with `cluster_key_file`, `cluster_bind: 0.0.0.0:8082`, `cluster_address: "{fqdn}:8082"` and `api_address: "{fqdn}:8080"`. The container's command replaces `{fqdn}` with the pod's stable name (`hostname -f`: `thoth-1.thoth-headless.thoth.svc.cluster.local`), so every pod has the same config, and `GET /cluster/nodes` lists each Node at its pod's name, its API on 8080 and its cluster listener on 8082. And `join.sh`. |
| Secret `thoth-keys` | `cluster.key` beside the two key files, the same on every pod: every call between Nodes carries it. |
| Service `thoth-headless` | Port 8082, and `publishNotReadyAddresses`: a pod's name resolves from its start, as the Leader reaches a joining or restarting pod there before it is ready. A deleted pod's name stops resolving and a stopped Server's port refuses, so a recovery takes the Node as lost: no Node's address is ever a proxy or a Service's IP. |
| Service `thoth-join` | The ready pods' port 8082, which a new pod joins through (below). Only for that. |
| PodDisruptionBudget `thoth` | One pod evicted at a time, as by a node drain: two of three voters down leave no majority. |
| NetworkPolicy `thoth` | Port 8082 from the thoth pods only: the Nodes speak plain HTTP/2 to each other. 8080 and 8081 stay open as without it. Only a network plugin that enforces NetworkPolicy applies it. |

The `thoth` and `thoth-admin` Services front every ready pod: any Node takes any call, and sends
its Shards' part to the Nodes holding them.

### Deploy a cluster

1. **Make the keys**: the base's two (Deploy, step 1), and the cluster key.

   ```bash
   mkdir -p deploy/kubernetes/cluster/keys
   ( umask 077; openssl rand -hex 32 > deploy/kubernetes/cluster/keys/cluster.key )
   ```

2. **Set the image** (above).
3. **Apply**:

   ```bash
   kubectl apply -k deploy/kubernetes/cluster --context <cluster>
   kubectl -n thoth rollout status statefulset/thoth --context <cluster>
   ```

4. **Check it**: each pod lists the same three Nodes, all voters, each at its pod's name.

   ```bash
   kubectl -n thoth exec thoth-2 -c join --context <cluster> -- curl -s 127.0.0.1:8081/cluster/nodes
   ```

**From a Server of the base**, keeping its data: `podManagementPolicy` cannot change on a
StatefulSet that exists. Delete the StatefulSet alone, which keeps its volume claim, then apply the
overlay: pod 0 starts on its data directory as the first Node, holding every Shard of its
Collections, and the new pods join it. Spread the Shards with Moves (Scale up, below). A Server of
v0.0.1 is upgraded one way at that start: copy its volume first if you may need to go back
(Change it, The image).

```bash
kubectl -n thoth delete statefulset thoth --context <cluster>
kubectl apply -k deploy/kubernetes/cluster --context <cluster>
```

**The cluster's admin calls** go to the admin port of any pod but where said otherwise; those that
change the cluster take the management key (`docs/design/clustering-design.md` section 13 lists them):

```bash
kubectl -n thoth port-forward pod/thoth-0 8081:8081 --context <cluster> &
KEY=$(grep -m1 . deploy/kubernetes/base/keys/management.keys)
curl -s 127.0.0.1:8081/cluster/nodes
curl -s 127.0.0.1:8081/cluster/placement
curl -s -X POST -H "authorization: Bearer $KEY" 127.0.0.1:8081/cluster/nodes/<id>/drain
```

### How a pod joins

The `join` container runs `cluster/join.sh` once its pod's Server has started. A new Server's
Catalog is at version 0, its cluster level set already (none with `raise_cluster_level: manual`,
below), and a join, a create or any other change
moves it on. Its own new address or release does not: a pod upgraded before its join ran is
still at version 0, and joins.

- **A Node past version 0** does nothing: a member restarted on its volume rejoins by itself,
  whichever pods are up, and a Server of the base keeps its Collections as the first Node.
- **Pod 0 on an empty volume** starts a new cluster when no ready pod answers past version 0
  (through `thoth-admin`): a new deploy.
- **Any other pod on an empty volume** joins through `thoth-join`: `POST /cluster/join` on its
  own admin port, naming `thoth-join:8082`. That Service's endpoints are the ready pods, all of
  them members, so a pod never joins one that is itself waiting to join, as pod 0 back on an
  empty volume and refused (A Node lost for good, below).

It retries every 2 seconds for 5 minutes, logging each new answer
(`kubectl -n thoth logs thoth-1 -c join`), then exits and restarts. Once the Node is a member it
marks it, and the container turns ready: the pod takes client calls only once its Node is a
member and its Server is ready. A 409 `join_refused` means the volume does not fit the cluster:
the Node was removed, and never joins again on its data, or a Node still listed holds the pod's
address, as when the pod lost its volume; or the pod's image is of a release earlier than the
cluster level (Going back after an upgrade, below). The join is a container, not a postStart hook: the
kubelet publishes a pod's IP only once that hook returns, and the Leader must reach the pod at its
name to finish the join.

### Voters, restarts and updates

- **Voters.** Nodes vote in the order they join, up to the voter count, 3 by default: the first
  three. One voter of three down leaves a majority; two leave none, and the Catalog cannot change
  (no create, alter, drop, Move, join or removal) until one returns, while the Shards of the Nodes
  up take writes, gets and searches. `PUT /cluster/voter-count` sets 1, 3 or 5
  (`docs/design/clustering-design.md` section 13, Voters).
- **A restart** on the pod's volume rejoins by itself: the Server waits up to 30 seconds for the
  Leader to send it what it missed, then starts on the Catalog it holds. Every pod at once, as
  after an outage, comes back the same way: they start together and elect a Leader.
- **An update** (a new config, key file or image) replaces the pods one at a time, the highest
  ordinal first, each once the one before is ready, each serving 5 seconds more before it stops
  (Why a pod waits 5 seconds to stop, above). Each pod's Shards are unavailable while it
  restarts: about 5 seconds a pod on kind with little data (Tested, below), longer with more
  Shards to open. A Shard with Secondary Replicas stays available: the pod replaces its Primary
  Replicas as it stops, so their writes are answered `failover` for about a lease, the
  writes of those whose Secondary Replica it holds are held about `server.replica_lag_timeout`,
  and searches go on (No high availability, above).
- **Moves and an upgrade.** Finish or cancel the Moves under way (`GET /cluster/placement`,
  `DELETE /cluster/moves/{id}`) before a new image upgrades a Node in one. A Move between Nodes of
  different releases is refused (409 `move_refused`), or, under way when a Node in it restarts
  on the new release, waits at its hand-over, listed `waiting` with both releases, its source
  taking the writes, unless the later release allows the pair (`docs/design/clustering-design.md`
  section 13.5). It hands over once both Nodes run the new image. Move Shards before or after
  the upgrade.
- **Going back after an upgrade.** `GET /cluster/nodes` lists each Node's `release` and the
  cluster's `level`: the earliest release every Node runs, `null` while a Node of v0.0.2 is
  listed. While pods are being replaced the level stays where it was, and the image can be set
  back: each pod restarts on the earlier release and is recorded there again. Once the last pod
  is recorded on the new release, the Leader raises the level by itself (not with
  `raise_cluster_level: manual`, next), and the new release may
  then write what the earlier one cannot read. Do not set the image back after that. A pod of
  0.0.3 or a later release set back below the level does not start, nor runs on once it
  applies the level, as one set back while the last pod restarted: its Server exits non-zero,
  its last log line naming its release and the level (`... runs release 0.0.3, earlier than
  0.0.4, the cluster level: start it on release 0.0.4 or a later one ...`), and the pod
  crash-loops until its image is set to the level's release or a later one; then delete that
  pod (`kubectl -n thoth delete pod thoth-2`), as a StatefulSet does not replace by itself a pod
  that never became ready on its template (Kubernetes' forced rollback). A pod of v0.0.2,
  which knows no level, fails at its start while its Raft log holds the raise; later it starts,
  but the Leader refuses to record it (a warning in the pod's log names its release and the
  level) and it stops following the Catalog at the first change it cannot read. A pod of the
  earlier release on an empty volume is refused, 409 `join_refused`. A single Server set back
  does not start either; on v0.0.2 it later starts without its level. Going back is then
  restoring each volume as it was before the upgrade, so check the new release on the first
  pods before the last one is replaced (`docs/design/clustering-design.md` section 13.5).
- **A window to go back.** To keep going back possible through the whole upgrade, set
  `raise_cluster_level: manual` in `cluster/thoth-server.yaml` in the same change as the new
  image (v0.0.2 refuses the setting, so not before; take it out again in a change that sets
  v0.0.2 back): the pods share the ConfigMap, so every Node holds the same value, as it must.
  No Leader then raises the level by itself. Once the new release has run well on every pod,
  finish the upgrade: check that `GET /cluster/nodes` lists every Node at the new release and
  `level_due` set, then raise it on any pod, and keep `manual` for the next upgrade or set
  `auto` back (`docs/operations/configuration.md` section 16):

  ```bash
  curl -s -X POST -H "authorization: Bearer $KEY" 127.0.0.1:8081/cluster/level
  ```

  A 409 `level_refused` names a Node not yet recorded at the new release: wait for its pod, or
  upgrade it, and call again.
- **Keep the stable names.** The cluster records each Node at its pod's name. One Node back at a
  new address is recorded again through the Leader, but every Node back at new addresses at once
  would know none of the others' (`thoth-ng-yyyx.44`): do not rename the StatefulSet, its
  Service or the namespace of a running cluster.

### Spread over Kubernetes nodes

A Kubernetes node lost takes every pod on it: two voters of three on one node leave no majority
when it goes, and each pod's Shards go down with it. So the StatefulSet asks the scheduler to put
each pod on a node of its own (pod anti-affinity by `kubernetes.io/hostname`), as a preference:
on fewer nodes than pods, the pods still all run, some sharing a node. Each pod asks for the
resources of its own work, so the scheduler places a second one on a node only where they fit.
The scheduler places a pod only when it starts: a pod that shares a node goes on sharing it
after nodes are added, until it is deleted and starts again (its Shards unavailable meanwhile),
and a pod whose volume is bound to one node, as on local storage, stays there.

To require the spread, replace the `affinity` block of `cluster/statefulset.yaml` with:

```yaml
      affinity:
        podAntiAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
            - topologyKey: kubernetes.io/hostname
              labelSelector:
                matchLabels:
                  app.kubernetes.io/name: thoth
```

Required, a pod that finds no node without a thoth pod stays `Pending`, its Node down: keep at
least as many schedulable nodes as pods, and one more for a node drain, or the drained node's pod
waits for it to return.

### Scale up

```bash
kubectl -n thoth scale statefulset/thoth --replicas=4 --context <cluster>
```

The new pod starts on an empty volume and joins, as a non-voter while three Nodes vote. It holds
nothing: a create places new Shards on it, and the Shards placed before stay where they are. Move
some onto it, one Move per Shard (`docs/design/clustering-design.md` section 13.2, Spreading Shards onto
a new Node). A pod of an ordinal that ran before starts on that ordinal's volume claim if it was
kept: delete the claim first (Scale a cluster down, step 6).

### Network and clocks between Nodes

- **One site.** The Catalog's Raft group sends a heartbeat every 500 ms and waits 375 ms for an
  append's answer, which includes the follower's disk syncs; a Node is counted down after 3
  seconds without an answer, and an election follows 1.5 to 3 seconds without a heartbeat
  (`docs/design/clustering-design.md` section 5.2). These are constants, set for the Nodes of one site,
  a round trip under a millisecond (section 8.2 there): keep a cluster in one region, not across
  several.
- **Bandwidth.** A Move copies the Shard's files between Nodes, about 3 KB per document
  (29 GB for 10M), in minutes at 1 Gb/s. A search sends its rounds to every Node holding a
  Shard of its Collection.
- **Port 8082** open between every two pods. The calls are plain HTTP/2 with the cluster key on
  each: keep other pods off the port (the NetworkPolicy), and encrypt in the network layer
  where the network between hosts is not trusted. TLS between Nodes is later work.
- **DNS.** Each pod resolves the others' names under `thoth-headless`, from their start.
- **Clocks.** Nothing in this stage compares clocks between Nodes: each Raft timeout and a Move's
  stall timeout run on one Node's monotonic clock. Keep the hosts' clocks synchronised all the
  same (NTP, as for any Kubernetes node): the logs and a Move's `appended_at`
  (`docs/design/clustering-design.md` section 13.3) carry each Node's own time, and the exact gets of
  replication, a later stage, will bound the drift between Nodes as a requirement.

### A Collection's Replicas: raise, lower, replace a lost one

From cluster level 0.0.4, through any pod, with the management key (`docs/design/api-layer-design.md`
sections 6.8 and 6.10):

- **Raise `replicas`**: `PATCH /v1/tenants/{tenant}/collections/{name}` with
  `{ "replicas": 2 }`, from 1 as well. It is refused, 503 `cluster_unavailable`, with fewer Nodes
  not draining than asked, so scale up first. It answers at once; the Leader then adds a Replica to
  each Shard, on the Node holding the fewest, copied from the Primary Replica while the Shard
  serves. Watch `GET /cluster/placement`: each add shows in the Shard's `moving`, `adds` `true`,
  and is done once the Node is in its `in_sync`. A copy reads about 3 KB per document from the
  Primary Replica's Node, at `server.move_bytes_per_second`; every Shard copies at once.
- **Lower `replicas`**: the same call, `{ "replicas": 1 }` (with `min_in_sync` too if it would
  exceed `replicas`, else 400). Each Shard loses a Secondary Replica at once, one outside the
  In-sync set first, never its Primary Replica, and the Node it was on removes its files.
- **Raise `min_in_sync`**: `{ "min_in_sync": 2 }`. A Shard whose In-sync set is smaller refuses
  writes, 503 `in_sync_below_min`, until enough Replicas caught up: raise `replicas` first and wait
  for the adds.
- **Replace a lost Replica**, one whose Node is gone for good (a Primary Replica lost is first
  replaced by the Leader, on its own, from the In-sync set, which leaves the lost Node a Secondary
  Replica out of the set, still counted toward `replicas`):
  `POST /cluster/collections/{id}/shards/{shard_id}/replicas/{lost node id}/replace`, no body, or
  `{ "destination": "<id>" }` to pick the Node. A Replica is added on the Node holding the fewest,
  copied from the Primary Replica, and the lost one leaves the Placement as it enters the Shard's
  `in_sync`; the Shard lists the add in `moving` with `replaces` meanwhile. Refused, 409
  `move_refused`, for the Primary Replica (wait for the Leader to replace it), and for a Replica in
  the In-sync set while the Leader counts its Node up (`GET /cluster/nodes` shows `down`): a Node
  up is emptied by Moves, below. The same call made again is answered as before, so make it again
  after a 503.

### A Node lost for good

When a pod's volume is gone for good (its disk, or its claim deleted):

- **Its Shards' documents are gone.** They answer 503, and so does every search of their
  Collections. Not a Shard of a Collection of `replicas` 2 or more with a Replica in sync on
  another Node: the Leader makes that one its Primary Replica, its reset is refused, and its
  lost Replica is replaced as above (Replace a lost Replica), one call for each Shard
  `GET /cluster/placement` places on the lost Node. A Shard reset onto one Node is given the
  other Replicas of its `replicas` by the Leader, on Nodes up that hold none of it.
- **The StatefulSet starts the pod again** on a new, empty volume, at the same name. Its join is
  refused, 409 `join_refused` (the lost Node still holds the address), and it stays unready.
- **If the voters left are a majority** (one lost of three), the cluster has a Leader. The lost
  Node is removed (`POST /cluster/nodes/{id}/drain`, then `DELETE /cluster/nodes/{id}`) once no
  Placement names it: replace each of its Replicas of a Collection of more than one, reset each
  of its other Shards, empty, onto another Node (`docs/design/clustering-design.md` section
  13.4), or drop its Collection, whose drop the Leader
  reports for the lost Node once the new pod at its name answers as another Node
  (`thoth-ng-yyyx.84`). Once the Node is removed, the new pod joins by itself, as a new Node.
- **If they are not** (two of three lost), recover the cluster first, as
  `docs/design/clustering-design.md` section 13.1 says step by step, with what each refusal means. A
  Node to be named lost must be stopped, or unreachable at its address, before the call: its pod
  deleted, or running on an empty volume (a new Node there, which the call takes as lost). A pod
  that runs on the lost Node's volume is not lost. The recovered cluster no longer lists the lost
  Nodes, so the new pods at their names join by themselves. A Collection with a Shard on a lost
  Node can then be dropped: its drop no longer waits for that Node.
- **Pod 0** on an empty volume starts a cluster of its own when no other pod is ready, as when
  every pod lost its volume. Should that happen while the cluster's pods are only restarting,
  pod 0 turns ready as an empty cluster, which the Services send clients to: once the others are
  ready, delete pod 0's claim and pod again, losing what clients wrote to that cluster. Pod 0
  then starts on an empty volume once more and is refused while its old Node holds its name:
  remove that Node, as above, and pod 0 joins by itself.

## Scale a cluster down

Scaling the StatefulSet down stops the pods of the highest ordinals first and keeps their volume
claims. Each pod is a Node holding Shards, and a Shard has one copy: never scale down before the
Node it stops holds nothing. For each Node, the highest ordinal first, one at a time (the
cluster's admin calls, above; `docs/design/clustering-design.md` section 13.2 has the steps in full):

1. **Find its id**: `GET /cluster/nodes`, the Node at the pod's cluster address.
2. **Mark it draining**: `POST /cluster/nodes/{id}/drain`. Nothing new is placed on it.
3. **Move each of its Shards** to another Node, `POST /cluster/moves`, and wait until
   `GET /cluster/placement` names it in no Placement. The Shards take writes and searches
   throughout but for each Move's hand-over. For a Collection of more than one Replica, name
   the Node in each call, `"source": "<its id>"`: it may hold a Shard's Primary Replica, which
   the Move hands over, or a Secondary Replica, which the Move replaces by a Replica on the
   destination, copied from the Primary Replica, the Node leaving once that one is in sync. Pick
   a destination that holds no Replica of the Shard.
4. **Remove it from the cluster**, through another pod: `DELETE /cluster/nodes/{id}`. A 409
   `remove_refused` names the Shards still on it, or says it leads: stop it, and remove it once
   another Node leads.
5. **Scale down**: `kubectl -n thoth scale statefulset/thoth --replicas=<N> --context <cluster>`.
6. **Delete its volume claim**: `kubectl -n thoth delete pvc data-thoth-<N> --context <cluster>`.
   A removed Node is refused if it joins again on its data, so the next pod of that ordinal must
   start on an empty volume, as a new Node.

What goes wrong otherwise:

- **Scaled down first**, the Node is down, not gone: its Shards answer 503 and every Collection
  with a Shard there is unsearchable until the pod returns with its volume. A Move cannot empty
  it, as it copies from the Node it empties. Scale it up again, then follow the steps.
- **Two voters stopped at once**, of three, leave no majority: no Catalog change, Moves and
  removals included, until one returns.
- **The volume claim deleted** before the Node was emptied: its Shards' documents are gone for good.
- **The volume claim kept** after the removal: the next pod of that ordinal starts as the removed
  Node, which every Node refuses. Its join container logs the 409 `join_refused` and the pod
  stays unready: scale down again, delete the claim, and scale up.

## Remove it

```bash
kubectl delete -k deploy/kubernetes/base --context <cluster>      # or deploy/kubernetes/cluster
```

This deletes the namespace and with it the volume claims. With a StorageClass whose reclaim policy
is `Delete` (most defaults), the volumes and their data go too. To keep the data, use a `Retain`
StorageClass, or delete only the StatefulSet and Services.

Not included: an Ingress, backups, and for the base a NetworkPolicy and a PodDisruptionBudget
(with one replica it would only block node drains); the `cluster/` overlay has both.

## Tested (2026-12-10): the preStop hook on kind

kind v0.30 (Kubernetes 1.34, kube-proxy in iptables mode, three workers), image `20dba8b`
(v0.0.3), the `cluster/` overlay under a test overlay with smaller sizes, then `small/`. A
client pod searched through the `thoth` Service 10 times a second, each search on a new
connection, with a 35-second timeout, past the request deadline. Each side had 9 pod restarts
of the cluster (`kubectl rollout restart`, or one pod deleted at a time) and 2 or 3 restarts of
the single Server:

| Searches through the Service | Without the hook | With it |
|---|---|---|
| Cluster: sent | 2,151 | 2,387 |
| answered 200 / 503 / 429 | 1,533 / 390 / 205 | 1,972 / 267 / 148 |
| refused / timed out | 7 / 16 | 0 / 0 |
| A rollout of the three pods | 18 s | 32 s |
| One Server: sent, restarts | 939, 2 | 1,550, 3 |
| refused / timed out | 20 / 19 | 30 / 4 |
| A rollout of the pod | 3 s | 7 to 8 s |

- **With the hook** no search through the cluster waited for its timeout; each got 200, or 503
  while the Shards of the pod restarting were down. The single Server answered through the
  hook; a search sent as it exited could still wait (Why a pod waits 5 seconds to stop, above).
  So could one sent as all three pods of the cluster exited at once, deleted together: 12.
- **With or without it**, in 2 runs of 3 a search through a Node calling the Node just stopped
  waited up to 27 s, nine tenths of the request deadline, and was answered 503: the Node's call
  to the stopped Node's address went unanswered, with no refusal. Those searches filled the
  Node's search cap meanwhile, so it answered 429. The hook does not change this: the Nodes
  reach each other at their pods' names, not through a Service. Fixed since (`thoth-ng-5jsm.4`):
  a connection to another Node not made within 2 seconds is given up. Run again on kind with
  the fix (3 restarts, 3 deletes one pod at a time, one delete of all three): no call between
  Nodes took over 2.0 s, the searches that waited on one, up to 7 a run, were answered 503 within
  2.0 s, and no search was answered 429.

## Tested (2026-12-10): upgrading a cluster on kind from v0.0.2 to v0.0.3

kind (one arm64 node per worker, three workers), v0.0.2's `cluster/` overlay with its image
`ddee55c`, then v0.0.3's with `20dba8b`, under a test overlay with `small/`'s sizes. A Collection
of 3 Shards, one per Node, held 300 documents:

- **The upgrade** replaced the pods in 15 to 18 seconds. Once the last pod ran 0.0.3 the Leader
  raised the level to 0.0.3 by itself. Searches through the `thoth` Service all along: the same
  top 5 before, during and after, or 503 `shard_unavailable` while the pod holding a Shard
  restarted. About once a pod, a search sent as the pod was deleted waited for the client's
  timeout instead (`thoth-ng-5jsm.3`), which the `preStop` hook since added prevents (above).
- **With `raise_cluster_level: manual`** in the same apply as the image, the level stayed
  `null`, `level_due` `0.0.3`. v0.0.2's manifests applied then set every pod back on v0.0.2,
  keeping a document written on 0.0.3. Upgraded again, `POST /cluster/level` through a pod that
  did not lead raised the level, and a second call changed nothing.
- **v0.0.2 set back after the raise**: its first pod crash-looped (`unknown variant
  RaiseLevel`), and the rollout stopped there. v0.0.3's manifests applied again and that pod
  deleted, the cluster was whole, every document kept.

## Tested (2026-12-04): a cluster on kind

kind v0.30 (local, one arm64 node, kindnet, which enforces NetworkPolicy), the `cluster/` overlay
under a test overlay with `small/`'s sizes and an image built from `feat/clustering` (`a9117f5b`):

- **Forming.** The three pods were ready 9 to 17 seconds after the apply, each listing the same
  three Nodes, all voters, at their stable names. A Collection of 3 Shards was placed one per
  Node; a search through each Node found the same hits across them.
- **Restarts.** A deleted pod was ready again in 4 to 6 seconds, rejoined; pod 0 too. All three
  deleted at once were ready again in 4 to 8 seconds, and found every document. A config change,
  or `kubectl rollout restart`, replaced the pods one at a time, in 14 to 16 seconds for three.
- **Scaling.** Scaled to 4, the new pod joined as a non-voter. A Shard was moved onto it, then the
  scale-down steps above emptied and removed it (removed before its Move: 409 naming the Shard).
  Scaled up on its kept claim, the pod stayed unready on 409 `join_refused` (removed); with the
  claim deleted, it joined as a new Node.
- **Pod 0's volume lost** (its claim and pod deleted) while scaling to 4: the new pod 3 joined the
  cluster, and pod 0 stayed unready on 409 `join_refused` (its old Node holds the address), the
  Leader listing the old Node `down`. Once that Node, emptied before, was removed, pod 0 joined as
  a new Node. With the old Node holding a Shard, every search of its Collection answered 503, its
  drop stayed `dropping`, and the removal was refused (`thoth-ng-yyyx.79`).
- **Two voters' volumes lost** of three: the recovery's dry run on each survivor reported `held`,
  the confirmed call on one recovered the cluster, the pods back on empty volumes at the lost
  Nodes' names counting as lost; they then joined by themselves. Searches of the Collection with a
  Shard on a lost Node answered 503, its gets of the other Shards 200, and its drop finished.
- **From the base**: a Server of `small/` holding a Collection, its StatefulSet deleted and the
  overlay applied, became the first Node holding its Shards; the two new pods joined it and every
  Node found its documents.
- **NetworkPolicy**: from another namespace, 8080 and 8081 answered and 8082 timed out; from a
  thoth pod, 8082 answered.
- **Not tested here**: a real multi-node cluster, cloud storage, the image as published (none
  carries clustering yet), and the pinned 100 GiB, 8-CPU sizes.

## Tested (2026-11-25)

- **kind (local, arm64, image `635b173`):** the restricted namespace admitted the pod; it ran as
  uid 10001 on a read-only root filesystem; `/readyz`, `/stats` and `/metrics` answered; the API
  answered 401 without a key and 201 to a create; a document written before deleting the pod was
  read back after; a config change rolled the pod onto the new ConfigMap.
- **DigitalOcean (one amd64 node, 1.9 CPUs, `small/`, image `1dd45be`):** the 1 GiB
  `do-block-storage` volume was provisioned and attached, and `fsGroup` gave the `thoth` user the
  data directory and the key files (mode 0440). A Collection of 2 Shards was created, a batch of 3
  documents stored, and a search found its hits across both Shards. After the pod was deleted, the
  new pod reattached the volume, read a document back and found the same hits. Deleting the
  namespace deleted the volume.
