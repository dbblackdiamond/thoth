# thoth-server in Kubernetes

Kustomize manifests for the thoth Server (the API and the engine in one process), from the
published image `dbblackdiamond/thoth` (`docs/docker.md`).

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
```

## Why a StatefulSet of one replica

One process owns one data directory, and v1 has no replication. A second replica would be a
second, unrelated Server with its own data. So the workload is a StatefulSet with exactly one
replica and its own PersistentVolumeClaim (`data-thoth-0`), not a Deployment:

- A Deployment's rolling update starts the new pod while the old one still runs. On a
  ReadWriteOnce volume the new pod cannot attach, or, on the same node, it fails to open the data
  (fjall's lock file refuses a second open). The StatefulSet stops the old pod first.
- An update or a restart is therefore a short outage: SIGTERM, the requests in flight finish
  (up to `server.request_deadline`, 30 s; the pod gets 60 s), then the new pod recovers and
  turns ready. `/readyz` keeps it out of the Service until its Coordinator is open.
- Do not scale it, and do not add a HorizontalPodAutoscaler.

## What each piece does

| Object | Name | What it does |
|---|---|---|
| Namespace | `thoth` | Enforces the restricted Pod Security Standard, which the pod meets. |
| ConfigMap | `thoth-config-<hash>` | `thoth-server.yaml`, mounted at `/etc/thoth/config/`. Its name carries a content hash, so an edit restarts the pod. |
| Secret | `thoth-keys-<hash>` | `management.keys` and `document.keys`, mounted read-only (mode 0440, group of the `thoth` user) at `/etc/thoth/keys/`. Hashed like the ConfigMap. |
| Service | `thoth` | The API, port 8080. The one to expose outside the cluster, if any. |
| Service | `thoth-admin` | `/livez`, `/readyz`, `/stats`, `/metrics` on 8081, no key. Keep it inside the cluster. |
| Service | `thoth-headless` | The StatefulSet's governing Service: the pod's DNS name `thoth-0.thoth-headless.thoth.svc`. |
| StatefulSet | `thoth` | The pod `thoth-0`: the image's `thoth` user (uid 10001), read-only root filesystem, no capabilities, readiness on `/readyz`, liveness on `/livez`, Prometheus annotations for `/metrics`. |
| PersistentVolumeClaim | `data-thoth-0` | The data directory, `/var/lib/thoth/data`. From the cluster's default StorageClass unless you name one. |

## Deploy

The image runs on **linux/amd64 and linux/arm64 nodes** from `3b1af0c` (v0.0.1) on. (Of the
older tags, `1dd45be` is amd64 only and `635b173` arm64 only; see `docs/docker.md`.)

1. **Make the keys** (once). A key is any string on a line; the document key file may be empty.

   ```bash
   mkdir -p deploy/kubernetes/base/keys
   ( umask 077
     openssl rand -hex 32 > deploy/kubernetes/base/keys/management.keys
     : > deploy/kubernetes/base/keys/document.keys )
   ```

2. **Pick the image tag** in `base/kustomization.yaml` (`images:`, `newTag`): a published
   tag, the main commit it was built from. The default is `3b1af0c`, v0.0.1.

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
  indexing, 30% for searching, 70% for rerank readers, and the Server's search cap at 4 x the
  searching cores (one more search is answered 429). At 8 CPUs: 4, 2, 5 and 8 searches at once.
  Set a CPU limit, or the engine sizes itself for the whole node.
- **Memory.** The engine's pools are capped at `memory.engine_budget_bytes` and the request
  bodies at `server.request_bytes` (256 MiB). The rest of the limit is page cache for the data,
  which search benefits from once the data outgrows it (`docs/workload-sensitivities.md`).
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
  `docs/kubernetes-storage.md`.
- **The small overlay** sets 250m CPU requested and 1 CPU limit, 768 MiB, a 1 GiB volume, and an
  engine budget of 512 MiB (the `gate-512m` pools) with a 64 MiB request budget. At 1 CPU the
  engine runs 1 indexing core, 1 searching core and 1 rerank reader, and takes 4 searches at once.
  For some thousands to a few hundred thousand documents; not for benchmarks.

## Change it

- **The config.** Edit `base/thoth-server.yaml` (or, in your own overlay, replace it as `small/`
  does), then `kubectl apply -k`. The ConfigMap gets a new name and the pod restarts with it.
  What each option does: `docs/configuration.md`.
- **The keys.** Edit the files under `base/keys/`, then apply. The Secret gets a new name and the
  pod restarts, since the Server reads its keys only at start.
- **The image.** Change `newTag`, or run
  `kustomize edit set image dbblackdiamond/thoth=dbblackdiamond/thoth:<tag>` in `base/`, then
  apply. A short outage, as above.
- **Your own sizes.** Copy `small/` as a starting point: it shows how to replace the config and
  patch the resources and the volume size. The volume size is fixed when the claim is made; to
  grow an existing one, edit the PersistentVolumeClaim if its StorageClass allows expansion.

## Expose it

- Expose only the `thoth` Service (an Ingress, or `type: LoadBalancer`), with TLS at the Ingress.
  The API needs a key on every call, but it speaks plain HTTP.
- Keep `thoth-admin` inside the cluster: it takes no key and its metrics name Tenants,
  Collections and Shards. A NetworkPolicy that admits port 8081 only from your monitoring
  namespace is a good addition; it is not included, since it depends on the cluster.

## Scale a cluster down

The base runs one Server; the manifests of a cluster of several Nodes are to come
(`thoth-ng-yyyx.24`). Once the StatefulSet runs several Nodes joined in one cluster, scaling it
down stops the pods of the highest ordinals first and keeps their volume claims. Each pod is a
Node holding Shards, and a Shard has one copy: never scale down before the Node it stops holds
nothing. For each Node, the highest ordinal first, one at a time (calls on the admin port with the
management key; `docs/clustering-design.md` section 13.2 has the steps in full):

1. **Find its id**: `GET /cluster/nodes`, the Node at the pod's cluster address.
2. **Mark it draining**: `POST /cluster/nodes/{id}/drain`. Nothing new is placed on it.
3. **Move each of its Shards** to another Node, `POST /cluster/moves`, and wait until
   `GET /cluster/placement` names it in no Placement. The Shards take writes and searches
   throughout but for each Move's hand-over.
4. **Remove it from the cluster**, through another pod: `DELETE /cluster/nodes/{id}`. A 409
   `remove_refused` names the Shards still on it, or says it leads: stop it, and remove it once
   another Node leads.
5. **Scale down**: `kubectl -n thoth scale statefulset/thoth --replicas=<N> --context <cluster>`.
6. **Delete its volume claim**, `data-thoth-<N>`. A removed Node is refused if it joins again on
   its data, so the next pod of that ordinal must start on an empty volume, as a new Node.

What goes wrong otherwise:

- **Scaled down first**, the Node is down, not gone: its Shards answer 503 and every Collection
  with a Shard there is unsearchable until the pod returns with its volume. A Move cannot empty
  it, as it copies from the Node it empties. Scale it up again, then follow the steps.
- **Two voters stopped at once**, of three, leave no majority: no Catalog change, Moves and
  removals included, until one returns.
- **The volume claim deleted** before the Node was emptied: its Shards' documents are gone for good.
- **The volume claim kept** after the removal: the next pod of that ordinal starts as the removed
  Node, which every Node refuses; it serves its old Catalog to itself.

## Remove it

```bash
kubectl delete -k deploy/kubernetes/base --context <cluster>
```

This deletes the namespace and with it the volume claim. With a StorageClass whose reclaim policy
is `Delete` (most defaults), the volume and its data go too. To keep the data, use a `Retain`
StorageClass, or delete only the StatefulSet and Services.

Not included: an Ingress, a NetworkPolicy, backups, and a PodDisruptionBudget (with one replica it
would only block node drains).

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
