<p align="center">
  <img src="images/thoth_logo.svg" alt="thoth logo" width="200">
</p>

# Thoth

Thoth is a hybrid search server written in Rust. You store JSON documents in a Collection and
search them by BM25 text, by nearest-neighbour vectors, by filters, or by text and vectors
together, fused by reciprocal rank fusion (RRF). The storage and search engine is Thoth's own:
a durable log, with every index derived from it in the background.

**Status:** v0.0.3, API v1, one Tenant. A Server runs alone or as one Node of a cluster, with one
copy of each Shard: replication is not built yet. Soak benchmarks run to 40M documents, and the
HTTP API is benchmarked at 10M (MS MARCO passages with 1024-dimension embeddings).

## What it does

- **Text:** BM25 over impact-tiered postings, scored by MaxScore (ADR-0014), with per-field
  boosts and stemming.
- **Vectors:** IVF lists of PQ codes with one Codebook per Collection, reranked against the raw
  vectors (ADR-0012, ADR-0015). Metrics are inner product, cosine and L2.
- **Multi-vector rescore:** token vectors (ColBERT style) rescore a search's candidates by
  MaxSim (ADR-0013).
- **Filters:** `eq`, `in`, `range`, `and`, `or`, `not` over declared filter fields, alone or
  combined with text and vectors.
- **Writes:** upserts by primary key, single or in batches atomic per Shard; deletes by key; and
  Delete jobs by filter.
- **Durability:** a write is acknowledged once the Canonical log has synced it. Segments, their
  indexes and visibility are rebuilt from the log, so a crash loses no acknowledged write.
- **Freshness:** indexing lag is bounded by slowing ingest (ADR-0007), and every search answer
  reports how far each Shard has indexed.
- **Limits:** one memory budget split into pools, and caps on indexing and searching cores.
  Overload is answered with 429 and `Retry-After`.
- **Clustering:** several Nodes form one cluster, its Catalog kept by Raft. A Collection's Shards
  are placed across the Nodes and searched across them, and an operator moves Shards between
  Nodes online and drains a Node. One copy per Shard: while a Node is down its Shards answer 503.
  A cluster upgrades one Node at a time: each Node records its release, and the cluster level,
  the earliest release every Node runs, gates what a later release may write.
- **Operations:** Prometheus metrics, `/stats`, liveness and readiness probes, a Docker image
  and Kubernetes manifests.

## Quick start

### With Docker

The image is `dbblackdiamond/thoth` on Docker Hub (linux/amd64 and linux/arm64).

```bash
mkdir -p ~/thoth/keys ~/thoth/data
( umask 077; openssl rand -hex 32 > ~/thoth/keys/management.keys; : > ~/thoth/keys/document.keys )
docker run -d --name thoth --user "$(id -u):$(id -g)" \
  -v ~/thoth/data:/var/lib/thoth/data -v ~/thoth/keys:/etc/thoth/keys:ro \
  -p 8080:8080 -p 127.0.0.1:8081:8081 \
  dbblackdiamond/thoth:latest
```

More in `docs/operations/docker.md`, including compose and your own config. For Kubernetes, see
`docs/operations/kubernetes.md` and `deploy/kubernetes/`.

### From source

You need a stable Rust toolchain; the Docker build uses 1.100.0.

```bash
cargo build --release -p thoth-server
mkdir -p ~/thoth/keys ~/thoth/data
( umask 077; openssl rand -hex 32 > ~/thoth/keys/management.keys; : > ~/thoth/keys/document.keys )
cat > ~/thoth/thoth-server.yaml <<EOF
server:
  data_dir: $HOME/thoth/data
  management_key_file: $HOME/thoth/keys/management.keys
  document_key_file: $HOME/thoth/keys/document.keys
EOF
target/release/thoth-server ~/thoth/thoth-server.yaml
```

By default the Server listens on loopback only: the API on `127.0.0.1:8080` and the admin port
on `127.0.0.1:8081`. Every engine setting has a default. `docs/operations/configuration.md` lists them all;
`config/` has example configs for 4 GiB and 16 GiB hosts.

## Using the API

Every API call takes a key as `Authorization: Bearer <key>`. A management key may do
everything; a document-and-search key may do everything except create, alter or drop a
Collection. The Tenant is `default` unless the config names another.

```bash
KEY=$(head -1 ~/thoth/keys/management.keys)
API=http://127.0.0.1:8080/v1/tenants/default

# Create a Collection: which fields are text, filters or vectors.
curl -s -X POST "$API/collections" -H "authorization: Bearer $KEY" \
  -H 'content-type: application/json' -d '{
  "name": "articles",
  "shards": 1,
  "fields": {
    "title":     { "text": {} },
    "lang":      { "filter": true },
    "embedding": { "vector": { "dims": 4, "metric": "cosine" } }
  }
}'

# Store documents: a batch, or one with PUT .../documents/{pk}.
curl -s -X POST "$API/collections/articles/documents" -H "authorization: Bearer $KEY" \
  -H 'content-type: application/json' -d '{
  "documents": [
    { "pk": "a1", "fields": { "title": "Disk-first search engines", "lang": "en" },
      "vectors": { "embedding": [0.9, 0.1, 0.0, 0.2] } },
    { "pk": "a2", "fields": { "title": "Moteurs de recherche hybrides", "lang": "fr" },
      "vectors": { "embedding": [0.1, 0.8, 0.3, 0.0] } }
  ]
}'

# Search: text and vector fused by RRF, under a filter.
curl -s -X POST "$API/collections/articles/search" -H "authorization: Bearer $KEY" \
  -H 'content-type: application/json' -d '{
  "text":   { "query": "disk search" },
  "vector": { "field": "embedding", "values": [0.8, 0.2, 0.0, 0.1] },
  "filter": { "eq": { "field": "lang", "value": "en" } },
  "top_k": 10
}'
```

A stored document is searchable once its Shard has indexed it, usually within seconds. Each
search answer's `freshness` gives every Shard's `indexed_seq` and `committed_seq`. Get, delete,
Delete jobs, pagination, rescoring and every error are in `docs/design/api-layer-design.md`, section 6.

The admin port takes no key. It serves `GET /livez`, `/readyz`, `/stats` (uptime, documents
ingested, ingest and search rates) and `/metrics` (Prometheus).

## Repository layout

| Path | What it is |
|---|---|
| `thoth-format/` | On-disk formats: log frames, Packs, payloads, index files, IVF lists, Codebooks. Encode and decode only, no I/O. |
| `thoth-engine/` | The engine as a library: Shards, the Canonical log, manifests, derived Segments, text, filter and vector search, visibility, memory and CPU pools. |
| `thoth-server/` | The `thoth-server` binary: the HTTP API and admin listeners, the Coordinator, the catalog. |
| `thoth-bench/` | Benchmarks and soak gates (`thoth-bench`, `search-load`), and their configs and scripts. |
| `config/` | Example Server configs. |
| `docker/`, `Dockerfile` | The image, and a compose file. |
| `deploy/kubernetes/` | Kustomize manifests: a one-replica StatefulSet, a small overlay, and a cluster overlay of three Nodes. |
| `docs/` | Design documents, references and ADRs. |

## Documentation

- `docs/design/architecture.md`: the components, what each one owns, and how a request flows through
  them. Start here.
- `Hybrid_Search_Engine_Storage_Document_Design_v0_3.md`: the storage design.
- `docs/design/api-layer-design.md`: the HTTP API, its contract, errors, limits and security.
- `docs/operations/configuration.md`: every configuration option, its default and when to change it.
- `docs/vector-search-primer.md`: IVF and PQ in plain terms.
- `docs/performance/performance.md`: what one Server does with 10M documents on a 16 vCPU host, measured:
  ingest, search latency and throughput, recall, deployment profiles and sizing; and a
  cluster of 4 Nodes against one.
- `docs/performance/workload-sensitivities.md`: what bounds each workload.
- `docs/performance/benchmark-msmarco-api.md`, `docs/performance/thoth-bench-options.md`, `docs/performance/droplet-baseline.md`:
  running the benchmarks.
- `docs/operations/docker.md`, `docs/operations/kubernetes.md`, `docs/operations/kubernetes-storage.md`: deployment.
- `docs/design/clustering-design.md`: the clustering design. Stages 1a and 1b (a cluster, Moves) are
  built; stage 2 (replication) is not.
- `docs/adr/`: the architecture decision records.
- `GLOSSARY.md`: the domain terms, used as defined there. `INVARIANTS.md`: the rules each
  subsystem keeps.

## Development

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

Some tests are Linux-only, for example the glibc heap trimmer's
(`thoth-engine/tests/malloc_trim.rs`). Issues are tracked with beads (`bd`), in `.beads/`.

## License

[Mozilla Public License 2.0](LICENSE.md).
