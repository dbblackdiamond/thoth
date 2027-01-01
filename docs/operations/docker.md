# thoth-server in Docker

The image holds `thoth-server`, the API Server, with the engine in the same process. It is
published as `dbblackdiamond/thoth` on Docker Hub, which is public. Each image is tagged with
the main commit it was built from, a release also with its version (`0.0.3` is `20dba8b`,
`0.0.2` is `ddee55c`, `0.0.1` is `3b1af0c`), and `latest` is the newest one. From `3b1af0c` (v0.0.1) on, an image
holds both `linux/amd64` and `linux/arm64`. Of the older tags, `1dd45be` is amd64 only and
`635b173` arm64 only.

The tags of the images up to v0.0.3 are the commits' hashes from before the repo's history was
rewritten on 2026-12-29, so they name no commit now: the release tags `v0.0.1` to `v0.0.3` do.

**Upgrading from v0.0.1 is one way.** v0.0.2, and so `latest`, converts a v0.0.1 data directory
at its first start: its `catalog-*` files give way to `raft-log` and `raft-snapshot`. v0.0.1
started on the converted directory turns healthy but finds no Collection (a search answers 404
`not_found`), though the Shards' data is still there. If you may need to go back, stop the
container and copy the data directory first (`cp -a ~/thoth/data ~/thoth/data-0.0.1` for the
bind mount below); going back means restoring that copy, not starting `0.0.1` on the converted
directory.

**Upgrading from v0.0.2 is one way too.** 0.0.3 raises the cluster level at its first start, a
single Server too, and v0.0.2 cannot read the raise: started on that data directory, it exits
(`loading the catalog: ... unknown variant RaiseLevel`). Copy the data directory first if you may
need to go back, or start 0.0.3 with `server.raise_cluster_level: manual` and raise the level
once you keep it (`docs/operations/configuration.md`, `raise_cluster_level`).

The image is built by the multi-stage `Dockerfile` at the repo root:

- `rust:1.100.0-bookworm` builds the release binary (`--locked`).
- `debian:bookworm-slim` runs it as the non-root user `thoth` (uid 10001), with `curl` for the
  health check.

## What the container expects

| Path or port | What | Default |
|---|---|---|
| `/etc/thoth/thoth-server.yaml` | the config | `docker/thoth-server.yaml`, baked in. Mount your own over it to change anything. |
| `/etc/thoth/keys/management.keys`, `document.keys` | the key files (a key per line) | none: mount them, read-only. Never bake them into an image. |
| `/var/lib/thoth/data` | the Server's data | a volume. Keep it outside the container: 29 GB at ~10M documents. |
| 8080 | the API | published with `-p` |
| 8081 | the admin port: `/livez`, `/readyz`, `/stats`, `/metrics` | published with `-p` |

- **Both ports listen on all interfaces inside the container**, because a container's own
  loopback cannot be reached from the host. Which of them the host exposes, and to whom, is
  decided by `-p`. The admin port has no key, but its routes only read. Publishing it to the
  LAN exposes operational numbers and nothing that changes data.
- **Health check:** `GET /readyz` on 8081 every 10 s, after a 60 s start period. The Server
  answers 503 until its Coordinator is open and its Replicas have read back their Replication
  WALs and caught up with their groups, 5 minutes at most for that, then 200. On a slow disk that may take longer than the start period: the container is
  listed `unhealthy` until then, which stops nothing by itself.
- **Stopping:** the Server is PID 1 and handles SIGTERM itself. It stops taking requests, lets
  the requests in flight finish, and exits 0. `docker stop` sends SIGTERM and waits 10 s by
  default; give it more with `-t` (or `stop_grace_period` in compose) for large Batches.
- **Logs:** one JSON line per request, on stdout and stderr (`docker logs`), at INFO and
  above; `-e THOTH_LOG=debug` (or `environment:` in compose) logs more
  (`docs/operations/configuration.md`, "The log level").
- **CPUs:** the engine counts the CPUs it is allowed to use, so it respects `--cpus`. It sizes
  its thread pools and its search limit from that count. With `--cpus 4`, the Server refused 8
  closed-loop search clients with 429 where the full 12-core host did not (its limit was then 4
  searches in flight; since thoth-ng-bpwv it is 8 at 4 CPUs).

## Run

Make the keys once. A key is any string on a line.

```bash
mkdir -p ~/thoth/keys ~/thoth/data
( umask 077; openssl rand -hex 32 > ~/thoth/keys/management.keys; : > ~/thoth/keys/document.keys )
```

**With your own user** (`--user`). The data and keys stay owned by you on the host, and the
keys can stay mode 600:

```bash
docker run -d --name thoth --user "$(id -u):$(id -g)" \
  -v ~/thoth/data:/var/lib/thoth/data -v ~/thoth/keys:/etc/thoth/keys:ro \
  -p 8080:8080 -p 127.0.0.1:8081:8081 \
  dbblackdiamond/thoth:latest
```

**With the image's `thoth` user** (uid 10001). Use a named volume for the data, which Docker
creates owned by `thoth`. The key files must be readable by uid 10001, e.g. `chmod 644`, or
`chown 10001` with sudo:

```bash
docker run -d --name thoth \
  -v thoth-data:/var/lib/thoth/data -v ~/thoth/keys:/etc/thoth/keys:ro \
  -p 8080:8080 -p 127.0.0.1:8081:8081 \
  dbblackdiamond/thoth:latest
```

A bind-mounted data directory owned by someone else is not writable by `thoth`, so use
`--user` for bind mounts.

**Who sees the admin port:**

- `-p 127.0.0.1:8081:8081` (above): the host only.
- `-p 8081:8081`: the LAN as well.
- Other host ports: change only the left side of `-p`, e.g. `-p 18080:8080 -p
  127.0.0.1:18081:8081`. Inside the container the Server always listens on 8080 and 8081, and
  the health check calls 8081. `-p 18081:18081` gives an empty reply.

From the host:

```bash
curl -s 127.0.0.1:8081/readyz
curl -s 127.0.0.1:8081/stats
docker inspect -f '{{.State.Health.Status}}' thoth     # healthy
```

**With compose** (`docker/compose.yaml`): the `--user` form above, plus `restart:
unless-stopped` and a 60 s stop grace. Once per host, in `docker/`, after making the keys:

```bash
cp .env.example .env          # then set THOTH_USER to what `echo "$(id -u):$(id -g)"` prints
docker compose up -d          # docker compose logs -f, docker compose down
```

`.env` (not committed) can also set `THOTH_HOME` (default `~/thoth`), `THOTH_TAG` (default
`latest`), `THOTH_CPUS` (e.g. `11` to leave plexsrv's embedding run a core; default all) and
`THOTH_ADMIN` (`0.0.0.0` publishes the admin port to the LAN; default `127.0.0.1`).
`.env.example` lists them with their defaults. Checked on
the Mac with `1dd45be`: healthy in about 8 s, `/readyz` and `/stats` answered, the API gave
200 with the key and 401 without.

## Your own config

The Server reads `/etc/thoth/thoth-server.yaml` at start (the image's copy is
`docker/thoth-server.yaml`). To change a setting, mount your own file over it.

1. Start from the image's own file:

   ```bash
   docker run --rm --entrypoint cat dbblackdiamond/thoth:latest /etc/thoth/thoth-server.yaml \
     > ~/thoth/thoth-server.yaml
   ```

2. Edit it. A field you leave out takes its default. This one sizes the engine for 8 cores
   and gives calls more time and the Server more searches at once:

   ```yaml
   engine:
     cpu:
       cores: 8                    # what the engine's indexing and searching caps derive from; default: the CPUs it sees
   server:
     data_dir: /var/lib/thoth/data
     api_bind: 0.0.0.0:8080
     admin_bind: 0.0.0.0:8081
     max_shards_per_collection: 32
     management_key_file: /etc/thoth/keys/management.keys
     document_key_file: /etc/thoth/keys/document.keys
     request_deadline: 60s         # default 30s; a call still running then is answered 504
     max_searches_in_flight: 64    # default 0: 4 x the engine's searching cores x the Nodes; one more is 429
   ```

3. Run with it: the usual command plus a third `-v`. In compose, uncomment the third volume
   of `docker/compose.yaml`, which mounts `$THOTH_HOME/thoth-server.yaml`.

   ```bash
   docker run -d --name thoth --user "$(id -u):$(id -g)" \
     -v ~/thoth/data:/var/lib/thoth/data -v ~/thoth/keys:/etc/thoth/keys:ro \
     -v ~/thoth/thoth-server.yaml:/etc/thoth/thoth-server.yaml:ro \
     -p 8080:8080 -p 127.0.0.1:8081:8081 dbblackdiamond/thoth:latest
   ```

- **Keep these as the container sees them:**
  - `data_dir` and the two key paths, which are where the `-v` mounts put them.
  - The binds on `0.0.0.0:8080` and `0.0.0.0:8081`. `-p` maps to those ports, and the
    health check calls 8081. For other ports, change the left side of `-p` instead.
- **Read at start only:** after editing the file, `docker restart thoth`.
- **A mistake stops the Server.** An unknown or misspelled field, or a value that does not
  parse, exits with code 2. `docker logs thoth` names the field, e.g. ``server: unknown field
  `request_deadlin` ``.
- **Where the fields are documented:**
  - `server:` is `ServerConfig` in `thoth-server/src/config.rs`, with a comment on each
    field.
  - `engine:` is `EngineConfig`. Every field, its default and a comment are in
    `thoth-bench/config/default.yaml`.
- **Without `--user`,** the `thoth` user must be able to read the file (`chmod 644`).

Checked on the Mac with `1dd45be`: the file above gave a healthy Server and API 200. A
misspelled field exited 2 with the message above.

## Build and publish

A published image holds `linux/amd64` and `linux/arm64`, built together from a clean checkout
of a main commit (`git archive <commit> | tar -x -C <dir>` gives one).

- **On the Mac (Apple silicon)**, with Docker Desktop's containerd image store: arm64 compiles
  natively and amd64 under emulation. For v0.0.1 that took 30 s and 72 s of compiling.

  ```bash
  TAG=<the commit, 7 characters>
  docker buildx build --platform linux/amd64,linux/arm64 --provenance=false --sbom=false \
    -t dbblackdiamond/thoth:$TAG --load .
  docker run --rm --platform linux/amd64 ...   # and linux/arm64: check each before pushing
  docker push dbblackdiamond/thoth:$TAG
  docker buildx imagetools create -t dbblackdiamond/thoth:latest dbblackdiamond/thoth:$TAG
  ```

  `--provenance=false --sbom=false` publishes the image without build-metadata attestations.
  A release adds its version to the `imagetools create` tags (`-t dbblackdiamond/thoth:0.0.1`).
  The first commit after a release's tag bumps the workspace version to the next `-dev` one
  (`0.0.3-dev` after `0.0.2`), so no later build says it is that release (clustering design 13.5).

- **On an x86 host** (everest builds natively, and it is logged in to Docker Hub), the plain
  build gives an amd64-only image:

  ```bash
  git clone -b main <bundle or checkout> thoth-ng && cd thoth-ng
  TAG=$(git rev-parse --short=7 HEAD)
  docker build -t dbblackdiamond/thoth:$TAG .
  docker image inspect -f '{{.Os}}/{{.Architecture}}' dbblackdiamond/thoth:$TAG   # linux/amd64
  docker push dbblackdiamond/thoth:$TAG
  ```

To run the other architecture's image on the Mac, add `--platform linux/amd64` to `docker run`.

`.dockerignore` sends only the workspace and `docker/`, so `target/`, `.git` and `.beads`
stay out of the build context.

## Smoke run (2026-11-24, `1dd45be`, everest)

The image built in about 70 s and is 99.9 MB, `linux/amd64`. The run used `--user`, bind
mounts and `--cpus 4`:

1. It was ready in 1 s and reported `healthy`.
2. The api workload at 100,000 documents (runbook section 4's smoke workload), through the
   published port:
   - ingest, closed loop: 18,845 docs/s;
   - recall@10: 0.985;
   - searchable 1.8 s after ingest;
   - every ingest answered 200.
3. `docker stop` gave exit code 0, with "the Server stops: requests in flight may finish" as
   the last log line. The data directory held 288 MB.
4. A restart on the same data was ready at once. `bench` was listed, and a text search
   returned its hits.
5. The `thoth` user with a named volume was ready.

The published image, pulled fresh on the Mac and run with `--platform linux/amd64`:

- `/readyz` and `/stats` answered from the host;
- the API answered 200 with the key and 401 without;
- `docker stop` exited 0.
