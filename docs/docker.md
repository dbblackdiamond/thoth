# thoth-server in Docker

The image holds `thoth-server`, the API Server, with the engine in the same process. It is
published as `dbblackdiamond/thoth` on Docker Hub, which is public. Each image is tagged with
the main commit it was built from, and `latest` is the newest one. The image is `linux/amd64`
only.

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
  answers 503 `{"starting":true}` until its Coordinator is open, then 200.
- **Stopping:** the Server is PID 1 and handles SIGTERM itself. It stops taking requests, lets
  the requests in flight finish, and exits 0. `docker stop` sends SIGTERM and waits 10 s by
  default; give it more with `-t` (or `stop_grace_period` in compose) for large Batches.
- **Logs:** one JSON line per request, on stdout and stderr (`docker logs`).
- **CPUs:** the engine counts the CPUs it is allowed to use, so it respects `--cpus`. It sizes
  its thread pools and its search limit from that count. With `--cpus 4`, the Server refused 8
  closed-loop search clients with 429 where the full 12-core host did not.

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

**Your own config.** Copy `docker/thoth-server.yaml`, change it, and mount it over the
default (in compose, uncomment the third volume):

```bash
docker run ... -v ~/thoth/thoth-server.yaml:/etc/thoth/thoth-server.yaml:ro dbblackdiamond/thoth:latest
```

Keep `data_dir` and the key paths as the container sees them, and the binds on `0.0.0.0`.
`engine:` takes `EngineConfig` (defaults in `thoth-bench/config/default.yaml`).

## Build and publish

The image is `linux/amd64`, the hosts' architecture.

- **On an x86 host** (everest builds natively, and it is logged in to Docker Hub):

  ```bash
  git clone -b main <bundle or checkout> thoth-ng && cd thoth-ng
  TAG=$(git rev-parse --short=7 HEAD)
  docker build -t dbblackdiamond/thoth:$TAG .
  docker image inspect -f '{{.Os}}/{{.Architecture}}' dbblackdiamond/thoth:$TAG   # linux/amd64
  docker tag dbblackdiamond/thoth:$TAG dbblackdiamond/thoth:latest
  docker push dbblackdiamond/thoth:$TAG && docker push dbblackdiamond/thoth:latest
  ```

- **On the Mac (Apple silicon):** force the platform, or the image comes out `linux/arm64`.
  The x86 compile then runs under emulation, much slower than on everest:

  ```bash
  docker buildx build --platform linux/amd64 -t dbblackdiamond/thoth:$TAG .
  ```

  To run an amd64 image on the Mac, add `--platform linux/amd64` to `docker run`.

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
