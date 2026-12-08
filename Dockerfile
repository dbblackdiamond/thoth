# thoth-server, the API Server with its engine in the same process (thoth-ng-dfvs). From the repo
# root: docker build -t thoth . Running it (config, keys, data, ports): docs/operations/docker.md.
FROM rust:1.100.0-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p thoth-server

FROM debian:bookworm-slim
# curl for the health check. The thoth user owns the data directory a named volume starts from.
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --home-dir /var/lib/thoth thoth \
 && mkdir -p /var/lib/thoth/data /etc/thoth/keys \
 && chown -R thoth:thoth /var/lib/thoth
COPY --from=build /src/target/release/thoth-server /usr/local/bin/thoth-server
COPY docker/thoth-server.yaml /etc/thoth/thoth-server.yaml
USER thoth
# The API, and the admin port (/livez, /readyz, /stats, /metrics: read-only, no key).
EXPOSE 8080 8081
VOLUME /var/lib/thoth/data
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s \
  CMD curl -sf http://127.0.0.1:8081/readyz > /dev/null || exit 1
# The Server is PID 1 and handles SIGTERM itself: it stops taking requests, lets those in
# flight finish and exits 0.
ENTRYPOINT ["thoth-server"]
CMD ["/etc/thoth/thoth-server.yaml"]
