#!/bin/bash
# server-setup.sh: on the Server host, after baseline-setup.sh. Builds thoth-server at this
# checkout's HEAD (new) and at $BASE_COMMIT (base, session 2's binary), installs both, the
# engine configs the blocks use, keys (kept if present), the thoth-server unit and, as root, the
# firewall. Rerunnable. Without root it installs under ~/thoth-session for the user's systemd.
set -euo pipefail
SD=$(cd "$(dirname "$0")" && pwd)
. "$SD/common.sh"
REPO=${REPO:-$(git -C "$SD" rev-parse --show-toplevel)}
BASE_COMMIT=${BASE_COMMIT:-05b6c88}
BASE_TREE=${BASE_TREE:-$HOME/thoth-base}

# Binaries (SKIP_BUILD=1: configs and unit only)
if [ "${SKIP_BUILD:-0}" != 1 ]; then
  if [ -f "$HOME/.cargo/env" ]; then . "$HOME/.cargo/env"; fi
  (cd "$REPO" && cargo build --release -p thoth-server)
  [ -d "$BASE_TREE" ] || git -C "$REPO" worktree add --detach "$BASE_TREE" "$BASE_COMMIT"
  (cd "$BASE_TREE" && cargo build --release -p thoth-server)
  mkdir -p "$BIN_DIR"
  install -m 0755 "$REPO/target/release/thoth-server" "$BIN_DIR/thoth-server-new"
  install -m 0755 "$BASE_TREE/target/release/thoth-server" "$BIN_DIR/thoth-server-base"
  { echo "new $(git -C "$REPO" rev-parse HEAD)$(git -C "$REPO" status --porcelain -uno | grep -q . && echo ' (dirty)')"
    echo "base $(git -C "$BASE_TREE" rev-parse HEAD)"; } > "$BIN_DIR/VERSIONS"
fi

# Dirs and keys
if [ -z "$P" ]; then
  id thoth >/dev/null 2>&1 || useradd --system --home-dir /var/lib/thoth --shell /usr/sbin/nologin thoth
  install -d -o thoth -g thoth -m 0750 "$VAR"
  install -d -m 0755 "$ETC"; install -d -o root -g thoth -m 0750 "$ETC/keys"
else
  mkdir -p "$VAR" "$ETC/keys" "$UNIT_DIR"
fi
if [ ! -s "$ETC/keys/management.keys" ]; then
  (umask 027; openssl rand -hex 32 > "$ETC/keys/management.keys"; : > "$ETC/keys/document.keys")
fi
if [ -z "$P" ]; then chgrp thoth "$ETC"/keys/*.keys; chmod 0440 "$ETC"/keys/*.keys; fi

# Configs. Each comes from a shipped file; a variant is one or more sed expressions, each of
# which must change the file (so a drifted source fails here, not as a wrong arm mid-session).
# Without root: paths under $P, and the binds on loopback (the dry run is one host).
rewrite() {
  if [ -z "$P" ]; then cat "$1"; else
    sed -e "s#/var/lib/thoth#$VAR#; s#/etc/thoth#$ETC#; s#0\.0\.0\.0:#127.0.0.1:#" "$1"; fi
}
variant() { # name source-name sed-expression...
  local f=$ETC/$1.yaml e; cp "$ETC/$2.yaml" "$f"; shift 2
  for e in "$@"; do
    sed -e "$e" "$f" > "$f.new"
    if cmp -s "$f" "$f.new"; then echo "config $(basename "$f"): '$e' changed nothing" >&2; exit 1; fi
    mv "$f.new" "$f"
  done
}
rewrite "$REPO/config/thoth-server-16g.yaml" > "$ETC/c16.yaml"          # max_indexing_cores 4, max_searching_cores 12
rewrite "$REPO/config/thoth-server-4g.yaml" > "$ETC/4g.yaml"
rewrite "$REPO/deploy/kubernetes/base/thoth-server.yaml" > "$ETC/k8s.yaml"
for k in 0 8 12; do variant "c16-idx$k" c16 "s/max_indexing_cores: 4 /max_indexing_cores: $k /"; done
# Block F: cpu.cores N with searching cores at c16's share (12 of 16, 3/4); indexing and rerank
# readers derive from cores (docs/configuration.md section 9).
for n in 4 8; do
  variant "c16-cores$n" c16 "s/^    cores: 0 /    cores: $n /" "s/max_searching_cores: 12 /max_searching_cores: $((n * 3 / 4)) /"
done
variant c16-cores16 c16 "s/^    cores: 0 /    cores: 16 /"   # c16's 12 searching cores are 3/4 of 16 already
# The Kubernetes base with max_searching_cores 6 for its 8 CPUs, as session 2 ran it (thoth-ng-exxg.3);
# then the same with the block cache cut to 64Mi (thoth-ng-qdob).
variant k8s-s6 k8s 's/^engine:$/engine:\n  cpu:\n    max_searching_cores: 6/'
variant k8s-s6-bc64 k8s-s6 's/^  memory:$/  memory:\n    block_cache_bytes: 64Mi/'
chmod 0644 "$ETC"/*.yaml

# The unit; restart.sh's drop-in sets ExecStart, limits and env per run.
{
  echo "[Unit]"; echo "Description=thoth-server (droplet session)"; echo "After=network-online.target"
  echo "[Service]"
  if [ -z "$P" ]; then echo "User=thoth"; echo "Group=thoth"; fi
  echo "ExecStart=$BIN_DIR/thoth-server-new $ETC/c16.yaml"
  echo "LimitNOFILE=65536"; echo "TimeoutStopSec=90"
} > "$UNIT_DIR/thoth-server.service"
"${SC[@]}" daemon-reload

# Firewall (root): ssh, and the API from the VPC only. The admin port stays unreachable: the
# samplers poll it on this host.
if [ -z "$P" ] && command -v ufw >/dev/null; then
  ufw allow OpenSSH >/dev/null
  ufw allow from 10.0.0.0/8 to any port 8080 proto tcp >/dev/null
  ufw --force enable >/dev/null
fi
cat "$BIN_DIR/VERSIONS" 2>/dev/null || true
ls "$ETC"
