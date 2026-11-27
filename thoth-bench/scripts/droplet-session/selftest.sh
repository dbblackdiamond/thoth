#!/bin/bash
# selftest.sh: the checks that need no Server, with stub systemctl/ssh/curl/journalctl and stub
# bench binaries. Linux (GNU sed, flock), as a non-root user. Prints "selftest ok".
#  - unit properties reach restart.sh's drop-in whole through session.sh's ssh quoting; a split
#    one is refused; one the cgroup did not apply fails the restart; SKIP_LIMITS drops a property;
#  - steps are resumable: a done step is skipped, a failed one is not marked and reruns;
#  - sweep.sh gets --nprobe from D's NP, ingest.sh writes the bench config;
#  - server-setup.sh's derived configs (SKIP_BUILD=1).
set -u
SD=$(cd "$(dirname "$0")" && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
fail() { echo "FAIL: $*"; exit 1; }
[ "$(id -u)" != 0 ] || fail "run as a non-root user (root mode writes /etc)"
mkdir -p "$T/bin" "$T/cg/thoth" "$T/home"
cat > "$T/bin/systemctl" <<'EOF'
#!/bin/bash
case "$*" in *"show -p ControlGroup"*) echo /thoth ;; *"show -p MainPID"*) echo $$ ;; esac
EOF
printf '#!/bin/bash\nexit 0\n' > "$T/bin/curl"; cp "$T/bin/curl" "$T/bin/journalctl"
printf '#!/bin/bash\nexec bash -c "${@: -1}"\n' > "$T/bin/ssh"   # runs the remote command line as sshd would
printf '#!/bin/bash\nmkdir -p "${@: -1}"\n' > "$T/bin/rsync"
printf '#!/bin/bash\necho "$*" >> "%s/search-load.args"\n' "$T" > "$T/bin/search-load"
printf '#!/bin/bash\necho "$*" >> "%s/thoth-bench.args"\n' "$T" > "$T/bin/thoth-bench"
chmod +x "$T"/bin/*
export PATH=$T/bin:$PATH HOME=$T/home THOTH_PREFIX=$T/p CGROUP_ROOT=$T/cg
export SESSION=$T/s SRV_SSH=stub-server BIN=$T/bin SET=$T/set KEY_FILE=$T/key REPO=${REPO:-$(cd "$SD/../../.." && pwd)}
mkdir -p "$T/p/opt/thoth/bin" "$T/p/etc/thoth/keys" "$SESSION/results"
echo test-key > "$T/p/etc/thoth/keys/management.keys"
printf '#!/bin/sh\n' > "$T/p/opt/thoth/bin/thoth-server-new"; chmod +x "$T/p/opt/thoth/bin/thoth-server-new"
echo "new 0000000" > "$T/p/opt/thoth/bin/VERSIONS"
touch "$T/p/etc/thoth/k8s-s6.yaml" "$T/p/etc/thoth/c16.yaml"
echo "80000 100000" > "$T/cg/thoth/cpu.max"; echo 8589934592 > "$T/cg/thoth/memory.max"
RUNCONF=$HOME/.config/systemd/user/thoth-server.service.d/run.conf

SESSION_SELF_TEST=1 . "$SD/session.sh"
OUT=$T/out; mkdir -p "$OUT"; LOCK=$T/lock

# Properties through ssh, one argument each.
restart new k8s-s6 d10-4s no no MemoryMax=8G CPUQuota=800% || fail "restart: $(cat "$OUT/restart.log")"
grep -qx 'CPUQuota=800%' "$RUNCONF" && grep -qx 'MemoryMax=8G' "$RUNCONF" || fail "props lost: $(cat "$RUNCONF")"
[ "$(readlink "$T/p/var/lib/thoth/data")" = d10-4s ] || fail "data link"
grep -q 'ready .*cpu.max=\[80000 100000\]' "$OUT/restart.log" || fail "ready line"
# shellcheck disable=SC2086
E4G_PROPS="MemoryMax=6G CPUQuota=400%"; restart new c16 d1 no no $E4G_PROPS || fail "E4G_PROPS split"
grep -qx 'CPUQuota=400%' "$RUNCONF" || fail "E4G_PROPS lost"
# A property split wrongly (session 2's bug) is refused, not run unlimited.
restart new c16 d1 no no "MemoryMax=8G CPUQuota=800%" && fail "a property with a space was accepted"
# A quota the cgroup did not apply fails the restart.
echo "max 100000" > "$T/cg/thoth/cpu.max"
restart new c16 d1 no no CPUQuota=800% && fail "an unapplied CPUQuota passed"
SKIP_LIMITS=CPUQuota; restart new c16 d1 no no MemoryMax=8G CPUQuota=800% || fail "SKIP_LIMITS restart"
grep -q CPUQuota=800 "$RUNCONF" && fail "SKIP_LIMITS kept CPUQuota"
grep -qx 'MemoryMax=8G' "$RUNCONF" || fail "SKIP_LIMITS dropped MemoryMax"
SKIP_LIMITS=

# Resumable steps.
ok_body() { echo ran >> "$T/ran"; }
bad_body() { return 3; }
step X-ok ok_body >/dev/null; step X-ok ok_body >/dev/null
[ "$(wc -l < "$T/ran")" = 1 ] || fail "a done step ran again"
grep -q 'X-ok skipped: done' "$SESSION/session.log" || fail "no skip line"
step X-bad bad_body >/dev/null
[ -e "$R/X-bad/done" ] && fail "a failed step was marked done"
grep -q 'X-bad exit=3' "$SESSION/session.log" || fail "no exit line"

# D's nprobe reaches search-load; ingest.sh's config.
WARM=1 DUR=1; export PAUSE=0
NP=64 step D-np64-4s sweep_step c16 d10-4s no vector 100 >/dev/null
grep -q -- '--mode vector .*--users 100 .*--nprobe 64' "$T/search-load.args" || fail "nprobe: $(cat "$T/search-load.args")"
[ -e "$R/D-np64-4s/done" ] && [ -e "$R/D-np64-4s/client/phases" ] || fail "sweep step"
bash "$SD/ingest.sh" "$T/ing" 4 9966682 32,64 60 || fail "ingest.sh"
grep -qx 'docs: 9966682' "$T/ing/bench.yaml" && grep -qx 'recall_nprobes: \[32,64\]' "$T/ing/bench.yaml" \
  && grep -q 'closed: { clients: 8, duration: 60s }' "$T/ing/bench.yaml" || fail "bench.yaml"
bash "$SD/sweep.sh" "$T/sw" nope 1 1 5 2>/dev/null && fail "a bad mode was accepted"

# server-setup.sh's configs.
SKIP_BUILD=1 bash "$SD/server-setup.sh" > /dev/null || fail "server-setup.sh"
E=$T/p/etc/thoth
grep -q "^    cores: 8 " "$E/c16-cores8.yaml" && grep -q "max_searching_cores: 6 " "$E/c16-cores8.yaml" || fail cores8
grep -q "max_searching_cores: 3 " "$E/c16-cores4.yaml" || fail cores4
grep -q "max_indexing_cores: 12 " "$E/c16-idx12.yaml" || fail idx12
grep -A2 '^engine:$' "$E/k8s-s6.yaml" | grep -q '^    max_searching_cores: 6$' || fail k8s-s6
grep -A1 '^  memory:$' "$E/k8s-s6-bc64.yaml" | grep -q '^    block_cache_bytes: 64Mi$' || fail bc64
grep -q "data_dir: $T/p/var/lib/thoth/data" "$E/4g.yaml" && grep -q 'api_bind: 127.0.0.1:8080' "$E/4g.yaml" || fail "paths"
echo "selftest ok"
