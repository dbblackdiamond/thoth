#!/usr/bin/env bash
# Prepares a fresh Ubuntu host (e.g. a DigitalOcean droplet) for baseline.sh: build deps
# (build-essential: cc for zstd-sys and the linker; pkg-config; git), sysstat (iostat), python3
# (soak-tools/), perf for the running kernel, Rust via rustup, and perf access for a non-root user.
# Run once as a user with sudo. Then: source ~/.cargo/env, and raise the open-file limit before
# baseline.sh (ulimit -n "$(ulimit -Hn)"; the hard limit must be >= 20000).
set -eu
sudo apt-get update
sudo apt-get install -y build-essential pkg-config git sysstat python3 \
  linux-tools-common linux-tools-generic "linux-tools-$(uname -r)"
command -v cargo >/dev/null || curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
sudo sysctl -w kernel.perf_event_paranoid=1
echo "open-file hard limit: $(ulimit -Hn)"
