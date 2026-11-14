#!/usr/bin/env bash
# Prepares a fresh Ubuntu host (e.g. a DigitalOcean droplet) for baseline.sh: build deps
# (build-essential: cc for zstd-sys and the linker; pkg-config; git), sysstat (iostat), python3
# (soak-tools/), perf for the running kernel, Rust via rustup, and perf access for a non-root user.
# Run once as a user with sudo. Then: source ~/.cargo/env. baseline.sh raises the soft open-file
# limit to the hard one, which must be >= 20000. perf is optional: without it, no CPU profiles.
set -eu
sudo apt-get update
sudo apt-get install -y build-essential pkg-config git sysstat python3
sudo apt-get install -y linux-tools-common "linux-tools-$(uname -r)" ||
  echo "no linux-tools-$(uname -r) package: perf not installed, soaks run without CPU profiles"
command -v cargo >/dev/null || curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
sudo sysctl -w kernel.perf_event_paranoid=1
echo kernel.perf_event_paranoid=1 | sudo tee /etc/sysctl.d/99-perf.conf >/dev/null
echo "open-file hard limit: $(ulimit -Hn)"
