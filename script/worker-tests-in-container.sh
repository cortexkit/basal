#!/usr/bin/env bash
# Runs basal-worker's tests in a fresh Ubuntu container, so that they use that
# release's C library. Run it from the repository root as the container's root user.
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install --yes --no-install-recommends \
    build-essential ca-certificates cmake curl git pkg-config
curl --fail --silent --show-error --location https://sh.rustup.rs |
    sh -s -- -y --profile minimal --default-toolchain stable
# shellcheck disable=SC1091
. "$HOME/.cargo/env"
echo "C library: $(getconf GNU_LIBC_VERSION) on $(uname -m)"
echo "huge pages: $(cat /sys/kernel/mm/transparent_hugepage/enabled)"
rustc --version
cargo test --locked -p basal-worker
