#!/bin/sh
# Prepare the built-in flow package folders. See README.catalog-packages.md for the hashes.
set -eu
finished=0

# macOS /bin/sh can report a nounset abort as status 0 under an EXIT trap.
# shellcheck disable=SC2329
on_exit() {
    status=$?
    if [ "$status" -eq 0 ] && [ "$finished" -ne 1 ]; then
        echo 'catalog-packages.sh: stopped before finishing' >&2
        status=1
    fi
    exit "$status"
}
trap on_exit EXIT
trap 'exit 1' INT TERM

if { [ "$#" -ne 1 ] && [ "$#" -ne 3 ]; } || [ -z "$1" ]; then
    echo 'Usage: script/catalog-packages.sh <out-dir> [--package-version <flow-name>=<major.minor.patch>]' >&2
    exit 2
fi

root=$(CDPATH='' cd "$(dirname "$0")/.." && pwd -P)
cargo run --locked --manifest-path "$root/Cargo.toml" -p basal-core --example catalog-packages -- "$@"
finished=1
