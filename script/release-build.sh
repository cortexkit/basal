#!/usr/bin/env bash
# Build basal's binaries with their provenance stamped in.
# Both executables must identify the same clean source revision. A package
# version alone cannot distinguish builds made from different commits.
set -euo pipefail

cd "$(dirname "$0")/.."

say() { printf '%s\n' "$*"; }
die() { printf 'release-build.sh: %s\n' "$*" >&2; exit 1; }
# shellcheck source=script/check-release-binaries.sh
. ./script/check-release-binaries.sh

REV="$(git rev-parse HEAD)"
[[ "$REV" == "${RELEASE_REVISION:-$REV}" ]] || die "expected $RELEASE_REVISION, checked out $REV"

# Refuse a dirty tree rather than claim that its bytes were built from HEAD.
dirty=$(git status --porcelain --untracked-files=all)
if [ -n "$dirty" ]; then
  echo "refusing to stamp a dirty tree: the built bytes would not match $REV" >&2
  echo "commit or stash first, or use a plain cargo build for a dev binary" >&2
  exit 1
fi

build=(build --locked --release)
release_dir=target/release
case "${1:-}" in
  '') ;;
  x86_64-unknown-linux-gnu|aarch64-unknown-linux-gnu)
    # aws-lc-sys builds C code. Link it and the Rust code against glibc 2.28
    # rather than the runner's newer glibc so older Linux hosts can run both binaries.
    build=(zigbuild --locked --release --target "$1.2.28")
    release_dir="target/$1/release"
    ;;
  *) die "unsupported Linux release target: $1" ;;
esac

# Keep build-machine folder names out of panic locations and C metadata. Remapped
# Rust paths stay useful in backtraces (/cargo/registry/src/.../tokio-.../src/...).
# CARGO_ENCODED_RUSTFLAGS separates arguments with \x1f and replaces both
# RUSTFLAGS and target rustflags from .cargo/config.toml, so fold existing flags
# in first and keep Windows' static CRT flag explicitly below. CFLAGS/CXXFLAGS are
# appended to, not replaced, by the cc crate.
unit_separator=$(printf '\037')
tab=$(printf '\t')
encoded_rustflags="${CARGO_ENCODED_RUSTFLAGS:-}"
if [ -z "$encoded_rustflags" ] && [ -n "${RUSTFLAGS:-}" ]; then
  encoded_rustflags=""
  # Intentional word splitting: RUSTFLAGS holds space-separated flags. Disable
  # globbing so a * in a flag is not expanded against checkout files.
  set -f
  # shellcheck disable=SC2086
  for flag in $RUSTFLAGS; do
    if [ -n "$encoded_rustflags" ]; then
      encoded_rustflags="$encoded_rustflags$unit_separator$flag"
    else
      encoded_rustflags="$flag"
    fi
  done
  set +f
fi

append_encoded_rustflag() {
  if [ -n "$encoded_rustflags" ]; then
    encoded_rustflags="$encoded_rustflags$unit_separator$1"
  else
    encoded_rustflags="$1"
  fi
}

strip_trailing_slashes() {
  local value="$1"
  while [ "$value" != "/" ] && [ "${value%/}" != "$value" ]; do
    value="${value%/}"
  done
  printf '%s' "$value"
}

# Each mapping line is <folder><TAB><name>. Keep Cargo's folder even when it does
# not exist yet (a fresh runner creates it on the first download), plus its
# symlink-resolved spelling when the folder exists.
mappings=""
add_mapping() {
  local folder name resolved
  folder=$(strip_trailing_slashes "$1")
  name="$2"
  mappings="$mappings$folder$tab$name
"
  if [ -d "$folder" ]; then
    resolved=$(cd "$folder" 2>/dev/null && pwd -P) || resolved=""
    if [ -n "$resolved" ]; then
      resolved=$(strip_trailing_slashes "$resolved")
      if [ "$resolved" != "$folder" ]; then
        mappings="$mappings$resolved$tab$name
"
      fi
    fi
  fi
}

add_mapping "$(pwd -P)" /basal
add_mapping "${CARGO_HOME:-${HOME:?HOME or CARGO_HOME is required}/.cargo}" /cargo
add_mapping "$(rustc --print sysroot | tr -d '\r')/lib/rustlib/src/rust/library" /rust/library
# Build servers can place Cargo's build directory outside both the checkout and
# Cargo home. Build scripts copy C sources into that directory (for QuickJS, for
# example), and C compilers record those paths in __FILE__ strings. Cargo expands
# placeholders such as {workspace-path-hash} in CARGO_BUILD_BUILD_DIR itself, so
# remap the prefix before the first '{'. GitHub's release runners leave
# CARGO_BUILD_BUILD_DIR unset and use the three rules above.
if [ -n "${CARGO_BUILD_BUILD_DIR:-}" ]; then
  build_dir_prefix="${CARGO_BUILD_BUILD_DIR%%\{*}"
  add_mapping "$build_dir_prefix" /target
fi

new_cflags="${CFLAGS:-}"
new_cxxflags="${CXXFLAGS:-}"
append_c_flag() {
  new_cflags="${new_cflags:+$new_cflags }$1"
  new_cxxflags="${new_cxxflags:+$new_cxxflags }$1"
}

case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*)
    # MSVC and cargo can both spell Windows paths with forward or backslashes.
    # cl.exe uses /pathmap where gcc and clang use -ffile-prefix-map.
    while IFS="$tab" read -r folder name; do
      [ -n "$folder" ] || continue
      forward=$(cygpath -am "$folder" | tr -d '\r')
      forward=$(strip_trailing_slashes "$forward")
      backward="${forward//\//\\}"
      append_encoded_rustflag "--remap-path-prefix=$forward=$name"
      append_encoded_rustflag "--remap-path-prefix=$backward=$name"
      append_c_flag "/pathmap:$forward=$name"
      append_c_flag "/pathmap:$backward=$name"
    done <<< "$mappings"
    # Encoded flags replace target rustflags from .cargo/config.toml, which
    # sets static CRT for the MSVC targets.
    append_encoded_rustflag "-C"
    append_encoded_rustflag "target-feature=+crt-static"
    # Stop MSYS from rewriting these values as POSIX paths before cargo sees them.
    export MSYS2_ENV_CONV_EXCL="${MSYS2_ENV_CONV_EXCL:+$MSYS2_ENV_CONV_EXCL;}CARGO_ENCODED_RUSTFLAGS;CFLAGS;CXXFLAGS"
    ;;
  *)
    while IFS="$tab" read -r folder name; do
      [ -n "$folder" ] || continue
      append_encoded_rustflag "--remap-path-prefix=$folder=$name"
      append_c_flag "-ffile-prefix-map=$folder=$name"
    done <<< "$mappings"
    ;;
esac
export CARGO_ENCODED_RUSTFLAGS="$encoded_rustflags"
export CFLAGS="$new_cflags"
export CXXFLAGS="$new_cxxflags"

echo "building at $REV"
CK_BUILD_GIT_SHA="$REV" CK_BUILD_GIT_DIRTY=false CARGO_TARGET_DIR=target cargo "${build[@]}" \
  -p basal-module --bin ck-basal -p basal-worker --bin ck-basal-worker

after_rev=$(git rev-parse HEAD)
dirty=$(git status --porcelain --untracked-files=all)
if [[ "$after_rev" != "$REV" || -n "$dirty" ]]; then
  echo "refusing to report provenance: the checkout changed during the build (expected clean $REV; HEAD is $after_rev)" >&2
  exit 1
fi

check_release_binaries "$release_dir"

echo
# Reserve ck- process names for installed programs. Probing under a ckdev-
# alias distinguishes the probe while running exactly the bytes just built.
probe_dir="$(mktemp -d)"
# macOS /bin/bash 3.2 exits 0 when `set -eu` stops the script on an unbound
# variable while an EXIT trap is set, so an aborted build would look like a
# finished one. The trap keeps any failure status, and turns a 0 into 1 unless
# the script reached its last line and set `finished=1`.
finished=0
on_exit() {
  local rc=$?
  rm -rf "$probe_dir" || true
  if [ "$rc" -eq 0 ] && [ "$finished" -ne 1 ]; then
    echo "release-build.sh: stopped before its last step; treating this run as failed" >&2
    rc=1
  fi
  exit "$rc"
}
trap on_exit EXIT
revision_pattern='\(([0-9a-f]{40})\)'
suffix=""
case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*) suffix=.exe ;;
esac
paths=()
for bin in ck-basal ck-basal-worker; do
  built="$release_dir/$bin$suffix"
  paths+=("$built")
  link="$probe_dir/ckdev-${bin#ck-}$suffix"
  ln "$built" "$link" 2>/dev/null || cp "$built" "$link"
  if ! version=$("$link" --version); then
    echo "release-build.sh: $bin version probe failed" >&2
    exit 1
  fi
  if [[ ! "$version" =~ $revision_pattern || "${BASH_REMATCH[1]}" != "$REV" ]]; then
    echo "release-build.sh: $bin does not report revision $REV: ${version:-<no version output>}" >&2
    exit 1
  fi
  printf '%-12s %s\n' "$bin" "$version"
done

echo
echo "sha256:"
# `shasum` is available on macOS; the other runners also have `sha256sum`.
if command -v shasum >/dev/null 2>&1; then
  shasum -a 256 "${paths[@]}" \
    | sed "s|$release_dir/||"
elif command -v sha256sum >/dev/null 2>&1; then
  sha256sum "${paths[@]}" \
    | sed "s|$release_dir/||"
else
  # Refuse rather than print nothing: a provenance block that silently omits
  # the hashes is worse than a failure, because the omission is invisible in
  # the output someone copies.
  echo "no sha256 tool found (looked for shasum, sha256sum)" >&2
  exit 1
fi
finished=1
