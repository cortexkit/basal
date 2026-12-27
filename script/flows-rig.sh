#!/bin/sh
# flows-rig.sh: build, place and run basal's isolated test rig, ckdev-flows, on macOS.
#
# The rig is a private subc daemon with its own port and XDG homes under the
# default root ~/Work/Projects/CortexKit-scratch/ckdev-flows (override with
# BASAL_RIG_ROOT), and its own ckdev-* binaries, each built here from a named
# revision. It runs the credentials vault, the isolated NATS/ck-bus message plane,
# Fusiform, entorhinal, cingulate, prefrontal, ck-basal and rig-only Broca, routing,
# repository, callosum and run-scope fixtures.
# It never reads, writes or starts anything belonging to the production daemon
# or another rig.
#
# Usage:
#   script/flows-rig.sh build [--prefrontal-rev <rev>] [--subc-rev <rev>]
#                             [--credentials-rev <rev>]
#                             [--commons-rev <rev>] [--entorhinal-rev <rev>]
#                             [--fusiform-rev <rev>] [--cingulate-rev <rev>]
#                             [--sibling-lock <repo>]... [--dry-run]
#   script/flows-rig.sh copy-stage <stage dir> [--dry-run]
#   script/flows-rig.sh place    [--from-stage <dir>] [--dry-run]
#   script/flows-rig.sh config   [--dry-run]
#   script/flows-rig.sh start    [--dry-run]
#   script/flows-rig.sh status   [--dry-run]
#   script/flows-rig.sh stop     [--dry-run]
#   script/flows-rig.sh manifest [--dry-run]
#   script/flows-rig.sh credential --key-file <path> [--dry-run]
#   script/flows-rig.sh test     [--packages | --ongoing-agent <id>] [--dry-run]
#
# --dry-run prints every command the subcommand would run and every file it
# would write, with the file's content, and changes nothing.
#
# Subcommands:
#   build     clone each repository at the named revision and build it.
#             prefrontal defaults to 167cb3be4a (operator hire and runner scopes);
#             subconscious defaults to 22ef7ec20 (ck-bus and the supervised NATS engine);
#             cingulate defaults to b1a711de (consent/v1 with card presence and no-answer),
#             and other repositories default to HEAD. basal is always built from this checkout's
#             HEAD, without uncommitted changes. The source checkouts are
#             only read. A build that changes a tracked file fails, except
#             that --sibling-lock <repo> lets that repository's Cargo.lock
#             change the versions of path dependencies on a sibling clone
#             (claustrum builds against ../subconscious by path); the
#             manifest then records its cargo_lock as sibling-refreshed.
#   place     apply macOS code signatures by script/signing.sh under a ckdev-*
#             identifier (basal keeps its production identifiers) and place each binary
#             in bin/. The rig's ck-basal is built
#             with the rig-kill-hook feature, which the contract suite's
#             crash case needs.
#   config    write subc.jsonc, bootstrap the key-file vault and temporarily
#             start a bus-free daemon to create the rig's three bus roots and
#             grants, then write the final bus config and grant Broca's read of
#             apikey:openai. No production config is copied.
#   credential ingest the isolated API key with provider_ids: ["openai"],
#             delete the input file after deposit and confirm exactly one active
#             provider credential beside the three active rig bus roots.
#             The operator saves it at $RIG_HOME/.secrets/openai.key.
#   start, status, stop
#             run, inspect (pids, identifiers, open stores) and stop the
#             daemon. status fails if any open store lies outside the rig.
#   manifest  write results/<timestamp>/stack.json: every repository's
#             commit and each binary's sha256 and signing identifier.
#   test      require a stopped rig, start its scripted test daemon and run the live
#             contract suite (basal-rig-contract) against the real
#             prefrontal, with contract.json and contract.log beside
#             the manifest. It fails if any check failed.
#             --packages runs only setup, the package group and its cleanup;
#             the report marks the other groups as not run, not as a full pass.
#             --ongoing-agent <id> selects just the watch without an end date.
#             Give the agent ID of an existing test assistant in the rig. The
#             scripted operator starts and ends the watch without a new hire.
#             Full runs include codemode, using a real core-owned agent scope and a
#             rig-only agent-run-scopes/v1 probe. It checks identity, catalog,
#             console output, return value, CPU exhaustion and scope closure.
#             The ungranted-worker case is reported as not run: registering a
#             real worker needs a core task, which this rig does not launch.
#             It does not test AFT's allow/ask/deny round trip;
#             that needs AFT itself to declare agent-run-scopes/v1.
#             Package recovery waits for the stored generation to advance once
#             and its version to be confirmed. Further-pass call-count checks
#             are not run: no completed-pass or received-ensure counter exists.
#
# copy-stage <dir> copies the stage's binaries, SHA-256 sidecars, card.md and
# revision into stages/<stage-name>/ so a worker can use the copy without
# reading production staging. The head runs this before handing the path to a
# worker. place --from-stage <dir> places ck-basal and ck-basal-worker from a
# stage directory script/stage.sh wrote, byte for byte and under their
# production identifiers, instead of the rig's own build of them; every other
# binary is the rig's build. The stage must be of the commit the rig built basal at.
# The rig's own ck-basal has a one-shot kill switch for the crash case.
# A staged build lacks the switch, so test reports that case as not run;
# a plain place puts the rig's build back.
#
# What the rig isolates:
#   - Everything lives under $RIG: src/ (one clone per repository at the
#     commit built), build/ (cargo output and the build record), bin/ (the
#     placed, signed binaries), config/, data/, runtime/ (the rig's XDG
#     homes), home/ (HOME and working directory of every rig process), logs/,
#     results/<timestamp>/ and stages/.
#   - The daemon listens on port 8791; production's listens on 8757. The NATS
#     client and monitoring listeners use only 127.0.0.1:8792 and :8793.
#     config and start refuse if any of the three ports is taken.
#   - Every rig process starts from an empty environment: the login name,
#     HOME set to home/, the rig's XDG homes, SUBC_CONNECTION_FILE naming the
#     rig's connection file, and a PATH with every CortexKit directory
#     removed, so no production variable or file under the real home
#     reaches a rig module.
#   - The rig root must resolve outside ~/.local/share/cortexkit/ and macOS
#     external volumes (/Volumes/).
#     Every rig path is also refused if its written or resolved form reaches
#     the production CortexKit store.
#   - The vault starts empty with its own key file, so the macOS keychain is
#     never touched. Every auth command names the rig data, key and connection
#     paths explicitly. Fusiform's store and HTTPS catalog polling are isolated
#     too; no production auth-methods.json is ever copied into the rig.
#
# Model cases need core's agent-owned flow scope registration at approval:
# prefrontal 73c66ff1f or later, plus a basal build that opens scoped Broca
# routes. The scope checks require Broca's flow_scope_required enforcement;
# every refusal is checked, never assumed. Any scope_owner_mismatch must not
# be bypassed.
# Flow install and package cards use Cingulate's consent/v1 API. Flow cards
# are matched to Basal's durable install intent before the operator answers.
# The pin serves presence-required install and package cards. Revision
# overrides used for a rehearsal must serve those cards too.
#   script/flows-rig.sh build --prefrontal-rev 167cb3be4abd96a3417f6905755dc265e40b0ce5 --subc-rev 22ef7ec20620073b8118971508b42c4d3d07460e --cingulate-rev b1a711dedd8f74777aafbf2840bfbd79464aaab5 --sibling-lock claustrum
set -eu
rig_finished=0

ROOT=$(cd "$(dirname "$0")/.." && pwd -P)
# The signing policy stage.sh signs production binaries with.
# shellcheck source=script/signing.sh
. "$ROOT/script/signing.sh"
WORKSPACE=${CORTEXKIT_WORKSPACE:-$HOME/Work/Projects/CortexKit}
CK_SHARE="$HOME/.local/share/cortexkit"
CK_CONFIG="$HOME/.config/cortexkit"
RIG=${BASAL_RIG_ROOT:-$HOME/Work/Projects/CortexKit-scratch/ckdev-flows}

BIN="$RIG/bin"
SRC="$RIG/src"
TARGETS="$RIG/build/target"
STACK="$RIG/build/stack.tsv"
# Where the placed ck-basal and ck-basal-worker came from: the rig's build
# (with the kill switch) or a stage. `place` writes it; `test`, `status` and
# the manifest read it.
BASAL_SOURCE="$RIG/build/basal-source.tsv"
LOGS="$RIG/logs"
RESULTS="$RIG/results"
STAGES="$RIG/stages"
CONFIG_HOME="$RIG/config"
DATA_HOME="$RIG/data"
RUNTIME_DIR="$RIG/runtime"
# HOME for every rig process. A module that falls back to $HOME for any path
# (OpenCode's auth.json, a ~/.config file, a dot-directory) then lands inside
# the rig instead of reaching the user's real files.
RIG_HOME="$RIG/home"
CONN="$RUNTIME_DIR/subc-connection.json"
PIDFILE="$RUNTIME_DIR/ckdev-subc.pid"
SUBC_CONFIG="$CONFIG_HOME/cortexkit/subc.jsonc"
CONFIG_STORE="$CONFIG_HOME/subc-store"
OPERATOR_SCRIPT="$RUNTIME_DIR/operator-script"
DRIVER_TOKEN="$RUNTIME_DIR/basal-driver-token"
# The vault's data directory is where the daemon's storage convention puts
# module `claustrum`. Its master key must live outside that directory (the
# vault refuses a key beside its own store), so it sits in the config home.
VAULT_DIR="$DATA_HOME/cortexkit/claustrum"
VAULT_KEY="$CONFIG_HOME/claustrum/master.key"
# The stores the contract suite reads (read-only), and the file whose content
# names the runtime boundary at which the rig build of ck-basal kills itself
# once (crates/basal-module/src/rig_kill.rs); the suite writes it.
CORE_STORE="$DATA_HOME/cortexkit/prefrontal/store.db"
BASAL_STORE="$DATA_HOME/cortexkit/basal/store.db"
MACHINE_ID="$DATA_HOME/cortexkit/machine-id"
KILL_FILE="$RUNTIME_DIR/basal-kill-at"
# The pinned ck-bus renders this trust and JetStream directory. Its client and
# monitoring listeners are separate from both production and the rig daemon.
NATS_DIR="$DATA_HOME/cortexkit/nats-server"
NATS_CONF="$NATS_DIR/server.conf"
NATS_OPERATOR="$NATS_DIR/operator.jwt"
NATS_SYSTEM_ACCOUNT="$NATS_DIR/system_account"
NATS_CEREMONY="$NATS_DIR/ceremony"
NATS_RESOLVER="$NATS_DIR/jwt"
NATS_JETSTREAM="$NATS_DIR/js"
NATS_PORT=8792
NATS_MONITOR_PORT=8793
# The contract suite: a client of the rig, not a module, so it is run from
# the build output rather than placed in bin/.
CONTRACT="$TARGETS/basal/release/basal-rig-contract"
# Where the contract suite's projects live: one git repository per run, which
# the rig creates under its own home and registers in its entorhinal (see
# ensure_project).
PROJECTS="$RIG_HOME/projects"
# Clear of production's daemon (8757), its NATS listeners (14222 and 18222),
# and of the older isolation rig under ckdev-rig/ (8799, plus 8377 and 8378).
PORT=8791

DRY=0

say() { printf '%s\n' "$*"; }
die() { printf 'flows-rig: %s\n' "$*" >&2; exit 1; }

# macOS /bin/sh can report a nounset abort as status 0 under an EXIT trap.
# Cleanup must still run, but only a finished command may report success.
# shellcheck disable=SC2329
on_rig_exit() {
  rig_exit_status=$?
  "$@"
  if [ "$rig_finished" != 1 ] && [ "$rig_exit_status" = 0 ]; then
    echo 'FAIL flows-rig stopped before finishing' >&2
    exit 1
  fi
  exit "$rig_exit_status"
}

# shellcheck disable=SC2329
cleanup_rig_test() {
  if [ "${token_created:-0}" = 1 ]; then
    rm -f "$KILL_FILE" "$DRIVER_TOKEN"
  fi
  if [ "${started:-0}" = 1 ]; then
    cmd_stop
  fi
}

usage() {
  awk '/^# Usage:/ { on = 1 } /^set -eu/ { exit } on' "$0" | sed 's/^# \{0,1\}//' >&2
  exit 2
}

# ---------------------------------------------------------------- guards

# The physical form of a path, following symlinks in every existing parent,
# so a symlink inside the rig cannot point a write at production.
physical() {
  # Resolve even a dangling final link: a later write could create its target.
  # Python also follows chains and refuses loops instead of silently walking
  # back to a lexical parent as the shell's -e test does for a dangling link.
  python3 -c 'from pathlib import Path; import sys; print(Path(sys.argv[1]).resolve())' "$1" \
    || die "cannot resolve $1"
}

# Refuse any path under ~/.local/share/cortexkit/, both as written and after
# resolving symlinks. The rig root is checked separately and is never exempt.
guard_path() {
  resolved=$(physical "$1") || exit 1
  for form in "$1" "$resolved"; do
    case "$form" in
      "$CK_SHARE" | "$CK_SHARE"/* | "$CK_SHARE_PHYSICAL" | "$CK_SHARE_PHYSICAL"/*)
        die "refusing: $1 resolves to $form under $CK_SHARE (outside the rig)" ;;
    esac
  done
}

guard_all_paths() {
  case "$RIG" in
    /*) ;;
    *) die "refusing: BASAL_RIG_ROOT must be an absolute path: $RIG" ;;
  esac
  CK_SHARE_PHYSICAL=$(physical "$CK_SHARE")
  RIG_PHYSICAL=$(physical "$RIG")
  for root_form in "$RIG" "$RIG_PHYSICAL"; do
    case "$root_form" in
      "$CK_SHARE"|"$CK_SHARE"/*|"$CK_SHARE_PHYSICAL"|"$CK_SHARE_PHYSICAL"/*)
        die "refusing: the rig root $RIG resolves under production store $CK_SHARE" ;;
      /Volumes|/Volumes/*)
        die "refusing: the rig root $RIG resolves under /Volumes; macOS external volumes are not supported" ;;
    esac
  done
  for path in "$BIN" "$SRC" "$TARGETS" "$STACK" "$BASAL_SOURCE" "$LOGS" "$RESULTS" "$STAGES" \
      "$CONFIG_HOME" "$CONFIG_STORE" "$DATA_HOME" "$RUNTIME_DIR" "$CONN" "$PIDFILE" \
      "$SUBC_CONFIG" "$OPERATOR_SCRIPT" "$DRIVER_TOKEN" "$VAULT_DIR" "$VAULT_KEY" "$RIG_HOME" "$CORE_STORE" \
      "$BASAL_STORE" "$MACHINE_ID" "$KILL_FILE" "$CONTRACT" "$PROJECTS" \
      "$NATS_DIR" "$NATS_CONF" "$NATS_OPERATOR" "$NATS_SYSTEM_ACCOUNT" \
      "$NATS_CEREMONY" "$NATS_RESOLVER" "$NATS_JETSTREAM"; do
    guard_path "$path"
  done
}

# The pid listening on the rig port, if any.
port_listener() {
  lsof -nP -iTCP:"${1:-$PORT}" -sTCP:LISTEN -t 2>/dev/null | head -n 1 || true
}

# For subcommands that would start a daemon: the port must be free.
guard_port_free() {
  # Dry runs start no daemon, so host port occupancy is irrelevant to them.
  [ "$DRY" = 1 ] && return 0
  for checked_port in "$PORT" "$NATS_PORT" "$NATS_MONITOR_PORT"; do
    listener=$(port_listener "$checked_port")
    [ -z "$listener" ] || die "refusing: port $checked_port is already taken by pid $listener"
  done
}

# For subcommands that talk to a running rig: the port is free or held by the
# rig's own daemon, never by anything else.
guard_port_ours() {
  listener=$(port_listener)
  [ -z "$listener" ] || [ "$listener" = "${1:-}" ] \
    || die "refusing: port $PORT is held by pid $listener, which is not the rig daemon"
}

# ---------------------------------------------------------------- helpers

run() {
  if [ "$DRY" = 1 ]; then
    say "+ $*"
  else
    "$@"
  fi
}

# Run a command in a directory (cargo picks its toolchain file from there).
run_in() {
  dir=$1
  shift
  if [ "$DRY" = 1 ]; then
    say "+ (cd $dir) $*"
  else
    (cd "$dir" && "$@")
  fi
}

# Write stdin to a file through a temp name and a rename.
write_file() {
  dest=$1
  guard_path "$dest"
  if [ "$DRY" = 1 ]; then
    say "+ write ${dest}:"
    sed 's/^/|   /'
    return
  fi
  mkdir -p "$(dirname "$dest")"
  tmp=$(mktemp "$(dirname "$dest")/.write.XXXXXX")
  cat > "$tmp"
    mv -f "$tmp" "$dest"
}

# PATH with every entry under the CortexKit data or config tree removed, so a
# rig process that runs a program by name can never reach a production binary.
rig_path() {
  # The trailing newline matters: read drops a final line that lacks one.
  printf '%s\n' "$PATH" | tr ':' '\n' | while IFS= read -r entry; do
    case "$entry" in
      "$CK_SHARE" | "$CK_SHARE"/* | "$CK_CONFIG" | "$CK_CONFIG"/* | "") ;;
      *) printf '%s\n' "$entry" ;;
    esac
  done | paste -s -d: -
}

# Run a command in the rig's environment: an empty environment plus the rig's
# own HOME (also the working directory), its three XDG homes, its connection
# file, a temp dir inside its runtime dir, and the user's name. Nothing
# inherited from the caller can redirect a module at production state
# (CK_MASTER_KEY_PATH, BROCA_STATE_ROOT, SUBC_PORT, the real HOME, ...).
# rig_env_exec replaces the calling (sub)shell, so `(rig_env_exec cmd) &`
# leaves $! naming cmd itself.
rig_env() {
  (rig_env_exec "$@")
}

rig_env_exec() {
  cd "$RIG_HOME" || die "no rig home at $RIG_HOME; run start first"
  # Close every descriptor above stderr first. Whatever launched this script
  # (an agent's shell tool, a terminal multiplexer) may hold files open, and a
  # daemon inheriting them would keep files outside the rig open for its whole
  # life and pass them on to every module it spawns.
  exec python3 -c 'import os, sys
os.closerange(3, min(os.sysconf("SC_OPEN_MAX"), 1 << 16))
os.execvp(sys.argv[1], sys.argv[1:])' \
    env -i \
    HOME="$RIG_HOME" USER="${USER:-}" LOGNAME="${LOGNAME:-}" LANG="${LANG:-en_US.UTF-8}" \
    BASAL_RIG_ROOT="$RIG" \
    PATH="$(rig_path)" \
    TMPDIR="$RUNTIME_DIR/tmp" \
    XDG_CONFIG_HOME="$CONFIG_HOME" \
    XDG_DATA_HOME="$DATA_HOME" \
    XDG_RUNTIME_DIR="$RUNTIME_DIR" \
    SUBC_CONNECTION_FILE="$CONN" \
    "$@"
}

# `ck` against the rig. SUBC_CONNECTION_FILE is exclusive in ck's discovery
# (it never falls back to another daemon), and any service path that ck
# prints must name the rig's connection file. ck prints that line only after
# a module mutation; for read verbs, check_daemon_identity compares pids.
rig_ck() {
  out=$(rig_env "$BIN/ckdev-ck" "$@" 2>&1) || {
    printf '%s\n' "$out"
    die "ck $* failed"
  }
  printf '%s\n' "$out"
  named=$(printf '%s\n' "$out" | sed -En 's/^(service|daemon): (\/.*)$/\2/p')
  if [ -n "$named" ] && [ "$named" != "$CONN" ]; then
    die "ck $* answered from $named, not the rig's $CONN"
  fi
}

# ck's auth face is linked only inside the rig. All three paths are explicit
# even for offline bootstrap, so neither CLI discovery nor a keychain fallback
# can ever select the operator's real vault.
rig_auth() {
  # Follow final symlinks too: a key-file or connection-file symlink must not
  # make explicit rig flags a disguised reference to production.
  python3 - "$RIG_PHYSICAL" "$VAULT_DIR" "$VAULT_KEY" "$CONN" <<'PY' || die "auth paths escape the rig"
import os, sys
root = sys.argv[1] + os.sep
for path in sys.argv[2:]:
    if not os.path.realpath(path).startswith(root):
        sys.exit("flows-rig: auth path resolves outside the rig: " + path)
PY
  run rig_env PATH="$BIN:$(rig_path)" "$BIN/ckdev-ck" auth "$@" \
    --data-dir "$VAULT_DIR" --key-path "$VAULT_KEY" --subc "$CONN"
}

conn_pid() {
  python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["pid"])' "$CONN" 2>/dev/null || true
}

identifier_of() {
  codesign_identifier "$1"
}

# The placement mode `place` recorded: "rig-build" or "staged".
basal_mode() {
  if [ -f "$BASAL_SOURCE" ]; then
    cut -f1 "$BASAL_SOURCE"
  else
    printf 'rig-build\n'
  fi
}

# The signing identifier a placed basal binary must carry: always its
# production one (ck-basal, ck-basal-worker). Only the rig's file names change
# to ckdev-, so the processes can't be mistaken for the production module;
# macOS and basal's own checks identify code by its signing identifier, which
# the file name doesn't affect.
basal_identifier() {
  printf '%s\n' "$1"
}

# The repositories the rig builds from: name, source checkout, Cargo-built.
# The clones under $SRC keep these names because the repositories reach each
# other by relative path (../subconscious, ../commons, ../claustrum).
repos() {
  cat <<EOF
subconscious	$WORKSPACE/subconscious
commons	$WORKSPACE/commons
claustrum	$WORKSPACE/claustrum
entorhinal	$WORKSPACE/entorhinal
fusiform	$WORKSPACE/fusiform
cingulate	$WORKSPACE/cingulate
prefrontal	$WORKSPACE/prefrontal
basal	$ROOT
EOF
}

# Every placed binary: rig name, repository, cargo binary, placed file name.
# Every placed file is named ckdev-*, including basal's two even when their
# bytes come from a production stage. That works because ck-basal looks for
# its worker beside itself as "<its own file name>-worker", so ckdev-basal
# finds ckdev-basal-worker.
binaries() {
  cat <<'EOF'
subc	subconscious	ck-subc-under-test	ckdev-subc
ck	subconscious	ck	ckdev-ck
bus	subconscious	ck-bus	ckdev-bus
nats-server	subconscious	ck-nats-server	ckdev-nats-server
nats-engine	subconscious	ck-nats-engine	ckdev-nats-engine
broca	basal	ckdev-broca-carrier	ckdev-broca-carrier
claustrum	claustrum	ck-claustrum	ckdev-claustrum
auth	claustrum	ck-auth	ckdev-auth
entorhinal	entorhinal	ck-entorhinal	ckdev-entorhinal
fusiform	fusiform	ck-fusiform	ckdev-fusiform
models	fusiform	ck-models	ckdev-models
cingulate	cingulate	ck-cingulate	ckdev-cingulate
prefrontal	prefrontal	ck-prefrontal	ckdev-prefrontal
routing-standin	basal	ckdev-routing-standin	ckdev-routing-standin
repo-standin	basal	ckdev-repo-standin	ckdev-repo-standin
basal	basal	ck-basal	ckdev-basal
basal-worker	basal	ck-basal-worker	ckdev-basal-worker
callosum	basal	ck-callosum-stub	ckdev-callosum
bus-trust	basal	ckdev-bus-trust	ckdev-bus-trust
runscope-probe	basal	ckdev-runscope-probe	ckdev-runscope-probe
EOF
}

# The supervised modules: subc module id and placed file name.
modules() {
  cat <<'EOF'
claustrum	ckdev-claustrum
nats-server	ckdev-nats-server
ckbus	ckdev-bus
broca	ckdev-broca-carrier
fusiform	ckdev-fusiform
entorhinal	ckdev-entorhinal
cingulate	ckdev-cingulate
prefrontal	ckdev-prefrontal
ckdev-routing-standin	ckdev-routing-standin
ckdev-repo-standin	ckdev-repo-standin
basal	ckdev-basal
callosum	ckdev-callosum
ckdev-runscope-probe	ckdev-runscope-probe
EOF
}

all_placed() {
  for file in $(binaries | cut -f4); do
    [ -f "$BIN/$file" ] || return 1
  done
}

daemon_pid() {
  [ -f "$PIDFILE" ] || return 0
  pid=$(cat "$PIDFILE")
  if kill -0 "$pid" 2>/dev/null; then
    printf '%s\n' "$pid"
  fi
}

# ---------------------------------------------------------------- build

cmd_build() {
  prefrontal_rev=167cb3be4abd96a3417f6905755dc265e40b0ce5
  subc_rev=22ef7ec20620073b8118971508b42c4d3d07460e
  credentials_rev=HEAD
  commons_rev=HEAD
  entorhinal_rev=HEAD
  fusiform_rev=HEAD
  cingulate_rev=b1a711dedd8f74777aafbf2840bfbd79464aaab5
  sibling_lock=""
  while [ $# -gt 0 ]; do
    case "$1" in
      --sibling-lock) [ $# -ge 2 ] || usage; sibling_lock="$sibling_lock $2"; shift 2 ;;
      --prefrontal-rev) [ $# -ge 2 ] || usage; prefrontal_rev=$2; shift 2 ;;
      --subc-rev) [ $# -ge 2 ] || usage; subc_rev=$2; shift 2 ;;
      --credentials-rev) [ $# -ge 2 ] || usage; credentials_rev=$2; shift 2 ;;
      --commons-rev) [ $# -ge 2 ] || usage; commons_rev=$2; shift 2 ;;
      --entorhinal-rev) [ $# -ge 2 ] || usage; entorhinal_rev=$2; shift 2 ;;
      --fusiform-rev) [ $# -ge 2 ] || usage; fusiform_rev=$2; shift 2 ;;
      --cingulate-rev) [ $# -ge 2 ] || usage; cingulate_rev=$2; shift 2 ;;
      *) usage ;;
    esac
  done
  # Pin operator hire and runner scopes instead of following a moving HEAD.
  # Record overrides in the manifest so results identify the revision tested.
  if [ -n "$(git -C "$ROOT" status --porcelain --untracked-files=no)" ]; then
    say "note: $ROOT has uncommitted changes; the rig builds its HEAD commit only"
  fi
  # Forget the previous build before starting this one. The record is written
  # again only when every crate has built, so after a failed build `place`
  # refuses instead of placing a mix of new and old binaries.
  run rm -f "$STACK"

  stack=""
  while IFS='	' read -r name source; do
    case "$name" in
      subconscious) rev=$subc_rev ;;
      commons) rev=$commons_rev ;;
      claustrum) rev=$credentials_rev ;;
      entorhinal) rev=$entorhinal_rev ;;
      fusiform) rev=$fusiform_rev ;;
      cingulate) rev=$cingulate_rev ;;
      prefrontal) rev=$prefrontal_rev ;;
      basal) rev=HEAD ;;
    esac
    [ -d "$source" ] || die "no checkout of $name at $source"
    sha=$(git -C "$source" rev-parse --verify --quiet "$rev^{commit}") \
      || die "$name: cannot resolve $rev in $source"
    say "$name: $rev -> $sha ($source)"
    clone_at "$name" "$source" "$sha"
    stack="$stack$name	$source	$rev	$sha
"
  done <<EOF_REPOS
$(repos)
EOF_REPOS

  cargo_build subconscious "" -p subc-core --features test-support --bin ck-subc-under-test
  cargo_build subconscious "" -p subc-core --bin ck
  cargo_build subconscious "" -p ck-bus -p ck-nats-server --bin ck-bus --bin ck-nats-server
  # The wrapper needs the patched Go engine, built by the same pinned clone.
  run_in "$SRC/subconscious" bash scripts/build-nats-engine.sh "$TARGETS/subconscious/release/ck-nats-engine"
  cargo_build claustrum "" -p credentials-module --bin ck-claustrum --bin ck-auth
  cargo_build entorhinal "" -p entorhinal-module --bin ck-entorhinal
  cargo_build fusiform "" -p fusiform-module --bin ck-fusiform
  cargo_build fusiform "" -p fusiform-cli --bin ck-models
  cargo_build cingulate "" -p ck-cingulate --bin ck-cingulate
  prefrontal_sha=$(printf '%s' "$stack" | awk -F'\t' '$1=="prefrontal"{print $4}')
  # prefrontal's build scripts embed the revision they were told; the clone
  # is at that exact commit with no local changes, so it is not dirty.
  cargo_build prefrontal "CK_BUILD_GIT_SHA=$prefrontal_sha CK_BUILD_GIT_DIRTY=false" \
    -p prefrontal-core-module --bin ck-prefrontal
  # The rig's ck-basal carries the one-shot kill switch the contract suite's
  # crash case arms; a production build never enables this feature.
  # basal's binaries embed their revision too, as script/stage.sh builds them.
  basal_sha=$(printf '%s' "$stack" | awk -F'\t' '$1=="basal"{print $4}')
  basal_env="CK_BUILD_GIT_SHA=$basal_sha CK_BUILD_GIT_DIRTY=false"
  cargo_build basal "$basal_env" -p basal-module --features rig-kill-hook --bin ck-basal
  cargo_build basal "$basal_env" -p basal-worker --bin ck-basal-worker
  cargo_build basal "" -p basal-rig --bin ck-callosum-stub --bin ckdev-runscope-probe \
    --bin ckdev-broca-carrier --bin ckdev-routing-standin --bin ckdev-repo-standin \
    --bin ckdev-bus-trust --bin basal-rig-contract

  # A build that rewrote a tracked file (a Cargo.lock refreshed against a
  # sibling at another revision) did not build exactly the named commit.
  # The one exception is a repository named with --sibling-lock: its
  # Cargo.lock may change, but only the versions of path dependencies on a
  # sibling clone. That happens when the repository was built in production
  # against a sibling checkout at an earlier revision than the rig's. The
  # change is saved beside the clone, recorded in the stack, and undone.
  locks=""
  while IFS='	' read -r name source; do
    [ "$DRY" = 0 ] || continue
    changed=$(git -C "$SRC/$name" status --porcelain --untracked-files=no)
    [ -n "$changed" ] || continue
    case " $sibling_lock " in
      *" $name "*)
        if [ "$changed" = " M Cargo.lock" ] && sibling_versions_only "$SRC/$name"; then
          git -C "$SRC/$name" diff Cargo.lock > "$SRC/$name.sibling-lock.diff"
          git -C "$SRC/$name" checkout --quiet -- Cargo.lock
          say "$name: Cargo.lock refreshed against sibling path dependencies; diff in $SRC/$name.sibling-lock.diff"
          locks="$locks $name"
          continue
        fi
        ;;
    esac
    git -C "$SRC/$name" status --short --untracked-files=no >&2
    die "$name: the build changed tracked files in $SRC/$name"
  done <<EOF_REPOS
$(repos)
EOF_REPOS
  stack=$(printf '%s' "$stack" | while IFS='	' read -r n s r c; do
    # Leading-paren patterns: /bin/sh's bash 3.2 misparses a bare pattern's
    # closing paren inside a command substitution.
    case " $locks " in (*" $n "*) l=sibling-refreshed ;; (*) l=committed ;; esac
    printf '%s\t%s\t%s\t%s\t%s\n' "$n" "$s" "$r" "$c" "$l"
  done)
  printf 'repo\tsource\trequested\tcommit\tcargo_lock\n%s\n' "$stack" | write_file "$STACK"
  say "built; next: $0 place"
}

# sibling_versions_only <clone>: succeed if the clone's Cargo.lock differs from
# its commit only in the version of packages that have no `source`, which are
# path dependencies, and adds or removes no package.
sibling_versions_only() {
  git -C "$1" show HEAD:Cargo.lock > "$1.committed-lock"
  status=0
  python3 - "$1.committed-lock" "$1/Cargo.lock" <<'PY' || status=$?
import sys
def blocks(path):
    out = {}
    for chunk in open(path).read().split("[[package]]")[1:]:
        fields = dict(
            line.split(" = ", 1) for line in chunk.strip().splitlines()
            if " = " in line and not line.startswith(" ")
        )
        out[(fields["name"], fields.get("source"))] = (fields, chunk)
    return out
old = blocks(sys.argv[1])
new = blocks(sys.argv[2])
if old.keys() != new.keys():
    sys.exit(1)
for key, (fields, chunk) in new.items():
    if chunk == old[key][1]:
        continue
    if key[1] is not None:
        sys.exit(1)
    if chunk.replace(fields["version"], old[key][0]["version"], 1) != old[key][1]:
        sys.exit(1)
PY
  rm -f "$1.committed-lock"
  return "$status"
}
# Bring $SRC/<name> to exactly <sha> without touching the source checkout:
# a separate clone, detached at the commit, with no local changes.
clone_at() {
  name=$1
  source=$2
  sha=$3
  dest="$SRC/$name"
  guard_path "$dest"
  if [ -d "$dest/.git" ]; then
    # The clone is the rig's own; origin only says where to fetch from, and
    # basal's source moves between worktrees.
    run git -C "$dest" remote set-url origin "$source"
    run git -C "$dest" fetch --quiet origin
  else
    run mkdir -p "$SRC"
    run git clone --quiet --no-checkout "$source" "$dest"
  fi
  if [ "$DRY" = 0 ] && ! git -C "$dest" cat-file -e "$sha^{commit}" 2>/dev/null; then
    git -C "$dest" fetch --quiet origin "$sha"
  fi
  run git -C "$dest" checkout --quiet --force --detach "$sha"
  if [ "$DRY" = 0 ] && [ -n "$(git -C "$dest" status --porcelain --untracked-files=no)" ]; then
    die "$dest has local changes after checkout"
  fi
}

# cargo_build <repo> "<VAR=value ...>" <cargo args>: a release build in the
# clone, into a target directory of the rig's own.
cargo_build() {
  repo=$1
  extra_env=$2
  shift 2
  # shellcheck disable=SC2086 # extra_env is a list of VAR=value words
  run_in "$SRC/$repo" env CARGO_TARGET_DIR="$TARGETS/$repo" $extra_env \
    cargo build --release "$@"
}

# copy-stage <stage dir> checks both binary sidecars and copies the complete
# stage into the rig without changing the source in production staging.
verify_stage_sha() {
  file=$1
  sidecar=$2
  want=$(awk 'NF { print $1; exit }' "$sidecar" | tr '[:upper:]' '[:lower:]')
  case "$want" in
    ''|*[!0123456789abcdef]*) return 1 ;;
  esac
  [ "${#want}" -eq 64 ] || return 1
  got=$(shasum -a 256 "$file" | awk '{ print tolower($1) }') || return 1
  [ "$got" = "$want" ]
}

cmd_copy_stage() {
  [ $# -eq 1 ] || usage
  stage=$(cd "$1" 2>/dev/null && pwd -P) || die "no stage directory at $1"
  name=${stage##*/}
  case "$name" in
    ''|.|..|*[!A-Za-z0-9._-]*) die "refusing: invalid stage directory name $name" ;;
  esac
  for file in ck-basal ck-basal.sha256 ck-basal-worker ck-basal-worker.sha256 card.md revision; do
    [ -f "$stage/$file" ] && [ ! -L "$stage/$file" ] \
      || die "refusing: stage is missing a regular $file file"
  done
  for binary in ck-basal ck-basal-worker; do
    verify_stage_sha "$stage/$binary" "$stage/$binary.sha256" \
      || die "refusing: $stage/$binary fails its SHA-256 sidecar"
  done
  destination="$STAGES/$name"
  guard_path "$destination"
  [ ! -e "$destination" ] && [ ! -L "$destination" ] \
    || die "refusing: copied stage already exists at $destination"
  if [ "$DRY" = 1 ]; then
    say "+ mkdir -p $STAGES"
    say "+ copy ck-basal ck-basal.sha256 ck-basal-worker ck-basal-worker.sha256 card.md revision from $stage to $destination"
    say "+ verify both copied binaries against their SHA-256 sidecars"
    return
  fi
  mkdir -p "$STAGES"
  tmp=$(mktemp -d "$STAGES/.copy-stage.XXXXXX") || die "cannot create a temporary stage copy"
  for file in ck-basal ck-basal.sha256 ck-basal-worker ck-basal-worker.sha256 card.md revision; do
    if ! cp "$stage/$file" "$tmp/$file"; then
      rm -rf "$tmp"
      die "cannot copy $stage/$file into the rig"
    fi
  done
  for binary in ck-basal ck-basal-worker; do
    if ! verify_stage_sha "$tmp/$binary" "$tmp/$binary.sha256"; then
      rm -rf "$tmp"
      die "copied $binary fails its SHA-256 sidecar"
    fi
  done
  mv "$tmp" "$destination"
  say "copied and verified stage $name at $destination"
}

# ---------------------------------------------------------------- place

cmd_place() {
  stage=""
  while [ $# -gt 0 ]; do
    case "$1" in
      --from-stage) [ $# -ge 2 ] || usage; stage=$2; shift 2 ;;
      *) usage ;;
    esac
  done
  [ -z "$(daemon_pid)" ] || die "refusing: the rig daemon is running; stop it first"
  [ "$DRY" = 1 ] || [ -f "$STACK" ] || die "nothing built yet; run build first"
  revision=""
  if [ -n "$stage" ]; then
    stage=$(cd "$stage" 2>/dev/null && pwd -P) || die "no stage directory at $stage"
    # stage.sh's own check of a stage: both sidecars and both signatures,
    # under the production identifiers the fleet's placement would use.
    verified=$(sh "$ROOT/script/stage.sh" --verify "$stage") \
      || die "the stage at $stage fails stage.sh --verify"
    revision=$(printf '%s\n' "$verified" | sed -n 's/^revision //p')
    if [ "$DRY" = 0 ]; then
      built=$(awk -F'\t' '$1=="basal"{print $4}' "$STACK")
      # The callosum stub, the contract suite and the worker's gate script
      # come from the rig's build, so it must be of the staged commit.
      [ "$revision" = "$built" ] \
        || die "the stage is of $revision but the rig built basal at $built; build the rig at the staged commit first"
    fi
  fi
  run mkdir -p "$BIN"
  while IFS='	' read -r name repo cargo_bin file; do
    case "$name" in
      basal | basal-worker)
        if [ -n "$stage" ]; then
          place_staged "$name" "$stage/$cargo_bin" "$BIN/$file" "$cargo_bin"
          continue
        fi ;;
    esac
    place_one "$name" "$TARGETS/$repo/release/$cargo_bin" "$BIN/$file"
  done <<EOF_BINARIES
$(binaries)
EOF_BINARIES
  run ln -sf ckdev-auth "$BIN/ck-auth"
  if [ -n "$stage" ]; then
    printf 'staged\t%s\t%s\n' "$stage" "$revision" | write_file "$BASAL_SOURCE"
  else
    printf 'rig-build\n' | write_file "$BASAL_SOURCE"
  fi
  worker_identifier=ck-basal-worker
  # The worker runs flow code, so it must also pass basal's own gate at its
  # final path: hardened runtime, no entitlements, the checked-in Seatbelt
  # profile embedded, and a live probe that confinement denies a file read,
  # a socket connect and a program launch. The gate script comes from the
  # basal clone, so it checks against the profile of the commit that was built.
  worker="$BIN/ckdev-basal-worker"
  if [ "$DRY" = 1 ]; then
    say "+ BASAL_WORKER_IDENTIFIER=$worker_identifier sh $SRC/basal/script/sign-worker.sh verify $worker"
  elif ! BASAL_WORKER_IDENTIFIER=$worker_identifier sh "$SRC/basal/script/sign-worker.sh" verify "$worker"; then
    rm -f "$worker"
    die "the placed worker failed basal's confinement gate and was removed"
  fi
  say "placed; next: $0 config"
}

# Sign a copy under a temp name with an explicit identifier (codesign would
# otherwise derive one from the temp name), check it, rename it into place,
# and check the final file again.
place_one() {
  name=$1
  built=$2
  dest=$3
  identifier="ckdev-$name"
  case "$name" in
    basal | basal-worker) identifier="ck-$name" ;;
  esac
  guard_path "$dest"
  if [ "$DRY" = 1 ]; then
    say "+ cp $built $BIN/.place.XXXXXX; chmod 0755 $BIN/.place.XXXXXX"
    say "+ sign_hardened $BIN/.place.XXXXXX $identifier   (script/signing.sh)"
    say "+ verify_hardened $BIN/.place.XXXXXX $identifier"
    say "+ mv -f $BIN/.place.XXXXXX $dest"
    say "+ verify_hardened $dest $identifier"
    return
  fi
  [ -f "$built" ] || die "$name: no built binary at $built"
  tmp=$(mktemp "$BIN/.place.XXXXXX")
  cp "$built" "$tmp"
  # mktemp creates the file 0600 and cp keeps that mode on an existing file.
  chmod 0755 "$tmp"
  # The production signing policy: production modules run with the hardened
  # runtime, and basal's worker gate refuses a worker without it, so the rig
  # matches both.
  sign_hardened "$tmp" "$identifier" 2>/dev/null
  if ! verify_hardened "$tmp" "$identifier"; then
    rm -f "$tmp"
    die "$name: the signed copy fails the signing policy"
  fi
  mv -f "$tmp" "$dest"
  verify_hardened "$dest" "$identifier" || die "$name: $dest fails the signing policy"
  say "placed $dest ($identifier)"
}

# place_staged <name> <staged file> <dest> <identifier>: copy a staged binary
# into the rig unchanged (never re-signed: the rig runs the bytes production
# placement would install), and check at the final path that the bytes match the stage's
# sidecar and that the signature passes under its production identifier.
place_staged() {
  name=$1
  staged=$2
  dest=$3
  identifier=$4
  guard_path "$dest"
  if [ "$DRY" = 1 ]; then
    say "+ cp $staged $BIN/.place.XXXXXX; chmod 0755 $BIN/.place.XXXXXX; mv -f $BIN/.place.XXXXXX $dest"
    say "+ sha256 of $dest must equal $staged.sha256; verify_hardened $dest $identifier"
    return
  fi
  tmp=$(mktemp "$BIN/.place.XXXXXX")
  cp "$staged" "$tmp"
  chmod 0755 "$tmp"
  want=$(awk '{ print $1 }' "$staged.sha256")
  got=$(shasum -a 256 "$tmp" | awk '{ print $1 }')
  if [ "$got" != "$want" ] || ! verify_hardened "$tmp" "$identifier"; then
    rm -f "$tmp"
    die "$name: staged copy fails its digest or signing policy"
  fi
  mv -f "$tmp" "$dest"
  say "placed $dest from the stage ($identifier, sha256 $got)"
}

# ---------------------------------------------------------------- config

cmd_config() (
  [ $# -eq 0 ] || usage
  guard_port_free
  [ -z "$(daemon_pid)" ] || die "refusing: the rig daemon is running; stop it first"
  # Bootstrap without bus entries so the temporary daemon can serve the
  # vault's live public-key and mint operations. Reused keys are read, never
  # replaced. The final pass below adds the bus after its trust exists.
  run mkdir -p -m 700 "$RIG_HOME" "$RUNTIME_DIR/tmp" "$(dirname "$VAULT_KEY")"
  rig_auth bootstrap
  if [ "$DRY" = 1 ]; then
    say "+ write a bus-free bootstrap config and start the temporary rig for vault operations"
    prepare_bus
    configure_bus_grants
    config_phases=final
  else
    config_phases="bootstrap final"
  fi
  for config_phase in $config_phases; do
    case "$config_phase" in
      bootstrap) bus_entries="" ;;
      final) bus_entries=$(bus_config_entries) ;;
    esac
  write_file "$SUBC_CONFIG" <<EOF
{
  // ckdev-flows: basal's isolated rig, written by script/flows-rig.sh config.
  // Regenerate it with that command rather than editing it by hand.
  "version": 1,
  "port": $PORT,
  // Match production: Basal can publish installed-flow scopes, not agent run scopes.
  "flow_scope_authority_owners": ["basal"],
  "storage": {
    "backend": "sqlite",
    // Every module's store is <data_home>/cortexkit/<module id>/store.db.
    "data_home": "$DATA_HOME"
  },
  "modules": {
    // The credentials vault, keyed by a master key file of the rig's
    // own (never the macOS keychain, never a production key).
    "claustrum": {
      "program": "$BIN/ckdev-claustrum",
      "args": [],
      "env": { "CK_MASTER_KEY_PATH": "$VAULT_KEY" },
      "enabled": true,
      "reserved": true,
      "launch_nonce_env": false
    },
$bus_entries
    "broca": {
      "program": "$BIN/ckdev-broca-carrier",
      "args": [],
      "env": { "SUBC_CONNECTION_FILE": "$CONN" },
      "enabled": true,
      "reserved": true,
      "launch_nonce_env": false
    },
    // The daemon supplies data/cortexkit/fusiform/store.db to this module.
    "fusiform": {
      "program": "$BIN/ckdev-fusiform",
      "args": [],
      "env": {},
      "enabled": true
    },
    // The project-identity/v1 provider. prefrontal declares that
    // capability required, and the daemon refuses every route to core until
    // a provider has registered. Its store is data/cortexkit/entorhinal/.
    // Hire checks live resolve replies for root records. The flag exposes
    // those records; it never approves a folder.
    "entorhinal": {
      "program": "$BIN/ckdev-entorhinal",
      "args": [],
      "env": { "ENTORHINAL_ROOT_RECORDS": "1" },
      "enabled": true
    },
    // This consent/v1 provider admits reserved:basal and reserved:prefrontal
    // as flow and package card requesters without a rig override.
    "cingulate": {
      "program": "$BIN/ckdev-cingulate",
      "args": [],
      "env": {},
      "enabled": true,
      "reserved": true
    },
    // Core runs its projects registry consumer against the rig's entorhinal,
    // as in production.
    // Never set PREFRONTAL_CORE_DIAGNOSTICS here: it opens core's test seams,
    // which exist for prefrontal's end-to-end harness only.
    "prefrontal": {
      "program": "$BIN/ckdev-prefrontal",
      "args": [],
      "env": {},
      "enabled": true,
      "reserved": true,
      "launch_nonce_env": false
    },
    // Rig only: prefrontal finds the head model offer by its routing/v1 capability.
    "ckdev-routing-standin": {
      "program": "$BIN/ckdev-routing-standin",
      "args": [],
      "env": {},
      "enabled": true
    },
    // Rig only: prefrontal needs a repository read tool to compose a head plan.
    "ckdev-repo-standin": {
      "program": "$BIN/ckdev-repo-standin",
      "args": [],
      "env": {},
      "enabled": true
    },
    // Reserved, so its routes carry the principal reserved:basal. The rig's
    // build retains the journal and reads the crash case's one-shot arming
    // file. Production ck-basal ignores both variables.
    "basal": {
      "program": "$BIN/ckdev-basal",
      "args": [],
      "env": { "BASAL_RIG_KILL_FILE": "$KILL_FILE", "BASAL_RIG_RETAIN_DETAIL": "1" },
      "enabled": true,
      "reserved": true
    },
    // Rig only, never in a production config: a stub under the reserved id
    // callosum, which core and basal both treat as the operator. It answers
    // the contract suite's consent cards (crates/basal-rig).
    "callosum": {
      "program": "$BIN/ckdev-callosum",
      "args": [],
      "env": {},
      "enabled": true,
      "reserved": true
    },
    // Rig only: advertises agent-run-scopes/v1 and echoes daemon-stamped identity.
    "ckdev-runscope-probe": {
      "program": "$BIN/ckdev-runscope-probe",
      "args": [],
      "env": {},
      "enabled": true
    }
  }
}
EOF
    if [ "$config_phase" = bootstrap ]; then
      trap 'on_rig_exit cmd_stop' EXIT
      trap 'exit 1' INT TERM
      start_rig "$(date -u +%Y%m%dT%H%M%SZ)" empty bootstrap
      prepare_bus
      configure_bus_grants
    fi
  done
  # OpenAI's grant writes use the same temporary-daemon window as the bus
  # keys and grants. The generated trust itself needs no daemon or production
  # credential, and the operator root never leaves its helper.
  config_status=0
  configure_live || config_status=$?
  if [ "$DRY" = 1 ]; then
    say "+ stop the temporary rig"
  else
    # Stop even when an authenticated grant was refused.
    cmd_stop
  fi
  [ "$config_status" = 0 ] || die "cannot configure the rig's vault grants"
  say "configured; next: $0 start"
  # The EXIT trap runs in this subshell, before the main dispatch returns.
  rig_finished=1
)

bus_config_entries() {
  cat <<EOF
    // Production's local message plane, with ckdev binaries, rig-only trust,
    // loopback ports and JetStream data. ck-bus creates the shipped streams and
    // the m_basal/m_prefrontal readers; modules obtain per-process credentials
    // through their daemon-attested ckbus.credential routes.
    "nats-server": {
      "program": "$BIN/ckdev-nats-server",
      "args": ["-c", "$NATS_CONF", "--engine", "$BIN/ckdev-nats-engine", "--subc", "$CONN"],
      "env": {},
      "protocol": "subc",
      "registration_channel": true,
      "enabled": true,
      "reserved": true,
      "health": { "cadence_ms": 30000, "deadline_ms": 5000 }
    },
    "ckbus": {
      "program": "$BIN/ckdev-bus",
      "args": [],
      "env": {
        "CKBUS_NATS_URL": "nats://127.0.0.1:$NATS_PORT",
        "CKBUS_OPERATOR_JWT": "$NATS_OPERATOR",
        "CKBUS_SYSTEM_ACCOUNT": "$bus_system_account"
      },
      "registration_channel": true,
      "enabled": true,
      "reserved": true
    },
EOF
}

# Read or mint only the three long-lived signing keys ck-bus needs for its
# local message bus, always through the temporary daemon's live vault. A failed
# read can lead only to a create; it never replaces an existing key.
prepare_bus() {
  signer_id=signing:ck-bus-operator-signer:1
  sysaccount_id=signing:ck-bus-sysaccount:1
  account_id=signing:ck-bus-account:1
  if [ "$DRY" = 1 ]; then
    say "+ ensure $signer_id, $sysaccount_id and $account_id through the temporary daemon's vault"
    run rig_env "$BIN/ckdev-bus-trust" --bus "$BIN/ckdev-bus" --nats-dir "$NATS_DIR" \
      --signer-pub '<rig vault signer public half>' --sysaccount-pub '<rig vault system-account public half>' \
      --port "$NATS_PORT" --monitor-port "$NATS_MONITOR_PORT"
    bus_system_account=DRY_RUN_SYSTEM_ACCOUNT
    return
  fi
  for key_id in "$signer_id" "$sysaccount_id" "$account_id"; do
    public=$(rig_auth public-key --id "$key_id" 2>/dev/null) \
      || public=$(rig_auth mint-signing-key --id "$key_id") \
      || die "cannot ensure the rig bus key $key_id"
    half=$(printf '%s\n' "$public" | signing_public_half) \
      || die "invalid public half for the rig bus key $key_id"
    case "$key_id" in
      "$signer_id") signer_pub=$half ;;
      "$sysaccount_id") sysaccount_pub=$half ;;
    esac
  done
  # ckdev-bus-trust generates an ephemeral operator root, drives the pinned
  # ck-bus install-plan/install-apply pair and prints only public environment
  # values. The root's private half is neither stored nor printed.
  bus_env=$(rig_env "$BIN/ckdev-bus-trust" --bus "$BIN/ckdev-bus" --nats-dir "$NATS_DIR" \
    --signer-pub "$signer_pub" --sysaccount-pub "$sysaccount_pub" \
    --port "$NATS_PORT" --monitor-port "$NATS_MONITOR_PORT") \
    || die "cannot generate the rig's isolated NATS trust"
  bus_system_account=$(printf '%s\n' "$bus_env" | bus_environment_system_account) \
    || die "ckdev-bus-trust returned an invalid environment"
}

signing_public_half() {
  python3 -c 'import sys
halves = [line.split()[1] for line in sys.stdin.read().splitlines()
          if line.startswith("public_key_hex ") and len(line.split()) == 2]
if len(halves) != 1 or len(halves[0]) != 64 or any(c not in "0123456789abcdef" for c in halves[0]):
    sys.exit(1)
print(halves[0])'
}

bus_environment_system_account() {
  python3 -c 'import json, sys
value = json.load(sys.stdin)
if set(value) != {"CKBUS_NATS_URL", "CKBUS_OPERATOR_JWT", "CKBUS_SYSTEM_ACCOUNT"}:
    sys.exit(1)
if value["CKBUS_NATS_URL"] != "nats://127.0.0.1:'"$NATS_PORT"'":
    sys.exit(1)
if value["CKBUS_OPERATOR_JWT"] != "'"$NATS_OPERATOR"'":
    sys.exit(1)
print(value["CKBUS_SYSTEM_ACCOUNT"])'
}

# Grant ckbus read/sign on exactly its three rig roots while the temporary
# daemon is up, before the final bus config can be started.
configure_bus_grants() {
  if [ "$DRY" = 1 ]; then
    rig_auth grants
    say "+ grant reserved:ckbus read and sign on its three exact rig roots; refuse unexpected grants"
    return
  fi
  grant_rows=$(rig_auth grants) || return 1
  missing=$(printf '%s\n' "$grant_rows" | missing_grants) || return 1
  for row in $missing; do
    principal=${row%%|*}; row=${row#*|}
    kind=${row%%|*}; row=${row#*|}
    selector=${row%%|*}; operation=${row#*|}
    [ "$principal" = ckbus ] || continue
    rig_auth grant --principal "reserved:$principal" --selector-kind "$kind" \
      --selector "$selector" --operation "$operation" || return 1
  done
}

configure_live() {
  # OpenAI's grant uses the same live-vault window as the bus keys and grants.
  # Grants are vault records, not subc JSON fields. The CLI refuses duplicate
  # grants, so read their metadata and install only the missing authorities.
  # An unexpected existing grant is a configuration error, never silently kept.
  if [ "$DRY" = 1 ]; then
    rig_auth grants
    say "+ grant each missing authority; refuse any other existing grant"
    rig_auth grant --principal reserved:broca --selector-kind exact --selector apikey:openai --operation read
  else
    grant_rows=$(rig_auth grants) || return 1
    missing=$(printf '%s\n' "$grant_rows" | missing_grants) || return 1
    for row in $missing; do
      principal=${row%%|*}; row=${row#*|}
      kind=${row%%|*}; row=${row#*|}
      selector=${row%%|*}; operation=${row#*|}
      rig_auth grant --principal "reserved:$principal" --selector-kind "$kind" \
        --selector "$selector" --operation "$operation" || return 1
    done
  fi
}

missing_grants() {
  python3 -c 'import sys
lines = sys.stdin.read().splitlines()
allowed = {
    ("reserved", "broca", "exact", "apikey:openai", "read"),
    *(
        ("reserved", "ckbus", "exact", key, operation)
        for key in (
            "signing:ck-bus-account:1",
            "signing:ck-bus-operator-signer:1",
            "signing:ck-bus-sysaccount:1",
        )
        for operation in ("read", "sign")
    ),
}
if lines == ["no grants"]:
    existing = set()
elif lines and lines[0].startswith("KIND "):
    existing = {tuple(line.split()[:5]) for line in lines[1:] if line.strip()}
else:
    sys.exit("flows-rig: missing grant inventory header")
if not existing <= allowed:
    sys.exit("flows-rig: rig vault has unexpected grants; inspect with explicit rig auth flags")
for row in sorted(allowed - existing):
    print("|".join(row[1:]))'
}

# ---------------------------------------------------------------- credential

cmd_credential() {
  [ $# -eq 2 ] && [ "$1" = --key-file ] || usage
  key_file=$2
  # realpath also follows the final component: never ingest or delete a
  # production file through a symlink in the rig's secrets directory.
  key_file=$(python3 -c 'import os, sys; print(os.path.realpath(sys.argv[1]))' "$key_file")
  case "$key_file" in
    "$RIG_PHYSICAL"/*) ;;
    *) die "the payload file must be inside $RIG" ;;
  esac
  if [ "$DRY" = 1 ]; then
    rig_auth put --id apikey:openai --provider-id openai --payload-file "$key_file"
    run rm -f "$key_file"
    rig_auth status
    say "+ verify exactly one credential: active apikey:openai, provider_ids [openai]"
    return
  fi
  [ -f "$key_file" ] || die "no input key file at $key_file"
  pid=$(daemon_pid)
  [ -n "$pid" ] || die "start the rig before depositing its credential"
  check_daemon_identity "$pid"
  rig_auth put --id apikey:openai --provider-id openai --payload-file "$key_file"
  rm -f "$key_file"
  rig_auth status
  verify_credential_inventory
}

verify_credential_inventory() {
  listing=$(rig_auth list) || { say "cannot read the rig credential inventory" >&2; return 1; }
  printf '%s\n' "$listing" | python3 -c 'import sys
lines = sys.stdin.read().splitlines()
start = next((i for i, line in enumerate(lines) if line.startswith("STATE ")), None)
if start is None:
    sys.exit("flows-rig: missing credential inventory header")
rows = []
for line in lines[start+1:]:
    if not line.strip(): break
    rows.append(line.split())
by_id = {}
for row in rows:
    if len(row) < 3 or row[2] in by_id:
        sys.exit("flows-rig: malformed or duplicate credential inventory row")
    by_id[row[2]] = row
bus_keys = {"signing:ck-bus-operator-signer:1", "signing:ck-bus-sysaccount:1", "signing:ck-bus-account:1"}
if set(by_id) != bus_keys | {"apikey:openai"} or any(row[0] != "active" for row in by_id.values()):
    sys.exit("flows-rig: expected the active OpenAI key and exactly the three active rig bus roots")
if by_id["apikey:openai"][2:] != ["apikey:openai", "llm-provider", "openai"]:
    sys.exit("flows-rig: expected apikey:openai with provider_ids [openai]")' \
    || return 1
}

# ---------------------------------------------------------------- start

cmd_start() {
  [ $# -eq 0 ] || usage
  [ "$DRY" = 1 ] || [ ! -e "$DRIVER_TOKEN" ] || die "a contract test is already setting up the rig"
  start_rig "$(date -u +%Y%m%dT%H%M%SZ)" empty required
}

# The test-only upgrade fixture changes --build-info when this switch is set.
# This probe exits before daemon startup. Reject old binaries without the
# switch in their image before executing even the offline probe.
require_test_daemon() {
  test_daemon="$BIN/ckdev-subc"
  if [ "$DRY" = 1 ]; then
    say "+ verify $test_daemon is ck-subc-under-test using the offline --build-info probe"
    return
  fi
  [ -f "$test_daemon" ] && [ -x "$test_daemon" ] && [ ! -L "$test_daemon" ] \
    || die "refusing: $test_daemon must be a placed ck-subc-under-test file; run build and place"
  # The test provider checks the running executable's basename, so a link to
  # the unrenamed build artifact would fall back to the real OS provider.
  python3 - "$test_daemon" <<'PY' || die "refusing: ckdev-subc is not the test daemon; run build and place"
import mmap, sys
with open(sys.argv[1], "rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as image:
    sys.exit(image.find(b"SUBC_TEST_UPGRADE_FORMAT_3") < 0 or
             image.find(b"SUBC_TEST_OPERATOR_SCRIPT") < 0)
PY
  normal=$(rig_env "$test_daemon" --build-info) \
    || die "refusing: ckdev-subc failed its offline build probe; run build and place"
  test_info=$(rig_env SUBC_TEST_UPGRADE_FORMAT_3=1 "$test_daemon" --build-info) \
    || die "refusing: ckdev-subc failed its offline test-build probe; run build and place"
  printf '%s\n%s\n' "$normal" "$test_info" | python3 -c '
import json, sys
try:
    normal, test = map(json.loads, sys.stdin)
    versions = normal["handover_versions"]
    sys.exit(not (isinstance(versions, list) and versions != [2, 3]
                  and test == dict(normal, handover_versions=[2, 3])))
except (KeyError, TypeError, ValueError):
    sys.exit(1)
' || die "refusing: ckdev-subc did not prove it is ck-subc-under-test; run build and place"
}

# A start may use only the trust generated by config inside this rig. In
# particular, do not let a missing or symlinked server.conf select another NATS
# installation. The renderer itself writes fixed IPv4-loopback listeners.
require_bus_trust() {
  if [ "$DRY" = 1 ]; then
    say "+ verify $NATS_CONF, $NATS_OPERATOR and $NATS_SYSTEM_ACCOUNT are rig-generated regular files"
    return
  fi
  for trust_file in "$NATS_CONF" "$NATS_OPERATOR" "$NATS_SYSTEM_ACCOUNT"; do
    [ -f "$trust_file" ] && [ ! -L "$trust_file" ] \
      || die "no rig-generated NATS trust at $trust_file; run config first"
  done
  grep -Fqx "listen: \"127.0.0.1:$NATS_PORT\"" "$NATS_CONF" \
    || die "$NATS_CONF does not name the rig's loopback client listener"
  grep -Fqx "http: \"127.0.0.1:$NATS_MONITOR_PORT\"" "$NATS_CONF" \
    || die "$NATS_CONF does not name the rig's loopback monitoring listener"
  grep -Fqx "  store_dir: \"$NATS_JETSTREAM\"" "$NATS_CONF" \
    || die "$NATS_CONF does not keep JetStream inside the rig"
  grep -Fqx "operator: \"$NATS_OPERATOR\"" "$NATS_CONF" \
    || die "$NATS_CONF does not name the rig's operator JWT"
  grep -Fqx "  dir: \"$NATS_RESOLVER\"" "$NATS_CONF" \
    || die "$NATS_CONF does not keep its resolver inside the rig"
}

# start_rig <stamp> <empty|project> [required|bootstrap]: operator.confirm
# loads its script at startup. Only ensure_project can supply scripted project
# and card approvals. The bootstrap mode is internal to config: it omits bus
# trust/readiness while the bus-free config is serving the vault.
start_rig() (
  launch_stamp=$1
  operator_mode=$2
  bus_mode=${3:-required}
  case "$bus_mode" in
    required|bootstrap) ;;
    *) die "invalid rig start bus mode $bus_mode" ;;
  esac
  [ -z "$(daemon_pid)" ] || die "the rig daemon is already running (pid $(daemon_pid))"
  guard_port_free
  if [ "$DRY" = 0 ]; then
    [ -f "$SUBC_CONFIG" ] || die "no rig config; run config first"
    for file in $(binaries | cut -f4); do
      [ -x "$BIN/$file" ] || die "$BIN/$file is not placed; run place first"
    done
  fi
  check_rig_tools
  run mkdir -p -m 700 "$RUNTIME_DIR" "$RUNTIME_DIR/tmp" "$LOGS" "$CONFIG_HOME" "$DATA_HOME" "$(dirname "$VAULT_KEY")" "$RIG_HOME"
  require_test_daemon
  if [ "$bus_mode" = required ]; then
    require_bus_trust
  fi
  guard_path "$CONFIG_STORE"
  events="$RESULTS/$launch_stamp/operator-events.jsonl"
  guard_path "$events"
  run mkdir -p -m 700 "$RESULTS"
  run mkdir -m 700 "$RESULTS/$launch_stamp" || die "results already exist for $launch_stamp; retry with a new stamp"
  case "$operator_mode" in
    empty) write_file "$OPERATOR_SCRIPT" </dev/null ;;
    project) [ -f "$OPERATOR_SCRIPT" ] || die "missing scripted project approval" ;;
    *) die "invalid operator script mode" ;;
  esac

  # An empty vault of the rig's own. Bootstrap mints a fresh master key into
  # the rig's key file and is idempotent; nothing is copied from anywhere.
  if [ "$DRY" = 1 ] || [ ! -f "$VAULT_DIR/store.db" ]; then
    rig_auth bootstrap
  fi

  log="$LOGS/daemon-$launch_stamp.out"
  if [ "$DRY" = 1 ]; then
    say "+ rig_env SUBC_PORT=$PORT SUBC_TEST_OPERATOR_SCRIPT=$OPERATOR_SCRIPT SUBC_TEST_OPERATOR_EVENTS=$events SUBC_TEST_OPERATOR_APP_HARNESS=ckdev-flows-card-answer SUBC_TEST_CONFIG_GATE=1 nohup $BIN/ckdev-subc --config-store-root $CONFIG_STORE >> $log 2>&1 &   (pid into $PIDFILE)"
    say "+ wait for $CONN to name that pid; ckdev-ck daemon; ckdev-ck module list"
    if [ "$bus_mode" = required ]; then
      say "+ wait for healthy nats-server and ckbus before returning"
    fi
    return
  fi
  (rig_env_exec SUBC_PORT="$PORT" SUBC_TEST_OPERATOR_SCRIPT="$OPERATOR_SCRIPT" \
    SUBC_TEST_OPERATOR_EVENTS="$events" SUBC_TEST_OPERATOR_APP_HARNESS=ckdev-flows-card-answer \
    SUBC_TEST_CONFIG_GATE=1 nohup "$BIN/ckdev-subc" --config-store-root "$CONFIG_STORE") >> "$log" 2>&1 &
  pid=$!
  printf '%s\n' "$pid" > "$PIDFILE"
  waited=0
  while [ "$(conn_pid)" != "$pid" ]; do
    kill -0 "$pid" 2>/dev/null || { tail -n 20 "$log" >&2; die "the daemon exited at startup (log: $log)"; }
    [ "$waited" -lt 30 ] || die "no connection file naming pid $pid after 30s (log: $log)"
    sleep 1
    waited=$((waited + 1))
  done
  check_daemon_identity "$pid"
  # Give the supervisor a moment to spawn and register every module.
  MODULE_REGISTRATION_PAUSE_S=10
  sleep "$MODULE_REGISTRATION_PAUSE_S"
  rig_ck module list
  if [ "$bus_mode" = required ]; then
    wait_for_bus_ready "$log"
  fi
  say "started (pid $pid, daemon output: $log); check it with: $0 status"
)

# Do not let the contract race the bus: prefrontal loads its revoked-install
# snapshot only after its event consumer binds, and Basal's consumer must be
# able to obtain its own daemon-attested credential as well.
wait_for_bus_ready() {
  bus_log=$1
  for bus_module in nats-server ckbus; do
    waited=0
    while :; do
      module_status=$(rig_ck --json module status "$bus_module") \
        || die "cannot read $bus_module status while waiting for the rig bus"
      if printf '%s\n' "$module_status" | python3 -c 'import json, sys
status = json.load(sys.stdin)
sys.exit(not (status["module"].get("live") is True
              and status["health"].get("status") in ("ok", "healthy")))'; then
        break
      fi
      [ "$waited" -lt 45 ] || die "$bus_module did not become healthy within 45s (log: $bus_log)"
      sleep 1
      waited=$((waited + 1))
    done
  done
}

# prefrontal runs git constantly, and the rig's PATH is the caller's with
# CortexKit directories removed, so refuse to start unless /usr/bin is still
# on it and git resolves through it. Read-only, so a dry run performs it too.
check_rig_tools() {
  path=$(rig_path)
  case ":$path:" in
    *:/usr/bin:*) ;;
    *) die "refusing: /usr/bin is not on the rig's PATH ($path)" ;;
  esac
  git=$(PATH=$path; command -v git) \
    || die "refusing: git is not reachable through the rig's PATH ($path)"
  version=$(PATH=$path; git --version) || die "refusing: $git does not run"
  say "rig PATH reaches /usr/bin and $git ($version)"
}

# The daemon answering on the rig's connection file is the one this script
# started: ck's reported pid, the connection file's pid and the pidfile agree.
check_daemon_identity() {
  expected=$1
  guard_port_ours "$expected"
  [ "$(conn_pid)" = "$expected" ] || die "$CONN names pid $(conn_pid), not the rig daemon $expected"
  out=$(rig_ck daemon)
  printf '%s\n' "$out"
  answered=$(printf '%s\n' "$out" | sed -En 's/^(service|daemon) .* · pid ([0-9]+) · .*/\2/p')
  [ "$answered" = "$expected" ] || die "ck reached daemon pid '$answered', not the rig daemon $expected"
}

# ---------------------------------------------------------------- status

cmd_status() {
  [ $# -eq 0 ] || usage
  if [ "$DRY" = 1 ]; then
    say "+ read $PIDFILE; check $CONN and port $PORT name that pid"
    say "+ rig_env $BIN/ckdev-ck daemon; rig_env $BIN/ckdev-ck module list"
    say "+ per module: ps (pid by program path), codesign -dv (identifier),"
    say "  lsof -d txt (running inode vs placed file), lsof -Ftn (open regular files),"
    say "  failing on any store outside $CONFIG_HOME, $DATA_HOME or $RUNTIME_DIR,"
    say "  and on any other open file under $HOME that is outside $RIG"
    say "+ status includes Fusiform's pid, ckdev-fusiform signature and rig-only store"
    rig_auth list
    return
  fi
  pid=$(daemon_pid)
  if [ -z "$pid" ]; then
    say "daemon: not running"
    guard_port_ours ""
    exit 3
  fi
  check_daemon_identity "$pid"
  rig_ck module list
  failed=0
  processes=$(ps -axo pid=,ppid=,command=)
  say ""
  # report_process runs in a subshell: sh has no local variables, and its own
  # assignments (pid among them) would otherwise overwrite this function's.
  (report_process subc "$BIN/ckdev-subc" "$pid" ckdev-subc) || failed=1
  for line in $(modules | tr '\t' '|'); do
    id=${line%%|*}
    file=${line#*|}
    child=$(printf '%s\n' "$processes" | awk -v parent="$pid" -v prog="$BIN/$file" \
      '$2 == parent && $3 == prog { print $1; exit }')
    want="ckdev-${file#ckdev-}"
    [ "$id" != basal ] || want=$(basal_identifier ck-basal)
    (report_process "$id" "$BIN/$file" "$child" "$want") || failed=1
  done
  nats_server=$(printf '%s\n' "$processes" | awk -v parent="$pid" -v prog="$BIN/ckdev-nats-server" \
    '$2 == parent && $3 == prog { print $1; exit }')
  engines=""
  if [ -n "$nats_server" ]; then
    engines=$(printf '%s\n' "$processes" | awk -v parent="$nats_server" -v prog="$BIN/ckdev-nats-engine" \
      '$2 == parent && $3 == prog { print $1 }')
  fi
  if [ -z "$engines" ]; then
    say "nats-engine: none running"
  fi
  for engine in $engines; do
    (report_process nats-engine "$BIN/ckdev-nats-engine" "$engine" ckdev-nats-engine) || failed=1
  done
  basal=$(printf '%s\n' "$processes" | awk -v parent="$pid" -v prog="$BIN/ckdev-basal" \
    '$2 == parent && $3 == prog { print $1; exit }')
  workers=""
  if [ -n "$basal" ]; then
    workers=$(printf '%s\n' "$processes" | awk -v parent="$basal" -v prog="$BIN/ckdev-basal-worker" \
      '$2 == parent && $3 == prog { print $1 }')
  fi
  if [ -z "$workers" ]; then
    say "basal-worker: none running"
  fi
  for worker in $workers; do
    (report_process basal-worker "$BIN/ckdev-basal-worker" "$worker" "$(basal_identifier ck-basal-worker)") || failed=1
  done
  report_credentials
  [ "$failed" = 0 ] || die "status found a module outside the rig or not running its placed image (see above)"
}

# One module's row: running, pid, identifier, whether the running image is
# the placed file, every store the process has open, and any open regular
# file under the user's real home that is not inside the rig root. Returns
# non-zero when the process is not running its placed image, for a store outside
# the rig's three XDG homes (config/, data/ and runtime/ under the rig root), or
# for any other open file under the user's real home that is outside the rig.
running_image_inode() {
  lsof -nP -a -p "$1" -d txt -Fin 2>/dev/null | awk '
    /^i/ { inode = substr($0, 2) }
    /^n/ { print inode; exit }'
}

report_process() {
  name=$1
  placed=$2
  pid=$3
  want_identifier=$4
  identifier=$(identifier_of "$placed")
  if [ -z "$pid" ]; then
    say "$name: not running · identifier $identifier"
    return 0
  fi
  placed_inode=$(stat -f %i "$placed")
  trampoline_inode=$(stat -f %i "$BIN/ckdev-subc")
  running_inode=$(running_image_inode "$pid")
  image_waits=0
  # subc 0.1.6+ may expose its ck-subc trampoline before exec'ing a module.
  # Give that handoff about five seconds; a process that never reaches its
  # placed image remains a status failure.
  while [ "$placed_inode" != "$trampoline_inode" ] \
      && [ "$running_inode" = "$trampoline_inode" ] \
      && [ "$image_waits" -lt 50 ]; do
    sleep 0.1
    image_waits=$((image_waits + 1))
    running_inode=$(running_image_inode "$pid")
  done
  bad=0
  if [ "$running_inode" = "$placed_inode" ]; then
    image="running image is the placed file (inode $placed_inode)"
  else
    image="running image is NOT the placed file (running inode ${running_inode:-unknown}, placed $placed_inode)"
    bad=1
  fi
  [ "$identifier" = "$want_identifier" ] || image="$image; identifier should be $want_identifier"
  say "$name: running · pid $pid · identifier $identifier · $image"
  # Every open file as "<lsof type><tab><path>"; lsof prints a file's type
  # field before its name field.
  opened=$(lsof -nP -a -p "$pid" -Ftn 2>/dev/null | awk '
    /^t/ { type = substr($0, 2) }
    /^n\// { print type "\t" substr($0, 2) }' | sort -u)
  tab=$(printf '\t')
  stores=0
  while IFS="$tab" read -r type path; do
    [ "$type" = REG ] || continue
    case "$path" in
      *.db | *.sqlite)
        # A store must lie inside the rig's XDG homes.
        stores=$((stores + 1))
        verdict=$(store_verdict "$path")
        say "  store: $path ($verdict)"
        case "$verdict" in inside*) ;; *) bad=1 ;; esac
        continue ;;
    esac
    # Any other file under the user's real home must lie inside the rig root.
    # The placed binary is inside it too; it is named here so the rule does
    # not depend on where bin/ is.
    [ "$path" != "$placed" ] || continue
    case "$path" in
      "$RIG"/*) ;;
      "$HOME"/*)
        say "  open file: $path ($(store_verdict "$path"))"
        bad=1 ;;
    esac
  done <<EOF
$opened
EOF
  [ "$stores" -gt 0 ] || say "  store: none open"
  return "$bad"
}

store_verdict() {
  case "$1" in
    "$CK_SHARE"/prefrontal/*) say "PRODUCTION prefrontal store" ;;
    "$DATA_HOME"/* | "$CONFIG_HOME"/* | "$RUNTIME_DIR"/*) say "inside the rig's homes" ;;
    "$RIG"/*) say "OUTSIDE the rig's homes, inside the rig root" ;;
    "$CK_SHARE"/* | "$CK_CONFIG"/*) say "PRODUCTION CortexKit path" ;;
    "$HOME"/*) say "OUTSIDE the rig, in the user's real home" ;;
    *) say "OUTSIDE the rig" ;;
  esac
}

# The vault's credential inventory. `list` with an explicit data directory
# reads only the unencrypted metadata, so it needs neither the master key nor
# the running vault. Its only provider secret is the isolated OpenAI key; the
# three signing roots belong exclusively to this rig's ck-bus.
report_credentials() {
  listing=$(rig_auth list 2>&1) || {
    say "credentials: cannot read the rig vault: $listing"
    return 0
  }
  count=$(printf '%s\n' "$listing" | awk '
    /^STATE +VER +CREDENTIAL/ { rows = 1; next }
    rows && /^$/ { exit }
    rows { n++ }
    END { print n + 0 }')
  if [ "$count" = 0 ]; then
    say "credentials: no provider credential present (vault $VAULT_DIR)"
  else
    say "credentials: $count present in the rig vault:"
    printf '%s\n' "$listing" | sed 's/^/  /'
  fi
}

# ---------------------------------------------------------------- stop

cmd_stop() {
  [ $# -eq 0 ] || usage
  pid=$(daemon_pid)
  if [ "$DRY" = 1 ]; then
    say "+ check $CONN and port $PORT name pid ${pid:-<from $PIDFILE>}; kill -TERM it; wait up to 60s"
    say "+ check no process runs a program from $BIN"
    say "+ rm -rf $RUNTIME_DIR/*   (connection file, start lock, pidfile, tmp)"
    return
  fi
  if [ -n "$pid" ]; then
    command=$(ps -o command= -p "$pid" | awk '{ print $1 }')
    [ "$command" = "$BIN/ckdev-subc" ] || die "pid $pid in $PIDFILE runs $command, not the rig daemon"
    guard_port_ours "$pid"
    if [ -f "$CONN" ]; then
      [ "$(conn_pid)" = "$pid" ] || die "$CONN names pid $(conn_pid), not $pid"
    fi
    kill -TERM "$pid"
    waited=0
    while kill -0 "$pid" 2>/dev/null; do
      [ "$waited" -lt 60 ] || die "the rig daemon (pid $pid) is still running 60s after SIGTERM"
      sleep 1
      waited=$((waited + 1))
    done
    say "stopped the rig daemon (pid $pid)"
  else
    say "the rig daemon is not running"
  fi
  left=$(ps -axo pid=,command= | awk -v bin="$BIN/" 'index($2, bin) == 1 { print }')
  [ -z "$left" ] || { printf '%s\n' "$left" >&2; die "rig processes are still running"; }
  guard_path "$RUNTIME_DIR"
  if [ -d "$RUNTIME_DIR" ]; then
    find "$RUNTIME_DIR" -mindepth 1 -maxdepth 1 -exec rm -rf {} +
  fi
  say "runtime directory cleared"
}

# ---------------------------------------------------------------- manifest

cmd_manifest() {
  [ $# -eq 0 ] || usage
  write_manifest "$(date -u +%Y%m%dT%H%M%SZ)"
}

# write_manifest <stamp>: write results/<stamp>/stack.json, the record of
# which commit of each repository and which binaries a rig result tested.
write_manifest() {
  stamp=$1
  dest="$RESULTS/$stamp/stack.json"
  if [ "$DRY" = 1 ] && { [ ! -f "$STACK" ] || ! all_placed; }; then
    say "+ read the built commits from $STACK and check each clone in $SRC is still at its commit"
    say "+ shasum -a 256 and codesign -dv each binary in $BIN"
    say "+ write $dest (rig, root, port, repositories[name, source, requested, commit],"
    say "  binaries[name, repository, path, sha256, identifier], basal_features,"
    say "  basal_placement[mode, stage, revision], contract_suite[path, sha256])"
    return
  fi
  [ -f "$STACK" ] || die "nothing built yet; run build first"
  # Each repository's commit is read again from its clone, so the manifest
  # records what is checked out there now, and must agree with the build.
  repos_tsv=""
  while IFS='	' read -r name source requested commit lock; do
    head=$(git -C "$SRC/$name" rev-parse HEAD)
    [ "$head" = "$commit" ] || die "$name: the clone is at $head, but $commit was built"
    repos_tsv="$repos_tsv$name	$source	$requested	$commit	${lock:-committed}
"
  done <<EOF_STACK
$(tail -n +2 "$STACK")
EOF_STACK
  bins_tsv=""
  while IFS='	' read -r name repo cargo_bin file; do
    path="$BIN/$file"
    [ -f "$path" ] || die "$path is not placed"
    sum=$(shasum -a 256 "$path" | awk '{ print $1 }')
    bins_tsv="$bins_tsv$name	$repo	$path	$sum	$(identifier_of "$path")
"
  done <<EOF_BINARIES
$(binaries)
EOF_BINARIES
  contract_sum=""
  if [ -f "$CONTRACT" ]; then
    contract_sum=$(shasum -a 256 "$CONTRACT" | awk '{ print $1 }')
  fi
  source_tsv="rig-build"
  [ ! -f "$BASAL_SOURCE" ] || source_tsv=$(cat "$BASAL_SOURCE")
  expected_core=$(printf '%s' "$repos_tsv" | awk -F'\t' '$1=="prefrontal"{print $4}')
  core_sha=$(rig_env "$BIN/ckdev-prefrontal" --print-manifest | core_revision "$expected_core") \
    || die "the placed core does not report the built revision"
  json=$(REPOS="$repos_tsv" BINS="$bins_tsv" CORE_SHA="$core_sha" python3 - "$stamp" "$RIG" "$PORT" \
      "$CONTRACT" "$contract_sum" "$source_tsv" <<'PY'
import json, os, sys
stamp, rig, port = sys.argv[1], sys.argv[2], int(sys.argv[3])
contract, contract_sum = sys.argv[4], sys.argv[5]
source = (sys.argv[6].split("\t") + ["", ""])[:3]
staged = source[0] == "staged"
rows = lambda name: [l.split("\t") for l in os.environ[name].splitlines() if l]
print(json.dumps({
    "rig": "ckdev-flows",
    "root": rig,
    "port": port,
    "written_at": stamp,
    "core_build_git_sha": os.environ["CORE_SHA"],
    "repositories": [
        # cargo_lock is "committed", or "sibling-refreshed" when the build
        # ran with path dependencies at the rig's sibling revision instead
        # of the versions the commit's Cargo.lock records.
        {"name": n, "source": s, "requested": r, "commit": c, "cargo_lock": l}
        for n, s, r, c, l in rows("REPOS")
    ],
    "binaries": [
        {"name": n, "repository": r, "path": p, "sha256": h, "identifier": i}
        for n, r, p, h, i in rows("BINS")
    ],
    # cmd_build compiles the rig's ck-basal with this feature (the crash
    # case's kill switch); production builds never do, so a staged ck-basal
    # has none.
    "basal_features": [] if staged else ["rig-kill-hook"],
    # Where ck-basal and ck-basal-worker came from: a stage from
    # script/stage.sh (the production bytes, so the crash case is not run),
    # or the rig's own build with the kill switch.
    "basal_placement": (
        {"mode": "staged", "stage": source[1], "revision": source[2]}
        if staged
        else {"mode": "rig-build-with-kill-hook"}
    ),
    "contract_suite": {"path": contract, "sha256": contract_sum or None},
}, indent=2))
PY
)
  printf '%s\n' "$json" | write_file "$dest"
  [ "$DRY" = 1 ] || say "wrote $dest"
}

# ---------------------------------------------------------------- test

# Run the live contract suite against a fresh daemon with one scripted
# project and card approvals. Keep the operator events beside the contract report.
cmd_test() (
  packages=0
  ongoing_agent=''
  if [ $# -eq 2 ] && [ "$1" = --ongoing-agent ]; then
    case "$2" in ''|-*) usage ;; esac
    ongoing_agent=$2
  elif [ $# -eq 1 ]; then
    case "$1" in
      --packages) packages=1 ;;
      *) usage ;;
    esac
  else
    [ $# -eq 0 ] || usage
  fi
  stamp=$(date -u +%Y%m%dT%H%M%SZ)
  dir="$RESULTS/$stamp"
  if [ "$DRY" = 1 ]; then
    say "+ require a stopped rig and start a fresh test daemon after scripting project and card approvals"
    say "+ verify the project and card prompts in $dir/operator-events.jsonl"
    say "+ write $dir/stack.json, as manifest does"
    say "+ register the run's project and check its exact bound approval (ensure_project)"
    say "+ create a private one-run driver fixture token in $RUNTIME_DIR"
    say "+ rig_env $CONTRACT --rig-root $RIG --core-store $CORE_STORE --basal-store $BASAL_STORE"
    say "    --machine-id $MACHINE_ID --kill-file $KILL_FILE --project-id <the project>"
    say "    --project-root <the approved folder>"
    say "    --results $dir/contract.json"
    if [ "$packages" = 1 ]; then
      say "    --packages (only setup, packages and cleanup; other groups not run)"
    elif [ -n "$ongoing_agent" ]; then
      say "    --ongoing-agent $ongoing_agent (one watch for an existing test Fonso, no hire)"
    fi
    say "    [--no-kill-hook, only when place --from-stage placed a staged ck-basal]"
    say "  (output into $dir/contract.log)"
    return
  fi
  [ -x "$CONTRACT" ] || die "no contract suite at $CONTRACT; run build first"
  [ -z "$(daemon_pid)" ] || die "the contract test needs a fresh test daemon; run stop first"
  guard_port_free
  started=0
  token_created=0
  trap 'on_rig_exit cleanup_rig_test' EXIT
  trap 'exit 1' INT TERM
  create_driver_token
  token_created=1
  started=1
  staged=$(basal_mode)
  presence_count=$(card_presence_count "$packages" "$staged")
  if [ -n "$ongoing_agent" ]; then presence_count=1; fi
  project=$(ensure_project "$stamp" "$presence_count")
  IFS='	' read -r project_id project_root <<EOF
$project
EOF
  check_project_operator_events "$dir/operator-events.jsonl" "$project_root"
  write_manifest "$stamp"
  guard_path "$dir/contract.log"
  guard_path "$dir/contract.json"
  # A staged production build has neither a kill switch nor journal evidence.
  if [ "$staged" = staged ]; then
    set -- --no-kill-hook
    say "ck-basal is staged; the sink crash and board.read evidence cases will be reported as not run"
  else
    set --
  fi
  if [ "$packages" = 1 ]; then
    set -- "$@" --packages
  elif [ -n "$ongoing_agent" ]; then
    set -- "$@" --ongoing-agent "$ongoing_agent"
  fi
  say "running the contract suite (output: $dir/contract.log)"
  set +e
  rig_env "$CONTRACT" --rig-root "$RIG" --core-store "$CORE_STORE" --basal-store "$BASAL_STORE" \
    --machine-id "$MACHINE_ID" --kill-file "$KILL_FILE" --project-id "$project_id" \
    --project-root "$project_root" \
    --results "$dir/contract.json" "$@" > "$dir/contract.log" 2>&1
  status=$?
  set -e
  cat "$dir/contract.log"
  check_contract_report "$dir/contract.json" || status=1
  check_project_operator_events "$dir/operator-events.jsonl" "$project_root" \
    "$dir/contract.json" "$presence_count" || status=1
  [ "$status" = 0 ] || die "the contract suite failed (exit $status); results in $dir"
  say "the contract suite passed; results in $dir"
  rig_finished=1
)

# Exclusive creation keeps overlapping test drivers from replacing one
# another's token. The exit trap removes it even when a test fails.
create_driver_token() {
  guard_path "$DRIVER_TOKEN"
  # Reserve the driver token before starting the daemon for this test.
  (umask 077; mkdir -p "$RUNTIME_DIR")
  python3 - "$DRIVER_TOKEN" <<'PY'
import os, secrets, subprocess, sys

try:
    fd = os.open(sys.argv[1], os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
except FileExistsError:
    sys.exit("a rig driver token already exists; finish the other run or stop the rig first")
try:
    with os.fdopen(fd, "w") as token:
        # Clear any inherited macOS ACL before writing the fixture bytes.
        if sys.platform == "darwin":
            subprocess.run(["/bin/chmod", "-N", sys.argv[1]], check=True)
        token.write(secrets.token_hex(32))
except BaseException:
    os.unlink(sys.argv[1])
    raise
PY
}

# Check the report itself, not just the runner's exit status: an empty case
# cannot establish a pass, and must explain why it was not run.
check_contract_report() {
  python3 - "$1" <<'PY'
import json, sys
report = json.load(open(sys.argv[1]))
empty = [case["case"] for case in report["cases"]
         if not case["checks"] and not case.get("not_run")]
if empty:
    sys.exit("zero checks without NOT RUN: " + "; ".join(empty))
if report["passed"] is not True:
    sys.exit("contract report did not pass")
print(f"Contract report: {len(report['cases'])} cases checked for unmarked zero-check cases")
PY
}

# Count the presence calls in suite order: workspace, global, board.read,
# local install, scoped install, crash, scoped actions, ongoing watch and package lifecycle.
# The declined card only records its choice; Cingulate sends no presence prompt.
card_presence_count() {
  case "$1:$2" in
    1:*) echo 2 ;;
    0:staged) echo 7 ;;
    0:*) echo 9 ;;
  esac
}

# ensure_project <stamp> <card approval count>: start the daemon with approvals for this run's
# new project. The suite registers a new head agent
# on every run, and prefrontal refuses a second hire into the same head slot,
# so every run gets its own project: a git repository
# under the rig's home, registered as
# basal-rig-<stamp> and assigned to the workspace basal-rig, which is what
# core needs to resolve a head's project to a workspace. Prints the project
# id and the exact approved root, separated by a tab. Every call goes through
# the rig's ck, against the rig's connection
# file; ck finds its `projects` and `workspaces` domains as ck-projects and
# ck-workspaces on PATH, which are entorhinal's binary under those names, so
# they are linked into a directory of the rig's own.
ensure_project() {
  project_name="basal-rig-$(printf '%s' "$1" | tr '[:upper:]' '[:lower:]')"
  project_root="$PROJECTS/$project_name"
  faces="$RIG/build/faces"
  guard_path "$faces"
  guard_path "$project_root"
  mkdir -p "$faces" "$PROJECTS"
  mkdir "$project_root" || die "the run needs a fresh project at $project_root"
  ln -sf "$BIN/ckdev-entorhinal" "$faces/ck-projects"
  ln -sf "$BIN/ckdev-entorhinal" "$faces/ck-workspaces"
  git -C "$project_root" init --quiet
  canonical_root=$(physical "$project_root")
  # Register and approve the fresh folder. Assigning a fresh project with no
  # live agents to its first workspace does not require confirmation.
  {
    printf 'approve\n'
    remaining=$2
    while [ "$remaining" -gt 0 ]; do
      printf 'approve\n'
      remaining=$((remaining - 1))
    done
  } | write_file "$OPERATOR_SCRIPT"
  start_rig "$1" project >&2
  rig_projects projects register "$project_name" "$canonical_root" >&2 \
    || die "project registration failed; see $RESULTS/$1/operator-events.jsonl"
  project_id=$(rig_projects projects resolve "$canonical_root" --json | project_field)
  [ -n "$project_id" ] || die "entorhinal did not register $canonical_root"
  rig_projects workspaces assign "$project_id" basal-rig >&2 \
    || die "workspace assignment failed; see $RESULTS/$1/operator-events.jsonl"
  trust=$(rig_projects projects trust "$canonical_root" --json) \
    || die "entorhinal could not read folder trust for $canonical_root"
  printf '%s\n' "$trust" | check_bound_approval "$project_id" "$canonical_root" \
    || die "entorhinal did not approve the exact bound folder $canonical_root for $project_id"
  printf '%s\t%s\n' "$project_id" "$canonical_root"
}

# SUBC records the rendered prompt and the provider result, not the method
# name. Entorhinal shows the exact root, shortened to ~/ when needed to fit.
check_project_operator_events() {
  guard_path "$1"
  [ $# -lt 3 ] || guard_path "$3"
  python3 - "$1" "$2" "$RIG_HOME" "${3:-}" "${4:-0}" <<'PY'
import json, sys
from pathlib import Path

log, root, home = map(Path, sys.argv[1:4])
def fail(message):
    sys.exit(f"flows-rig: {message}; see {log}")

try:
    events = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
except (OSError, ValueError) as error:
    fail(f"cannot read operator events: {error}")
try:
    report = json.loads(Path(sys.argv[4]).read_text(encoding="utf-8")) if sys.argv[4] else None
except (OSError, ValueError) as error:
    fail(f"cannot read contract report: {error}")
expected_cards = int(sys.argv[5])
if len(events) != 2 * (1 + expected_cards) or not all(isinstance(e, dict) for e in events):
    if not expected_cards:
        fail("expected exactly one project prompt and its provider result")
    fail(f"expected one project prompt and exactly {expected_cards} card prompts and results")

def quote(path):
    return '"' + str(path).replace('"', r'\"') + '"'

paths = [quote(root)]
home = home.resolve()
if root.is_relative_to(home):
    paths.append(quote("~/" + root.relative_to(home).as_posix()))
expected = {
    f'approve a request from Fonsos and Projects: Register and approve project "{root.name}": {path} (requested by a local program)'
    for path in paths
}
prompt, answer = events[:2]
text = prompt.get("text")
if prompt.get("event") != "prompt_shown" or not isinstance(text, str) or text not in expected:
    fail("unexpected operator prompt; expected registration of the exact rig project folder")
if answer.get("event") != "provider_returned" or answer.get("result") != "approved":
    fail("the scripted provider did not approve the project prompt")

if report is None:
    sys.exit(0)
cards = [case["evidence"]["presence_answer"] for case in report["cases"]
         if "presence_answer" in case["evidence"]]
if len(cards) != expected_cards:
    fail(f"contract report must name exactly {expected_cards} presence-checked answers")
seen = set()
for i, card in enumerate(cards, start=1):
    card_id, choice = (card["request"].get(key) for key in ("elicitationId", "choiceId"))
    reply = card["reply"].get("ok", {})
    answered = reply.get("elicitation", {})
    if (not card_id or card_id in seen or choice not in ("approve", "allow")
            or reply.get("ok") is not True or answered.get("presence") != "verified"
            or answered.get("elicitationId") != card_id or answered.get("answeredChoiceId") != choice):
        fail(f"missing verified presence for card {card_id!r}, choice {choice!r}")
    seen.add(card_id)
    prompt, answer = events[2*i:2*i+2]
    expected = "approve a request from Approvals: Approve the request shown in Alfonso (requested by Alfonso)"
    if prompt.get("event") != "prompt_shown" or prompt.get("text") != expected:
        fail(f"unexpected presence prompt for card {card_id!r}")
    if answer.get("event") != "provider_returned" or answer.get("result") != "approved":
        fail(f"the scripted provider did not approve card {card_id!r}")
PY
}

check_bound_approval() {
  python3 -c 'import json, sys
project, root = sys.argv[1:]
reply = json.load(sys.stdin)
sys.exit(not (reply.get("projectId") == project and any(
    row.get("root") == root and row.get("identity") == "bound"
    and row.get("approval", {}).get("state") == "approved"
    for row in reply.get("rootRecords", [])
)))' "$@"
}

# The rig's ck with entorhinal's operator faces on PATH.
rig_projects() {
  rig_env PATH="$RIG/build/faces:$(rig_path)" "$BIN/ckdev-ck" "$@"
}

# From `ck projects resolve --json` on stdin, print the project ID only if
# the root is registered rather than implicit or derived.
project_field() {
  python3 -c 'import json, sys
r = json.load(sys.stdin)
print(r["projectId"] if r.get("projectName") and not r.get("gone") else "")'
}

# Core's version flag is silent; its manifest carries the build's revision.
core_revision() {
  python3 -c 'import json, sys
actual = json.load(sys.stdin)["manifest"]["provenance"]["build_git_sha"]
expected = sys.argv[1]
if actual != expected:
    sys.exit("core manifest revision does not match the rig build")
print(actual)' "$1"
}

# ---------------------------------------------------------------- main

[ $# -ge 1 ] || usage
command=$1
shift
# Rotate the arguments instead of flattening them: a payload path may contain
# spaces, and only the auth CLI is allowed to open that file.
remaining=$#
while [ "$remaining" -gt 0 ]; do
  arg=$1; shift
  if [ "$arg" = --dry-run ]; then DRY=1; else set -- "$@" "$arg"; fi
  remaining=$((remaining - 1))
done
guard_all_paths
case "$command" in
  build) cmd_build "$@" ;;
  copy-stage) cmd_copy_stage "$@" ;;
  place) cmd_place "$@" ;;
  config) cmd_config "$@" ;;
  start) cmd_start "$@" ;;
  status) cmd_status "$@" ;;
  stop) cmd_stop "$@" ;;
  manifest) cmd_manifest "$@" ;;
  credential) cmd_credential "$@" ;;
  test) cmd_test "$@" ;;
  *) usage ;;
esac
rig_finished=1
