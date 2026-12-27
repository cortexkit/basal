"""Offline checks of the rig's generated config and explicit vault boundary."""

import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "flows-rig.sh"
HELPERS = SCRIPT.read_text().split("# ---------------------------------------------------------------- main")[0]


class RigChecks(unittest.TestCase):
    def test_rig_root_defaults_to_scratch_and_honors_override(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp).resolve()
            default = home / "Work/Projects/CortexKit-scratch/ckdev-flows"
            result = self.run_shell('guard_all_paths; printf "%s\\n" "$RIG"', home)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.strip(), str(default))

            override = home / "alternate" / "ckdev-flows"
            result = self.run_shell(
                'guard_all_paths; printf "%s\\n" "$RIG"', home,
                {"BASAL_RIG_ROOT": str(override)},
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.strip(), str(override))

    def test_rig_root_refuses_production_store_and_external_volumes(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp).resolve()
            roots = [
                home / ".local/share/cortexkit/ckdev-flows",
                Path("/Volumes/ckdev-flows"),
            ]
            for root in roots:
                with self.subTest(root=root):
                    result = self.run_shell(
                        "guard_all_paths", home, {"BASAL_RIG_ROOT": str(root)}
                    )
                    self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                    self.assertIn("refusing: the rig root", result.stderr)

    def test_dry_run_does_not_check_the_host_rig_port(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''
DRY=1
port_listener() { printf '25910\\n'; }
guard_port_free
''', home)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_real_start_refuses_a_taken_rig_port(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''
port_listener() { printf '25910\\n'; }
cmd_start
''', home)
            self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("refusing: port 8791 is already taken by pid 25910", result.stderr)

    def test_service_identity_must_match_the_launched_pid(self):
        with tempfile.TemporaryDirectory() as home:
            for label in ("daemon", "service"):
                for pid in (123, 1234):
                    with self.subTest(label=label, pid=pid):
                        result = self.run_shell('''
guard_port_ours() { :; }
conn_pid() { echo 123; }
rig_ck() { echo "$LABEL 0.78.0 · pid $ANSWER · up 1s"; }
check_daemon_identity 123
''', home, {"LABEL": label, "ANSWER": str(pid)})
                        if pid == 123:
                            self.assertEqual(result.returncode, 0, result.stderr)
                        else:
                            self.assertNotEqual(result.returncode, 0)
                            self.assertIn("not the rig daemon 123", result.stderr)

    def test_start_rejects_production_daemon_even_under_the_ckdev_name(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''
guard_all_paths
guard_port_free() { :; }
check_rig_tools() { :; }
binaries() { printf 'subc\tsubconscious\tck-subc-under-test\tckdev-subc\n'; }
mkdir -p "$BIN" "$(dirname "$SUBC_CONFIG")"
: > "$SUBC_CONFIG"
/bin/cat > "$BIN/ckdev-subc" <<'DAEMON'
#!/bin/sh
# Even if these strings are present, this production stand-in ignores the switch:
# SUBC_TEST_UPGRADE_FORMAT_3 SUBC_TEST_OPERATOR_SCRIPT
if [ "$*" = --build-info ]; then
  printf '%s\n' '{"core_version":"fixture","handover_versions":[2,3,4]}'
else
  touch "$HOME/unsafe-daemon-was-started"
  exit 1
fi
DAEMON
chmod +x "$BIN/ckdev-subc"
rig_auth() { touch "$HOME/unsafe-vault-bootstrap"; return 1; }
cmd_start
''', home)
            self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("did not prove it is ck-subc-under-test", result.stderr)
            self.assertFalse((Path(home) / "unsafe-vault-bootstrap").exists())
            self.assertFalse(any(Path(home).glob("**/unsafe-daemon-was-started")))

    def test_start_passes_an_empty_script_and_isolated_operator_events_to_the_test_daemon(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''
guard_all_paths
date() { printf '%s\n' 20260101T000000Z; }
guard_port_free() { :; }; check_rig_tools() { :; }; daemon_pid() { :; }
require_bus_trust() { :; }; wait_for_bus_ready() { :; }
conn_pid() { if [ -f "$HOME/daemon-argv-ready" ]; then /bin/cat "$PIDFILE"; fi; }
check_daemon_identity() { :; }; kill() { :; }
rig_auth() { :; }; rig_ck() { :; }; sleep() { command sleep 0.02; }
binaries() { printf 'subc\tsubconscious\tck-subc-under-test\tckdev-subc\n'; }
mkdir -p "$BIN" "$(dirname "$SUBC_CONFIG")" "$RUNTIME_DIR"
printf 'approve\n' > "$OPERATOR_SCRIPT"
: > "$SUBC_CONFIG"
/bin/cat > "$BIN/ckdev-subc" <<'DAEMON'
#!/bin/sh
# SUBC_TEST_OPERATOR_SCRIPT
[ "$*" = --build-info ] || exit 99
if [ "${SUBC_TEST_UPGRADE_FORMAT_3:-}" = 1 ]; then
  printf '%s\n' '{"core_version":"fixture","handover_versions":[2,3]}'
else
  printf '%s\n' '{"core_version":"fixture","handover_versions":[2,3,4]}'
fi
DAEMON
chmod +x "$BIN/ckdev-subc"
# Keep the offline probe real, but replace the daemon launch with an argv spy.
rig_env_exec() {
  case "$*" in
    *--build-info) exec env -i "$@" ;;
    *) printf '%s\n' "$@" > "$HOME/daemon-argv"; : > "$HOME/daemon-argv-ready" ;;
  esac
}
cmd_start
''', home)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            rig = Path(home) / "Work/Projects/CortexKit-scratch/ckdev-flows"
            self.assertEqual((rig / "runtime/operator-script").read_bytes(), b"")
            args = (Path(home) / "daemon-argv").read_text().splitlines()
            self.assertIn("SUBC_PORT=8791", args)
            self.assertIn(f"SUBC_TEST_OPERATOR_SCRIPT={rig}/runtime/operator-script", args)
            self.assertIn(f"SUBC_TEST_OPERATOR_EVENTS={rig}/results/20260101T000000Z/operator-events.jsonl", args)
            self.assertIn("SUBC_TEST_OPERATOR_APP_HARNESS=ckdev-flows-card-answer", args)
            self.assertIn("SUBC_TEST_CONFIG_GATE=1", args)
            self.assertEqual(args[args.index("--config-store-root") + 1], str(rig / "config/subc-store"))

    def test_status_retries_until_module_exits_the_subc_trampoline(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''
mkdir -p "$BIN"
: > "$BIN/ckdev-subc"
: > "$BIN/module"
stat() {
  case "$3" in
    "$BIN/ckdev-subc") printf '100\\n' ;;
    "$BIN/module") printf '200\\n' ;;
    *) return 1 ;;
  esac
}
identifier_of() { printf 'fixture-id\\n'; }
image_reads=0
printf '0\\n' > "$HOME/image-reads"
lsof() {
  case "$*" in
    *"-d txt -Fin"*)
      image_reads=$(cat "$HOME/image-reads")
      image_reads=$((image_reads + 1))
      printf '%s\\n' "$image_reads" > "$HOME/image-reads"
      if [ "$image_reads" -eq 1 ]; then
        printf 'i100\\nn%s\\n' "$BIN/ckdev-subc"
      else
        printf 'i200\\nn%s\\n' "$BIN/module"
      fi ;;
    *"-Ftn"*) : ;;
  esac
}
sleep() { :; }
report_process fixture "$BIN/module" 123 fixture-id
printf 'image-reads=%s\\n' "$(cat "$HOME/image-reads")"
''', home)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("running image is the placed file (inode 200)", result.stdout)
            self.assertIn("image-reads=2", result.stdout)

    def test_status_fails_if_module_never_exits_the_subc_trampoline(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''
mkdir -p "$BIN"
: > "$BIN/ckdev-subc"
: > "$BIN/module"
stat() {
  case "$3" in
    "$BIN/ckdev-subc") printf '100\\n' ;;
    "$BIN/module") printf '200\\n' ;;
    *) return 1 ;;
  esac
}
identifier_of() { printf 'fixture-id\\n'; }
image_reads=0
printf '0\\n' > "$HOME/image-reads"
lsof() {
  case "$*" in
    *"-d txt -Fin"*)
      image_reads=$(cat "$HOME/image-reads")
      image_reads=$((image_reads + 1))
      printf '%s\\n' "$image_reads" > "$HOME/image-reads"
      printf 'i100\\nn%s\\n' "$BIN/ckdev-subc" ;;
    *"-Ftn"*) : ;;
  esac
}
sleep() { :; }
status=0
report_process fixture "$BIN/module" 123 fixture-id || status=$?
printf 'report-status=%s image-reads=%s\\n' "$status" "$(cat "$HOME/image-reads")"
''', home)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("running image is NOT the placed file (running inode 100, placed 200)", result.stdout)
            self.assertIn("report-status=1 image-reads=51", result.stdout)

    def test_report_rejects_zero_checks_unless_explicitly_not_run(self):
        with tempfile.TemporaryDirectory() as home:
            report_path = Path(home) / "contract.json"
            def check(case):
                report_path.write_text(json.dumps({"passed": True, "cases": [case]}))
                return self.run_shell('check_contract_report "$HOME/contract.json"', home)

            empty = {"case": "facts: agent.facts through core", "checks": [], "passed": True}
            result = check(empty)
            self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("zero checks without NOT RUN: facts: agent.facts through core", result.stderr)
            result = check({**empty, "not_run": ""})
            self.assertNotEqual(result.returncode, 0)
            result = check({**empty, "not_run": "The prerequisite flow did not run.", "passed": None})
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            result = check({**empty, "checks": [{"passed": True}]})
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_run_scope_probe_is_built_signed_and_configured_only_on_the_rig(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''guard_all_paths
DRY=1
binaries
modules
place_one runscope-probe /built/ckdev-runscope-probe "$BIN/ckdev-runscope-probe"
cmd_config
''', home)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("runscope-probe\tbasal\tckdev-runscope-probe\tckdev-runscope-probe", result.stdout)
            self.assertIn("ckdev-runscope-probe\tckdev-runscope-probe", result.stdout)
            self.assertIn('"ckdev-runscope-probe": {', result.stdout)
            self.assertIn('/bin/ckdev-runscope-probe"', result.stdout)
            self.assertIn("sign_hardened", result.stdout)
            self.assertIn("ckdev-runscope-probe   (script/signing.sh)", result.stdout)

    def test_build_uses_pinned_core_and_builds_standins_from_basal(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''guard_all_paths
DRY=1
repos() { printf 'basal\t%s\nprefrontal\t%s\ncingulate\t%s\nsubconscious\t%s\n' "$HOME" "$HOME" "$HOME" "$HOME"; }
git() { printf '%040d\n' 0; }
clone_at() { printf 'clone %s %s\n' "$1" "$3"; }
cargo_build() { printf 'build %s\n' "$*"; }
cmd_build --subc-rev subc-test-rev
binaries
''', home)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("prefrontal: 167cb3be4abd96a3417f6905755dc265e40b0ce5", result.stdout)
            self.assertIn("cingulate: b1a711dedd8f74777aafbf2840bfbd79464aaab5", result.stdout)
            self.assertIn("subconscious: subc-test-rev", result.stdout)
            self.assertIn("subc\tsubconscious\tck-subc-under-test\tckdev-subc", result.stdout)
            subc_builds = [line.split(" -p ")[1] for line in result.stdout.splitlines()
                           if line.startswith("build subconscious ")]
            self.assertEqual(subc_builds, [
                "subc-core --features test-support --bin ck-subc-under-test",
                "subc-core --bin ck",
                "ck-bus",
            ])
            self.assertIn("-p ck-bus -p ck-nats-server --bin ck-bus --bin ck-nats-server", result.stdout)
            self.assertIn("bash scripts/build-nats-engine.sh", result.stdout)
            prefrontal_builds = [line.split(" -p ")[1] for line in result.stdout.splitlines()
                                 if line.startswith("build prefrontal ")]
            self.assertEqual(prefrontal_builds, ["prefrontal-core-module --bin ck-prefrontal"])
            self.assertIn("-p basal-rig --bin ck-callosum-stub --bin ckdev-runscope-probe "
                          "--bin ckdev-broca-carrier --bin ckdev-routing-standin "
                          "--bin ckdev-repo-standin --bin ckdev-bus-trust --bin basal-rig-contract",
                          result.stdout)

    def test_broca_carrier_runs_only_as_the_isolated_runner(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''guard_all_paths
DRY=1
binaries
modules
place_one broca /built/ckdev-broca-carrier "$BIN/ckdev-broca-carrier"
cmd_config
''', home)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("broca\tbasal\tckdev-broca-carrier\tckdev-broca-carrier", result.stdout)
            self.assertIn("broca\tckdev-broca-carrier", result.stdout)
            self.assertIn('"broca": {', result.stdout)
            self.assertIn('/bin/ckdev-broca-carrier"', result.stdout)
            self.assertIn("ckdev-broca   (script/signing.sh)", result.stdout)

    def test_standins_are_signed_and_supervised_under_their_rig_ids(self):
        for fixture in ("routing-standin", "repo-standin"):
            with self.subTest(fixture=fixture), tempfile.TemporaryDirectory() as home:
                binary = f"ckdev-{fixture}"
                result = self.run_shell(f'''guard_all_paths
DRY=1
binaries
modules
place_one {fixture} /built/{binary} "$BIN/{binary}"
cmd_config
''', home)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn(f"{fixture}\tbasal\t{binary}\t{binary}", result.stdout)
                self.assertIn(f"{binary}\t{binary}", result.stdout)
                self.assertIn(f"{binary}   (script/signing.sh)", result.stdout)
                config_lines = [line.removeprefix("|   ") for line in result.stdout.splitlines()
                                if line.startswith("|   ")]
                config = json.loads("\n".join(line for line in config_lines
                                             if not line.lstrip().startswith("//")))
                standin = config["modules"][binary]
                self.assertTrue(standin["enabled"])
                self.assertTrue(standin["program"].endswith(f"/bin/{binary}"))

    def test_driver_fixture_token_is_private_exclusive_and_removed(self):
        with tempfile.TemporaryDirectory() as home:
            rig = Path(home) / "rig"
            env = {"BASAL_RIG_ROOT": str(rig)}
            body = 'guard_all_paths; mkdir -p "$RUNTIME_DIR"; create_driver_token'
            result = self.run_shell(body, home, env)
            self.assertEqual(result.returncode, 0)
            token = rig / "runtime" / "basal-driver-token"
            first = token.read_text()
            self.assertTrue(len(first) == 64 and all(c in "0123456789abcdef" for c in first))
            self.assertFalse(first in (result.stdout + result.stderr), "fixture token appeared in output")
            self.assertEqual(stat.S_IMODE(token.stat().st_mode), 0o600)
            result = self.run_shell(body, home, env)
            self.assertNotEqual(result.returncode, 0)
            self.assertTrue(token.read_text() == first, "a second driver changed the fixture token")
            result = self.run_shell('token_created=1; started=0; cleanup_rig_test', home, env)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertFalse(token.exists())
            result = self.run_shell(body, home, env)
            self.assertEqual(result.returncode, 0)
            self.assertTrue(token.read_text() != first, "a new run reused the fixture token")

    def test_exact_project_folder_requires_bound_approval(self):
        with tempfile.TemporaryDirectory() as home:
            expected = {"root": "/rig/project", "identity": "bound", "approval": {"state": "approved"}}
            for record, accepted in [
                (expected, True),
                ({**expected, "root": "/rig/other"}, False),
                ({**expected, "identity": "replaced"}, False),
                ({**expected, "approval": {"state": "unapproved"}}, False),
            ]:
                with self.subTest(record=record):
                    payload = json.dumps({"projectId": "pj-rig", "rootRecords": [record]})
                    result = self.run_shell(f"check_bound_approval pj-rig /rig/project <<'JSON'\n{payload}\nJSON", home)
                    self.assertEqual(result.returncode == 0, accepted, result.stderr)

    def test_build_preserves_repository_paths_with_spaces(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp).resolve()
            (home / 'source with spaces').mkdir()
            result = self.run_shell('''guard_all_paths
DRY=1
repos() { printf 'basal\t%s/source with spaces\n' "$HOME"; }
git() { printf '%040d\n' 0; }
clone_at() { printf '%s\n' "$2" > "$HOME/cloned"; }
cargo_build() { :; }
cmd_build --prefrontal-rev HEAD
''', home)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertEqual((home / 'cloned').read_text().strip(), str(home / 'source with spaces'))

    def test_dangling_symlink_cannot_redirect_a_rig_write(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp).resolve()
            root = home / 'Work/Projects/CortexKit-scratch/ckdev-flows'
            root.mkdir(parents=True)
            (root / 'bin').symlink_to(home / '.local/share/cortexkit/bin')
            result = self.run_shell('guard_all_paths', home)
            self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn('outside', result.stderr)

    def test_bad_staged_copy_leaves_the_placed_binary_unchanged(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp).resolve()
            root = home / 'Work/Projects/CortexKit-scratch/ckdev-flows'
            dest = root / 'bin/ckdev-basal'
            dest.parent.mkdir(parents=True)
            dest.write_bytes(b'previous verified binary')
            staged = home / 'staged'
            staged.write_bytes(b'bad binary')
            staged.with_suffix('.sha256').write_text('0' * 64 + '  staged\n')
            result = self.run_shell('''guard_all_paths
verify_hardened() { return 1; }
place_staged basal "$HOME/staged" "$BIN/ckdev-basal" ck-basal
''', home)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(dest.read_bytes(), b'previous verified binary')

    def test_config_failure_stops_its_temporary_daemon(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''guard_all_paths
guard_port_free() { :; }; daemon_pid() { :; }
prepare_bus() { bus_system_account=fixture-account; }
configure_bus_grants() { :; }
write_file() { /bin/cat > /dev/null; }
rig_auth() { :; }
start_rig() { touch "$HOME/running"; }
cmd_stop() { rm -f "$HOME/running"; }
configure_live() { die "deliberate fixture failure"; }
cmd_config
''', home)
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse((Path(home) / 'running').exists())

    def test_copy_stage_copies_and_verifies_the_stage_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp).resolve()
            stage = home / "basal-0123456789ab"
            stage.mkdir()
            files = {
                "ck-basal": b"basal staged bytes",
                "ck-basal-worker": b"worker staged bytes",
                "card.md": b"deployment card\n",
                "revision": b"0123456789abcdef\n",
            }
            for name, content in files.items():
                (stage / name).write_bytes(content)
            for name in ("ck-basal", "ck-basal-worker"):
                digest = hashlib.sha256(files[name]).hexdigest()
                (stage / f"{name}.sha256").write_text(f"{digest}  {name}\n")

            root = home / "scratch" / "ckdev-flows"
            result = self.run_shell(
                'guard_all_paths; cmd_copy_stage "$HOME/basal-0123456789ab"', home,
                {"BASAL_RIG_ROOT": str(root)},
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            copied = root / "stages" / stage.name
            for name, content in files.items():
                self.assertEqual((copied / name).read_bytes(), content)
            for name in ("ck-basal", "ck-basal-worker"):
                self.assertEqual(
                    (copied / f"{name}.sha256").read_text(),
                    (stage / f"{name}.sha256").read_text(),
                )

    def test_copy_stage_refuses_tampered_sha256(self):
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp).resolve()
            stage = home / "basal-tampered"
            stage.mkdir()
            for name, content in (("ck-basal", b"basal"), ("ck-basal-worker", b"worker")):
                (stage / name).write_bytes(content)
                digest = hashlib.sha256(content).hexdigest()
                (stage / f"{name}.sha256").write_text(f"{digest}  {name}\n")
            (stage / "ck-basal.sha256").write_text("0" * 64 + "  ck-basal\n")
            (stage / "card.md").write_text("card\n")
            (stage / "revision").write_text("revision\n")

            root = home / "scratch" / "ckdev-flows"
            result = self.run_shell(
                'guard_all_paths; cmd_copy_stage "$HOME/basal-tampered"', home,
                {"BASAL_RIG_ROOT": str(root)},
            )
            self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("fails its SHA-256 sidecar", result.stderr)
            self.assertFalse((root / "stages" / stage.name).exists())

    def run_shell(self, code, home, extra_env=None):
        env = {**os.environ, "HOME": str(home)}
        env.pop("BASAL_RIG_ROOT", None)
        env.update(extra_env or {})
        return subprocess.run(
            ["/bin/sh", "-c", HELPERS + "\n" + code, str(SCRIPT)],
            env=env,
            text=True,
            capture_output=True,
            check=False,
        )

    def test_all_rig_files_use_development_names_with_basal_signing_identities(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''
guard_all_paths
binaries
DRY=1
place_one basal /built/ck-basal "$BIN/ckdev-basal"
place_one basal-worker /built/ck-basal-worker "$BIN/ckdev-basal-worker"
place_staged basal /stage/ck-basal "$BIN/ckdev-basal" ck-basal
place_staged basal-worker /stage/ck-basal-worker "$BIN/ckdev-basal-worker" ck-basal-worker
basal_identifier ck-basal
basal_identifier ck-basal-worker
''', home)
            self.assertEqual(result.returncode, 0, result.stderr)
            rows = [line.split("\t") for line in result.stdout.splitlines() if "\t" in line]
            self.assertTrue(rows)
            self.assertTrue(all(row[3].startswith("ckdev-") for row in rows), rows)
            placed = {row[0]: row[3] for row in rows}
            self.assertEqual(placed["basal"], "ckdev-basal")
            self.assertEqual(placed["basal-worker"], "ckdev-basal-worker")
            self.assertIn("verify_hardened", result.stdout)
            self.assertIn("ckdev-basal ck-basal", result.stdout)
            self.assertIn("ckdev-basal-worker ck-basal-worker", result.stdout)
            self.assertTrue(result.stdout.endswith("ck-basal\nck-basal-worker\n"))

    def test_credential_inventory_requires_openai_and_exact_bus_roots(self):
        with tempfile.TemporaryDirectory() as home:
            inventory = Path(home) / "inventory"
            code = 'rig_auth() { /bin/cat "$HOME/inventory"; }; verify_credential_inventory'
            header = "STATE          VER   CREDENTIAL  CATEGORIES  PROVIDERS\n"
            valid = "active v1 apikey:openai llm-provider openai\n"
            bus = (
                "active v1 signing:ck-bus-account:1 signing -\n"
                "active v1 signing:ck-bus-operator-signer:1 signing -\n"
                "active v1 signing:ck-bus-sysaccount:1 signing -\n"
            )
            for rows, expected in [(valid + bus, 0), (bus, 1), (valid + bus + valid, 1),
                                   (valid.replace("openai\n", "-\n") + bus, 1),
                                   (valid + bus.replace("active", "retired", 1), 1)]:
                inventory.write_text(header + rows + "\n")
                result = self.run_shell(code, home)
                self.assertEqual(result.returncode, expected, result.stderr)

    def test_auth_dry_runs_name_all_three_rig_paths_without_reading_payload(self):
        with tempfile.TemporaryDirectory() as home:
            code = 'guard_all_paths; DRY=1; rig_auth status; cmd_credential --key-file "$RIG_HOME/.secrets/key with spaces"'
            result = self.run_shell(code, home)
            self.assertEqual(result.returncode, 0, result.stderr)
            for line in result.stdout.splitlines():
                if " auth " in line:
                    self.assertIn(f"--data-dir {home}/Work/Projects/CortexKit-scratch/ckdev-flows/data/cortexkit/claustrum", line)
                    self.assertIn(f"--key-path {home}/Work/Projects/CortexKit-scratch/ckdev-flows/config/claustrum/master.key", line)
                    self.assertIn(f"--subc {home}/Work/Projects/CortexKit-scratch/ckdev-flows/runtime/subc-connection.json", line)
            self.assertIn("--provider-id openai", result.stdout)
            self.assertIn("--payload-file", result.stdout)
            self.assertIn("key with spaces", result.stdout)

    def test_auth_refuses_a_final_key_symlink_outside_the_rig(self):
        with tempfile.TemporaryDirectory() as tmp:
            # Resolve the temp dir first: on macOS it sits under /var, a
            # symlink to /private/var, and an unresolved home would be refused
            # for that reason alone, so the test couldn't tell whether the
            # check follows the key file's own symlink.
            home = os.path.realpath(tmp)
            key = Path(home) / "Work/Projects/CortexKit-scratch/ckdev-flows/config/claustrum/master.key"
            key.parent.mkdir(parents=True)
            key.symlink_to(Path(home) / "outside-master.key")
            result = self.run_shell("guard_all_paths; DRY=1; rig_auth status", home)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("auth path resolves outside the rig", result.stderr)
            self.assertNotIn(" auth status ", result.stdout)

    def test_config_grants_after_daemon_starts_without_fetching_catalog(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''
guard_all_paths
guard_port_free() { :; }; daemon_pid() { :; }
prepare_bus() { bus_system_account=fixture-account; }
configure_bus_grants() { :; }
write_file() { /bin/cat > /dev/null; }
ready=0
start_rig() { ready=1; }
cmd_stop() { ready=0; }
rig_auth() {
  [ "$1" = bootstrap ] || [ "$ready" = 1 ] || return 1
  if [ "$1" = grants ]; then
    printf '%s\\n' 'KIND PRINCIPAL SELECTOR KIND SELECTOR OP REACHES GRANTED' \
      'reserved ckbus exact signing:ck-bus-account:1 read 1 timestamp' \
      'reserved ckbus exact signing:ck-bus-account:1 sign 1 timestamp' \
      'reserved ckbus exact signing:ck-bus-operator-signer:1 read 1 timestamp' \
      'reserved ckbus exact signing:ck-bus-operator-signer:1 sign 1 timestamp' \
      'reserved ckbus exact signing:ck-bus-sysaccount:1 read 1 timestamp' \
      'reserved ckbus exact signing:ck-bus-sysaccount:1 sign 1 timestamp'
  else
    printf '%s\\n' "$*"
  fi
}
rig_env() { printf 'unexpected live command: %s\\n' "$*" >&2; return 1; }
cmd_config
[ "$ready" = 0 ]
''', home)
            self.assertEqual(result.returncode, 0, result.stderr)
            grants = [line for line in result.stdout.splitlines() if line.startswith("grant ")]
            self.assertEqual(grants, [
                "grant --principal reserved:broca --selector-kind exact --selector apikey:openai --operation read",
            ])

    def test_config_prepares_bus_keys_and_grants_only_while_daemon_is_up(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''guard_all_paths
guard_port_free() { :; }; daemon_pid() { :; }
write_file() { /bin/cat > /dev/null; }
ready=0
start_rig() {
  [ "$3" = bootstrap ] || return 1
  ready=1
  printf 'start mode=%s\\n' "$3" >> "$HOME/vault-calls"
}
cmd_stop() { ready=0; }
rig_auth() {
  if [ "$1" = bootstrap ]; then
    printf 'already provisioned (key_id 1e8e30cf2b9313ad); nothing to do\\n'
    return 0
  fi
  [ "$ready" = 1 ] || {
    printf 'vault operation without a daemon: %s\\n' "$*" >&2
    return 1
  }
  printf '%s ready=%s\\n' "$*" "$ready" >> "$HOME/vault-calls"
  case "$1" in
    public-key)
      [ "$3" = signing:ck-bus-operator-signer:1 ] || return 1
      printf 'public_key_hex %064d\\n' 7 ;;
    mint-signing-key)
      case "$3" in
        signing:ck-bus-sysaccount:1) printf 'public_key_hex %064d\\n' 8 ;;
        signing:ck-bus-account:1) printf 'public_key_hex %064d\\n' 9 ;;
        *) return 1 ;;
      esac ;;
    grants) printf 'no grants\\n' ;;
    grant) : ;;
    *) return 1 ;;
  esac
}
rig_env() {
  [ "$ready" = 1 ] || return 1
  printf 'trust ready=%s\\n' "$ready" >> "$HOME/vault-calls"
  printf '%s\\n' "{\\"CKBUS_NATS_URL\\":\\"nats://127.0.0.1:$NATS_PORT\\",\\"CKBUS_OPERATOR_JWT\\":\\"$NATS_OPERATOR\\",\\"CKBUS_SYSTEM_ACCOUNT\\":\\"A-rig\\"}"
}
cmd_config
[ "$ready" = 0 ]
/bin/cat "$HOME/vault-calls"
''', home)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("already provisioned (key_id 1e8e30cf2b9313ad); nothing to do", result.stdout)
            calls = (Path(home) / "vault-calls").read_text().splitlines()
            self.assertEqual(calls[0], "start mode=bootstrap")
            key_calls = [line for line in calls if line.startswith(("public-key", "mint-signing-key"))]
            self.assertEqual(len(key_calls), 5)  # one existing read, two misses and two mints
            self.assertTrue(all(line.endswith("ready=1") for line in key_calls), key_calls)
            self.assertFalse(any(line.startswith("mint-signing-key --id signing:ck-bus-operator-signer:1") for line in calls))
            self.assertEqual(sum(line.startswith("mint-signing-key") for line in calls), 2)
            self.assertIn("trust ready=1", calls)

    def test_grant_plan_is_exact_and_idempotent(self):
        with tempfile.TemporaryDirectory() as home:
            inventory = Path(home) / "grants"
            code = '/bin/cat "$HOME/grants" | missing_grants'
            inventory.write_text("no grants\n")
            result = self.run_shell(code, home)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.splitlines(), [
                "broca|exact|apikey:openai|read",
                "ckbus|exact|signing:ck-bus-account:1|read",
                "ckbus|exact|signing:ck-bus-account:1|sign",
                "ckbus|exact|signing:ck-bus-operator-signer:1|read",
                "ckbus|exact|signing:ck-bus-operator-signer:1|sign",
                "ckbus|exact|signing:ck-bus-sysaccount:1|read",
                "ckbus|exact|signing:ck-bus-sysaccount:1|sign",
            ])
            valid = ("KIND PRINCIPAL SELECTOR KIND SELECTOR OP REACHES GRANTED\n"
                     "reserved broca exact apikey:openai read 1 timestamp\n"
                     "reserved ckbus exact signing:ck-bus-account:1 read 1 timestamp\n"
                     "reserved ckbus exact signing:ck-bus-account:1 sign 1 timestamp\n"
                     "reserved ckbus exact signing:ck-bus-operator-signer:1 read 1 timestamp\n"
                     "reserved ckbus exact signing:ck-bus-operator-signer:1 sign 1 timestamp\n"
                     "reserved ckbus exact signing:ck-bus-sysaccount:1 read 1 timestamp\n"
                     "reserved ckbus exact signing:ck-bus-sysaccount:1 sign 1 timestamp\n")
            inventory.write_text(valid)
            result = self.run_shell(code, home)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout, "")
            inventory.write_text(valid + "reserved broca category llm-provider read 1 timestamp\n")
            result = self.run_shell(code, home)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("unexpected grants", result.stderr)

    def test_prepare_bus_uses_live_keys_and_validates_generated_environment(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''guard_all_paths
rig_auth() {
  [ "${ready:-1}" = 1 ] || return 1
  printf '%s\\n' "$*" >> "$HOME/auth-calls"
  case "$1" in
    public-key)
      [ "$3" != signing:ck-bus-operator-signer:1 ] || return 1
      printf 'public_key_hex %064d\\n' 0 ;;
    mint-signing-key) printf 'public_key_hex %064d\\n' 1 ;;
    *) return 1 ;;
  esac
}
rig_env() {
  printf '%s\\n' "$*" > "$HOME/trust-argv"
  printf '%s\\n' "{\\"CKBUS_NATS_URL\\":\\"nats://127.0.0.1:$NATS_PORT\\",\\"CKBUS_OPERATOR_JWT\\":\\"$NATS_OPERATOR\\",\\"CKBUS_SYSTEM_ACCOUNT\\":\\"A-rig\\"}"
}
prepare_bus
printf 'account=%s\\nsigner=%s\\nsysaccount=%s\\n' "$bus_system_account" "$signer_pub" "$sysaccount_pub"
/bin/cat "$HOME/auth-calls" "$HOME/trust-argv"
''', home)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            lines = result.stdout.splitlines()
            self.assertEqual(lines[:3], ["account=A-rig", f"signer={1:064d}", f"sysaccount={0:064d}"])
            self.assertEqual(sum(line.startswith("mint-signing-key") for line in lines), 1)
            self.assertIn("mint-signing-key --id signing:ck-bus-operator-signer:1", lines)
            self.assertFalse(any(line.startswith("mint-signing-key --id signing:ck-bus-sysaccount") for line in lines))
            trust = next(line for line in lines if line.startswith(str(Path(home)) + "/"))
            self.assertIn("--port 8792 --monitor-port 8793", trust)

    def test_bus_grant_phase_does_not_grant_the_openai_key(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''
rig_auth() {
  if [ "$1" = grants ]; then
    printf 'no grants\\n'
  else
    printf '%s\\n' "$*" >> "$HOME/offline-grants"
  fi
}
configure_bus_grants
/bin/cat "$HOME/offline-grants"
''', home)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            grants = result.stdout.splitlines()
            self.assertEqual(len(grants), 6)
            self.assertTrue(all("--principal reserved:ckbus " in line for line in grants), grants)
            self.assertFalse(any("apikey:openai" in line for line in grants))

    def test_live_contract_receives_the_registered_isolated_project_root(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''
guard_all_paths
date() { printf '%s\n' 20260101T000000Z; }
daemon_pid() { :; }; guard_port_free() { :; }; cmd_stop() { :; }
start_rig() {
  [ "$2" = project ] || return 1
  printf 'approve\napprove\n' | cmp - "$OPERATOR_SCRIPT" || return 1
  mkdir -p "$RESULTS/$1"
  touch "$HOME/started"
}
write_manifest() { mkdir -p "$RESULTS/$1"; }
basal_mode() { printf '%s\n' rig-build; }
registered="$RIG_HOME/registered folders/basal-rig-20260101t000000z"
mkdir -p "$(dirname "$registered")"
ln -s "$RIG_HOME/registered folders" "$PROJECTS"
rig_projects() {
  case "$1 $2" in
    'projects register')
      [ -f "$HOME/started" ] && [ "$4" = "$registered" ] || return 1
      python3 - "$3" "$4" <<'PY' > "$dir/operator-events.jsonl"
import json, sys
name, root = sys.argv[1:]
print(json.dumps({"event": "prompt_shown", "text": f'approve a request from Fonsos and Projects: Register and approve project "{name}": "{root}" (requested by a local program)'}))
print(json.dumps({"event": "provider_returned", "result": "approved"}))
PY
      ;;
    'projects resolve') printf '%s\n' '{"projectId":"pj_fixture","projectName":"fixture"}' ;;
    'workspaces assign') [ "$3:$4" = pj_fixture:basal-rig ] || return 1 ;;
    'projects trust')
      [ "$3" = "$(physical "$registered")" ] || return 1
      printf '{"projectId":"pj_fixture","rootRecords":[{"root":"%s","identity":"bound","approval":{"state":"approved"}}]}\n' "$3" ;;
    *) return 1 ;;
  esac
}
CONTRACT="$RIG/ckdev-contract"
printf '#!/bin/sh\nexit 0\n' > "$CONTRACT"
chmod 755 "$CONTRACT"
rig_env() {
  printf '%s\n' "$@" > "$RIG/captured-argv"
  printf '%s\n' '{"event":"prompt_shown","text":"approve a request from Approvals: Approve the request shown in Alfonso (requested by Alfonso)"}' '{"event":"provider_returned","result":"approved"}' >> "$dir/operator-events.jsonl"
  printf '%s\n' '{"passed":true,"cases":[{"case":"fixture","checks":[{"passed":true}],"evidence":{"presence_answer":{"request":{"elicitationId":"el_test","choiceId":"allow"},"reply":{"ok":{"ok":true,"elicitation":{"elicitationId":"el_test","answeredChoiceId":"allow","presence":"verified"}}}}}}]}' > "$dir/contract.json"
}
cmd_test --ongoing-agent agent_example
''', home)
            self.assertEqual(result.returncode, 0, result.stderr)
            rig = Path(home) / "Work/Projects/CortexKit-scratch/ckdev-flows"
            args = (rig / "captured-argv").read_text().splitlines()
            self.assertEqual(args[args.index("--rig-root") + 1], str(rig))
            self.assertEqual(args[args.index("--project-id") + 1], "pj_fixture")
            self.assertEqual(args[args.index("--ongoing-agent") + 1], "agent_example")
            self.assertEqual(args[args.index("--project-root") + 1],
                             str((rig / "home/registered folders/basal-rig-20260101t000000z").resolve()))
            self.assertEqual((rig / "runtime/operator-script").read_bytes(), b"approve\napprove\n")

    def test_operator_events_reject_unexpected_missing_or_unapproved_prompts(self):
        with tempfile.TemporaryDirectory() as home:
            rig = Path(home) / "Work/Projects/CortexKit-scratch/ckdev-flows"
            log = rig / "results/sample/operator-events.jsonl"
            log.parent.mkdir(parents=True)
            text = 'approve a request from Fonsos and Projects: Register and approve project "basal-rig-sample": "~/projects/basal-rig-sample" (requested by a local program)'
            prompt = {"event": "prompt_shown", "text": text}
            approved = {"event": "provider_returned", "result": "approved"}
            shell = 'guard_all_paths; check_project_operator_events "$RESULTS/sample/operator-events.jsonl" "$PROJECTS/basal-rig-sample"'
            missing = self.run_shell(shell, home)
            self.assertNotEqual(missing.returncode, 0)
            self.assertIn("cannot read operator events", missing.stderr)
            for events, error in (
                ([prompt, approved], None),
                ([], "expected exactly one project prompt"),
                ([prompt, approved, prompt, approved], "expected exactly one project prompt"),
                ([dict(prompt, text=text.replace("~/projects/", "~/somewhere-else/")), approved],
                 "unexpected operator prompt"),
                ([prompt, dict(approved, result="unavailable")], "did not approve"),
                ([prompt, {"event": "withdraw", "reason": "timeout"}], "did not approve"),
            ):
                with self.subTest(events=events):
                    log.write_text("".join(json.dumps(event) + "\n" for event in events))
                    result = self.run_shell(shell, home)
                    if error is None:
                        self.assertEqual(result.returncode, 0, result.stderr)
                    else:
                        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                        self.assertIn(error, result.stderr)

    def test_card_operator_events_require_exact_prompts_and_verified_answers(self):
        with tempfile.TemporaryDirectory() as home:
            rig = Path(home) / "Work/Projects/CortexKit-scratch/ckdev-flows"
            result_dir = rig / "results/sample"
            result_dir.mkdir(parents=True)
            log = result_dir / "operator-events.jsonl"
            report = result_dir / "contract.json"
            project = {"event": "prompt_shown", "text": 'approve a request from Fonsos and Projects: Register and approve project "basal-rig-sample": "~/projects/basal-rig-sample" (requested by a local program)'}
            card = {"event": "prompt_shown", "text": "approve a request from Approvals: Approve the request shown in Alfonso (requested by Alfonso)"}
            approved = {"event": "provider_returned", "result": "approved"}
            expected = [project, approved, card, approved]
            shell = ('guard_all_paths; check_project_operator_events '
                     '"$RESULTS/sample/operator-events.jsonl" "$PROJECTS/basal-rig-sample" '
                     '"$RESULTS/sample/contract.json" 1')
            for events, presence, card_id, error in (
                (expected, "verified", "el_1", None),
                (expected + [card, approved], "verified", "el_1", "exactly 1 card prompts"),
                (expected[:2], "verified", "el_1", "exactly 1 card prompts"),
                ([project, approved, dict(card, text="unexpected"), approved], "verified", "el_1", "unexpected presence prompt"),
                ([project, approved, dict(card, text=card["text"].replace("by Alfonso", "by a local program")), approved], "verified", "el_1", "unexpected presence prompt"),
                ([project, approved, card, dict(approved, result="declined")], "verified", "el_1", "did not approve card"),
                (expected, None, "el_1", "missing verified presence"),
                (expected, "verified", "el_other", "missing verified presence"),
            ):
                with self.subTest(events=events, presence=presence, card_id=card_id):
                    log.write_text("".join(json.dumps(event) + "\n" for event in events))
                    report.write_text(json.dumps({"cases": [{"evidence": {"presence_answer": {
                        "request": {"elicitationId": "el_1", "choiceId": "allow"},
                        "reply": {"ok": {"ok": True, "elicitation": {
                            "elicitationId": card_id, "answeredChoiceId": "allow", "presence": presence,
                        }}},
                    }}}]}))
                    result = self.run_shell(shell, home)
                    if error is None:
                        self.assertEqual(result.returncode, 0, result.stderr)
                    else:
                        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                        self.assertIn(error, result.stderr)

    def test_contract_refuses_to_use_an_already_running_daemon(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''
guard_all_paths
daemon_pid() { printf '%s\n' 123; }
ensure_project() { touch "$HOME/unexpected-project"; }
mkdir -p "$(dirname "$CONTRACT")"
printf '#!/bin/sh\nexit 0\n' > "$CONTRACT"
chmod +x "$CONTRACT"
cmd_test
''', home)
            self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("needs a fresh test daemon; run stop first", result.stderr)
            self.assertFalse((Path(home) / "unexpected-project").exists())

    def test_passing_contract_stops_its_temporary_daemon_and_reports_success(self):
        # The system temp directory, like the other rig tests: target/ may be
        # a symlink to a removable volume, which the rig refuses as a root.
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''
guard_all_paths
date() { printf '%s\\n' 20260101T000000Z; }
daemon_pid() { :; }
guard_port_free() { :; }
cmd_stop() { rm -f "$HOME/running"; }
ensure_project() { touch "$HOME/running"; printf '%s\\t%s\\n' pj_fixture "$PROJECTS/fixture"; }
check_project_operator_events() { printf 'check\n' >> "$HOME/test-order"; }
write_manifest() { mkdir -p "$RESULTS/$1"; }
basal_mode() { printf '%s\\n' rig-build; }
mkdir -p "$RIG" "$RUNTIME_DIR"
touch "$KILL_FILE"
CONTRACT="$RIG/ckdev-contract"
printf '#!/bin/sh\\nexit 0\\n' > "$CONTRACT"
chmod 755 "$CONTRACT"
rig_env() {
  [ -f "$HOME/running" ] || return 9
  printf 'driver\n' >> "$HOME/test-order"
  printf '%s\\n' '{"passed":true,"cases":[{"case":"fixture","checks":[{"passed":true}]}]}' > "$dir/contract.json"
}
cmd_test
''', home)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("the contract suite passed", result.stdout)
            self.assertEqual((Path(home) / "test-order").read_text().splitlines(),
                             ["check", "driver", "check"])
            self.assertFalse((Path(home) / "running").exists())
            runtime = Path(home) / "Work/Projects/CortexKit-scratch/ckdev-flows/runtime"
            self.assertFalse((runtime / "basal-kill-at").exists())

    def test_package_selector_reaches_the_live_contract(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''
guard_all_paths
date() { printf '%s\n' 20260101T000000Z; }
daemon_pid() { :; }; guard_port_free() { :; }; cmd_stop() { :; }
ensure_project() { printf '%s\t%s\n' pj_fixture "$PROJECTS/fixture"; }
check_project_operator_events() { :; }
write_manifest() { mkdir -p "$RESULTS/$1"; }
basal_mode() { printf '%s\n' rig-build; }
mkdir -p "$RIG"
CONTRACT="$RIG/ckdev-contract"
printf '#!/bin/sh\nexit 0\n' > "$CONTRACT"
chmod 755 "$CONTRACT"
rig_env() {
  printf '%s\n' "$@" > "$RIG/captured-argv"
  printf '%s\n' '{"passed":true,"cases":[{"case":"fixture","checks":[{"passed":true}]}]}' > "$dir/contract.json"
}
cmd_test --packages
''', home)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            rig = Path(home) / "Work/Projects/CortexKit-scratch/ckdev-flows"
            args = (rig / "captured-argv").read_text().splitlines()
            self.assertEqual(args.count("--packages"), 1)
            self.assertNotIn("--models", args)
            dry = self.run_shell('DRY=1; cmd_test --packages', home)
            self.assertEqual(dry.returncode, 0, dry.stderr)
            self.assertIn("--packages (only setup, packages and cleanup; other groups not run)", dry.stdout)
            counts = self.run_shell('card_presence_count 1 rig-build; card_presence_count 0 staged; card_presence_count 0 rig-build', home)
            self.assertEqual(counts.stdout.splitlines(), ["2", "7", "9"])

    def test_core_revision_comes_from_the_manifest_and_must_match(self):
        with tempfile.TemporaryDirectory() as home:
            manifest = Path(home) / "manifest.json"
            manifest.write_text(json.dumps({"manifest": {"provenance": {"build_git_sha": "expected"}}}))
            good = self.run_shell('/bin/cat "$HOME/manifest.json" | core_revision expected', home)
            self.assertEqual(good.returncode, 0, good.stderr)
            self.assertEqual(good.stdout.strip(), "expected")
            bad = self.run_shell('/bin/cat "$HOME/manifest.json" | core_revision other', home)
            self.assertNotEqual(bad.returncode, 0)
            self.assertIn("does not match", bad.stderr)

    def test_stack_manifest_records_the_standin_without_a_routing_config(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''guard_all_paths
mkdir -p "$BIN" "$(dirname "$STACK")"
printf 'header\\nprefrontal\\t/fixture\\tHEAD\\tsample-core\\n' > "$STACK"
for file in $(binaries | cut -f4); do touch "$BIN/$file"; done
git() { printf 'sample-core\\n'; }
rig_env() { printf '%s\\n' '{"manifest":{"provenance":{"build_git_sha":"sample-core"}}}'; }
identifier_of() { basename "$1"; }
write_manifest sample
/bin/cat "$RESULTS/sample/stack.json"
''', home)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            manifest = json.loads(result.stdout.split("\n", 1)[1])
            self.assertNotIn("routing", manifest)
            binary = next(b for b in manifest["binaries"] if b["name"] == "routing-standin")
            self.assertEqual(binary["repository"], "basal")
            self.assertEqual(binary["identifier"], "ckdev-routing-standin")

    def test_real_cingulate_is_pinned_placed_and_configured_in_the_isolated_rig(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''
guard_all_paths
DRY=1
binaries
modules
cmd_config
''', home)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("cingulate\tcingulate\tck-cingulate\tckdev-cingulate", result.stdout)
            self.assertIn("cingulate\tckdev-cingulate", result.stdout)
            self.assertIn(f'"program": "{home}/Work/Projects/CortexKit-scratch/ckdev-flows/bin/ckdev-cingulate"', result.stdout)
            self.assertIn('"BASAL_RIG_RETAIN_DETAIL": "1"', result.stdout)
            self.assertIn('"flow_scope_authority_owners": ["basal"]', result.stdout)
        self.assertIn("cingulate_rev=b1a711dedd8f74777aafbf2840bfbd79464aaab5", HELPERS)

    def test_bus_is_built_placed_and_configured_with_isolated_trust(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''guard_all_paths
DRY=1
binaries
modules
place_one bus /built/ck-bus "$BIN/ckdev-bus"
place_one nats-server /built/ck-nats-server "$BIN/ckdev-nats-server"
place_one nats-engine /built/ck-nats-engine "$BIN/ckdev-nats-engine"
place_one bus-trust /built/ckdev-bus-trust "$BIN/ckdev-bus-trust"
cmd_config
''', home)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            rig = Path(home) / "Work/Projects/CortexKit-scratch/ckdev-flows"
            self.assertIn("bus\tsubconscious\tck-bus\tckdev-bus", result.stdout)
            self.assertIn("nats-server\tsubconscious\tck-nats-server\tckdev-nats-server", result.stdout)
            self.assertIn("nats-engine\tsubconscious\tck-nats-engine\tckdev-nats-engine", result.stdout)
            self.assertIn("bus-trust\tbasal\tckdev-bus-trust\tckdev-bus-trust", result.stdout)
            self.assertIn("nats-server\tckdev-nats-server", result.stdout)
            self.assertIn("ckbus\tckdev-bus", result.stdout)
            self.assertIn(f"--nats-dir {rig}/data/cortexkit/nats-server", result.stdout)
            config_lines = [line.removeprefix("|   ") for line in result.stdout.splitlines()
                            if line.startswith("|   ")]
            config = json.loads("\n".join(line for line in config_lines
                                         if not line.lstrip().startswith("//")))
            nats = config["modules"]["nats-server"]
            self.assertTrue(nats["reserved"])
            self.assertEqual(nats["args"], [
                "-c", str(rig / "data/cortexkit/nats-server/server.conf"),
                "--engine", str(rig / "bin/ckdev-nats-engine"),
                "--subc", str(rig / "runtime/subc-connection.json"),
            ])
            bus = config["modules"]["ckbus"]
            self.assertTrue(bus["reserved"])
            self.assertEqual(bus["env"]["CKBUS_NATS_URL"], "nats://127.0.0.1:8792")
            self.assertEqual(bus["env"]["CKBUS_OPERATOR_JWT"],
                             str(rig / "data/cortexkit/nats-server/operator.jwt"))
            self.assertEqual(bus["env"]["CKBUS_SYSTEM_ACCOUNT"], "DRY_RUN_SYSTEM_ACCOUNT")
            self.assertIn("subc_rev=22ef7ec20620073b8118971508b42c4d3d07460e", HELPERS)

    def test_bus_start_requires_generated_trust_and_exact_loopback_listeners(self):
        with tempfile.TemporaryDirectory() as home:
            rig = Path(home) / "Work/Projects/CortexKit-scratch/ckdev-flows"
            nats = rig / "data/cortexkit/nats-server"
            nats.mkdir(parents=True)
            (nats / "operator.jwt").write_text("rig operator\n")
            (nats / "system_account").write_text("A-rig\n")
            conf = nats / "server.conf"
            conf.write_text(
                'listen: "127.0.0.1:8792"\nhttp: "127.0.0.1:8793"\n'
                f'  store_dir: "{nats}/js"\noperator: "{nats}/operator.jwt"\n'
                f'  dir: "{nats}/jwt"\n'
            )
            result = self.run_shell("guard_all_paths; require_bus_trust", home)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            conf.write_text('listen: "0.0.0.0:8792"\nhttp: "127.0.0.1:8793"\n')
            result = self.run_shell("guard_all_paths; require_bus_trust", home)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("loopback client listener", result.stderr)

    def test_bus_port_guard_covers_client_and_monitor(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''
port_listener() { if [ "$1" = 8793 ]; then printf '25910\n'; fi; }
guard_port_free
''', home)
            self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("refusing: port 8793 is already taken by pid 25910", result.stderr)

    def test_bus_readiness_uses_live_modules_and_health_status(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell('''
rig_ck() {
  printf '%s\n' "$4" >> "$HOME/bus-modules"
  printf '%s\n' '{"module":{"live":true},"health":{"status":"ok"}}'
}
wait_for_bus_ready "$HOME/daemon.log"
/bin/cat "$HOME/bus-modules"
''', home)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertEqual(result.stdout.splitlines()[-2:], ["nats-server", "ckbus"])

    def test_only_entorhinal_exposes_root_records_for_hire(self):
        with tempfile.TemporaryDirectory() as home:
            result = self.run_shell("guard_all_paths; DRY=1; cmd_config", home)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            config_lines = [line.removeprefix("|   ") for line in result.stdout.splitlines()
                            if line.startswith("|   ")]
            config = json.loads("\n".join(line for line in config_lines
                                         if not line.lstrip().startswith("//")))
            modules_with_root_records = {
                module: settings["env"]["ENTORHINAL_ROOT_RECORDS"]
                for module, settings in config["modules"].items()
                if "ENTORHINAL_ROOT_RECORDS" in settings["env"]
            }
            self.assertEqual(modules_with_root_records, {"entorhinal": "1"})


if __name__ == "__main__":
    unittest.main(verbosity=2)
