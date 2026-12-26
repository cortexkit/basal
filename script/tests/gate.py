"""Selection and snapshot contracts for the local/remote gate boundary."""

from contextlib import contextmanager
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from script import gate_support as gate
# script/gate.sh names this suite explicitly; import the shared EXIT-trap
# checks so its fast lane runs them as well as unittest discovery.
from script.tests.exit_traps import ScriptExitTrapTests


@contextmanager
def in_directory(path):
    old = Path.cwd()
    os.chdir(path)
    try:
        yield
    finally:
        os.chdir(old)


class GateTests(unittest.TestCase):
    def setUp(self):
        self.manifest = {"workspace": {"dependencies": {"shared": {"package": "base", "path": "crates/base"}}}}
        self.packages = {
            "base": (Path("crates/base"), {}),
            "consumer": (Path("crates/consumer"), {"dependencies": {"shared": {"workspace": True}}}),
            "leaf": (Path("crates/leaf"), {"target": {"cfg(windows)": {"dev-dependencies": {"consumer": {"path": "../consumer"}}}}}),
            "other": (Path("crates/other"), {}),
        }

    def test_changed_crate_includes_transitive_and_target_dependents(self):
        self.assertEqual(
            gate.select_packages(self.manifest, self.packages, {"crates/base/src/lib.rs"}),
            ["base", "consumer", "leaf"],
        )

    def test_leaf_does_not_select_unrelated_packages(self):
        self.assertEqual(
            gate.select_packages(self.manifest, self.packages, {"crates/leaf/src/lib.rs"}), ["leaf"]
        )

    def test_global_deleted_unknown_and_empty_changes_select_workspace(self):
        for paths in ({"Cargo.lock"}, {"script/gate.sh"}, {"crates/deleted/Cargo.toml"}, set()):
            with self.subTest(paths=paths):
                self.assertEqual(gate.select_packages(self.manifest, self.packages, paths), sorted(self.packages))

    def test_workspace_flag_overrides_leaf_selection(self):
        self.assertEqual(
            gate.select_packages(self.manifest, self.packages, {"crates/leaf/src/lib.rs"}, True), sorted(self.packages)
        )

    def test_worker_selects_testkit_artifact_consumers(self):
        packages = {
            "basal-worker": (Path("crates/basal-worker"), {}),
            "basal-testkit": (Path("crates/basal-testkit"), {}),
            "consumer": (Path("crates/consumer"), {"dev-dependencies": {"basal-testkit": "*"}}),
        }
        self.assertEqual(
            gate.select_packages(self.manifest, packages, {"crates/basal-worker/src/main.rs"}),
            ["basal-testkit", "basal-worker", "consumer"],
        )

    def test_macos_lane_is_path_conditional(self):
        for filename in ("crates/basal-worker/sandbox/macos/mod.rs", "crates/x/src/os_macos.rs", "script/sign-worker.sh", "crates/basal-worker/sandbox/worker.sb", "crates/basal-module/src/process.rs", "script/flows-rig.sh", "Cargo.lock"):
            self.assertTrue(gate.macos_paths_changed({filename}), filename)
        self.assertFalse(gate.macos_paths_changed({"crates/basal-core/src/lib.rs"}))

    def test_fmt_checks_target_roots_and_custom_edition_without_cargo(self):
        with tempfile.TemporaryDirectory() as tmp, in_directory(tmp):
            for filename in ("src/lib.rs", "tests/contract.rs", "src/bin/tool/main.rs", "build.rs", "examples/demo.rs"):
                path = Path("crate") / filename
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("fn main() {}\n")
            packages = {"example": (Path("crate"), {"package": {"edition": {"workspace": True}}})}
            roots = gate.format_roots({"workspace": {"package": {"edition": "2024"}}}, packages)
            self.assertEqual(roots, {"2024": {
                Path("crate/src/lib.rs"), Path("crate/tests/contract.rs"), Path("crate/src/bin/tool/main.rs"),
                Path("crate/build.rs"), Path("crate/examples/demo.rs"),
            }})
            with patch.object(gate, "workspace", return_value=({"workspace": {"package": {"edition": "2024"}}}, packages)), patch.object(gate.subprocess, "check_call") as call:
                gate.check_format()
            commands = [entry.args[0][0] for entry in call.call_args_list]
            self.assertEqual(commands, ["rustfmt", "rustfmt"])
            self.assertIn("--check", call.call_args_list[1].args[0])

    def test_snapshot_includes_dirty_untracked_deletions_but_not_ignored(self):
        with tempfile.TemporaryDirectory() as tmp, in_directory(tmp):
            subprocess.run(["git", "init", "-q", "source"], check=True)
            with in_directory("source"):
                Path("kept").write_text("before\n")
                Path("deleted").write_text("delete me\n")
                Path(".gitignore").write_text("ignored\n")
                subprocess.run(["git", "add", "."], check=True)
                subprocess.run(["git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "fixture"], check=True)
                base = gate.git("rev-parse", "HEAD").decode().strip()
                Path("kept").write_text("after\n")
                Path("deleted").unlink()
                Path("new").write_text("untracked\n")
                Path("ignored").write_text("not for the runner\n")
                self.assertEqual(gate.changed_paths(base), {"kept", "deleted", "new"})
                gate.snapshot(Path(tmp) / "snapshot")
            snapshot = Path(tmp) / "snapshot"
            self.assertEqual((snapshot / "kept").read_text(), "after\n")
            self.assertEqual((snapshot / "new").read_text(), "untracked\n")
            self.assertFalse((snapshot / "deleted").exists())
            self.assertFalse((snapshot / "ignored").exists())

    def test_ci_action_is_the_only_nats_pin_source(self):
        version, pins = gate.nats_pins()
        self.assertRegex(version, r"^\d+\.\d+\.\d+$")
        self.assertEqual(set(pins), {"linux-amd64", "linux-arm64", "windows-amd64", "windows-arm64", "darwin-amd64", "darwin-arm64"})
        for extension, sha in pins.values():
            self.assertIn(extension, {"tar.gz", "zip"})
            self.assertRegex(sha, "^[a-f0-9]{64}$")

    def test_nats_cache_is_checksum_verified_and_reused(self):
        sha = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        with tempfile.TemporaryDirectory() as tmp, in_directory(tmp):
            cache = Path("target/scratch/gate-downloads")
            cache.mkdir(parents=True)
            archive = "nats-server-v1.2.3-windows-amd64.zip"
            (cache / archive).write_bytes(b"hello")
            with patch.object(gate, "nats_pins", return_value=("1.2.3", {"windows-amd64": ("zip", sha)})), patch.object(gate.subprocess, "check_call") as call:
                gate.prepare_tools("snapshot", ["windows"])
                call.assert_not_called()
            output = Path("snapshot/.gate-inputs/nats")
            self.assertEqual((output / archive).read_bytes(), b"hello")
            self.assertIn(sha, (output / "manifest.sh").read_text())

    def test_nats_rejects_corrupt_cache_and_bad_download(self):
        sha = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        with tempfile.TemporaryDirectory() as tmp, in_directory(tmp):
            cache = Path("target/scratch/gate-downloads")
            cache.mkdir(parents=True)
            (cache / "nats-server-v1.2.3-windows-amd64.zip").write_bytes(b"corrupt")
            def download(command):
                Path(command[-1]).write_bytes(b"still corrupt")
            with patch.object(gate, "nats_pins", return_value=("1.2.3", {"windows-amd64": ("zip", sha)})), patch.object(gate.subprocess, "check_call", side_effect=download) as call:
                with self.assertRaisesRegex(SystemExit, "NATS checksum mismatch"):
                    gate.prepare_tools("snapshot", ["windows"])
                call.assert_called_once()
            self.assertFalse((Path("snapshot/.gate-inputs/nats/nats-server-v1.2.3-windows-amd64.zip")).exists())

    def test_print_plan_is_read_only_and_lists_every_forced_lane(self):
        script = Path(gate.__file__).with_name("gate.sh")
        result = subprocess.run(["bash", str(script), "--print-plan", "--workspace", "--all-platforms", "--allow-unavailable", "--base", "HEAD"], text=True, capture_output=True, check=True)
        self.assertIn("script/gate.sh --prepare-tools", result.stdout)
        for lane in ("linux", "windows", "macos", "scripts"):
            self.assertIn(f"bash script/gate.sh --lane {lane}", result.stdout)
        self.assertIn("runon: linux,8c", result.stdout)
        self.assertIn("script/gate.sh --clean-tools", result.stdout)
        self.assertNotIn("Gate logs:", result.stdout)

    def test_linux_gate_portable_hook_pass_does_not_repeat_proto(self):
        text = Path(gate.__file__).with_name("gate.sh").read_text()
        functions = "\n".join(
            name + "() {\n" + text.split(f"\n{name}() {{\n", 1)[1].split("\n}\n", 1)[0] + "\n}"
            for name in ("package_args", "unix_tests")
        )
        result = subprocess.run(
            ["bash", "-c", 'run() { printf "%s\\n" "$*"; }\n' + functions
             + '\nselected="basal-proto basal-core basal-host basal-launch"\nunix_tests linux'],
            text=True, capture_output=True, check=True,
        )
        self.assertEqual(result.stdout.splitlines(), [
            "cargo test --locked --no-fail-fast -p basal-proto -p basal-core -p basal-host -p basal-launch",
            "cargo test --locked --no-fail-fast -p basal-core -p basal-host -p basal-launch --features basal-host/rig-kill-hook",
        ])

    def test_ci_selects_core_in_the_portable_linux_and_native_macos_passes(self):
        workflow = (Path(gate.__file__).resolve().parents[1] / ".github/workflows/ci.yml").read_text()

        def step(name):
            return workflow.split(f"      - name: {name}\n", 1)[1].split("\n      - ", 1)[0]

        portable = step("Test portable crates")
        self.assertIn("if: runner.os == 'Linux'", portable)
        self.assertIn("run: cargo test --locked -p basal-proto -p basal-core -p basal-host", portable)
        hook = step("Test portable crates with the rig kill hook")
        self.assertIn("if: matrix.platform == 'linux'", hook)
        self.assertIn("run: cargo test --locked -p basal-core -p basal-host --features basal-host/rig-kill-hook", hook)
        worker = step("Test confined worker packages")
        self.assertIn("run: cargo test --locked ${{ runner.os == 'macOS' && '-p basal-core' || '' }} "
                      "-p basal-worker -p basal-module -p basal-testkit -p basal-rig", worker)

    def test_offline_lane_refuses_toolchain_older_than_workspace_minimum(self):
        script = Path(gate.__file__).with_name("gate.sh")
        with tempfile.TemporaryDirectory() as tmp:
            for tool, response in (("uname", "MINGW64_NT"), ("rustc", "rustc 1.88.0 (fixture)"), ("cargo", "cargo 1.88.0 (fixture)")):
                path = Path(tmp) / tool
                path.write_text(f"#!/bin/sh\nprintf '%s\\n' '{response}'\n")
                path.chmod(0o755)
            result = subprocess.run(["bash", str(script), "--lane", "windows", "basal-proto"], text=True, capture_output=True, env={**os.environ, "PATH": f"{tmp}:{os.environ['PATH']}"})
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("older than workspace rust-version", result.stderr)
            self.assertNotIn("Missing offline NATS", result.stderr)

    def test_windows_git_fetch_errors_fail_without_skip(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "script").mkdir()
            script = root / "script/gate.sh"
            shutil.copy2(Path(gate.__file__).with_name("gate.sh"), script)
            (root / "Cargo.toml").write_text('[workspace.package]\nrust-version = "1.89.0"\n')
            (root / ".gate-inputs/nats").mkdir(parents=True)
            (root / ".gate-inputs/nats/manifest.sh").write_text('platform=windows-amd64; extension=zip; sha=fixture; archive=fixture.zip\n')
            (root / "bin").mkdir()
            for tool, response in (("uname", "MINGW64_NT"), ("rustc", "rustc 1.99.0 (fixture)"), ("nats-server", "nats-server: fixture"), ("sha256sum", "fixture: OK"), ("unzip", "")):
                path = root / "bin" / tool
                path.write_text(f"#!/bin/sh\nprintf '%s\\n' '{response}'\n")
                path.chmod(0o755)
            cargo = root / "bin/cargo"
            cargo.write_text('''#!/bin/sh
if [ "$1" = --version ]; then echo "cargo 1.99.0 (fixture)"; exit 0; fi
echo "can't checkout from Git: offline mode" >&2
exit 101
''')
            cargo.chmod(0o755)
            result = subprocess.run(["bash", str(script), "--lane", "windows", "basal-proto"], text=True, capture_output=True, env={**os.environ, "PATH": f"{root / 'bin'}:{os.environ['PATH']}"})
            self.assertEqual(result.returncode, 101)
            self.assertIn("offline mode", result.stderr)
            self.assertNotIn("SKIP windows:", result.stdout)

    def test_macos_build_dir_is_unique_even_with_inherited_target_dir(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "script").mkdir()
            script = root / "script/gate.sh"
            shutil.copy2(Path(gate.__file__).with_name("gate.sh"), script)
            (root / "Cargo.toml").write_text('[workspace.package]\nrust-version = "1.89.0"\n')
            (root / "bin").mkdir()
            (root / "inherited-tmp").mkdir()
            for tool, response in (("uname", "Darwin"), ("rustc", "rustc 1.99.0 (fixture)"), ("cargo", "cargo 1.99.0 (fixture)")):
                path = root / "bin" / tool
                path.write_text(f"#!/bin/sh\nprintf '%s\\n' '{response}'\n")
                path.chmod(0o755)
            directories = []
            for _ in range(2):
                result = subprocess.run(["bash", str(script), "--lane", "macos", "basal-module"], text=True, capture_output=True, env={**os.environ, "PATH": f"{root / 'bin'}:{os.environ['PATH']}", "CARGO_TARGET_DIR": "stale-cache", "TMPDIR": str(root / "inherited-tmp")})
                self.assertIn("Missing offline NATS", result.stderr)
                directory = result.stdout.split("Isolated macOS build directory: ", 1)[1].strip()
                self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
                self.assertEqual(Path(directory).resolve().parent, Path("/tmp").resolve())
                self.assertFalse(Path(directory).is_relative_to(root))
                self.assertTrue(Path(directory).is_dir())
                directories.append(directory)
            self.assertNotEqual(*directories)

    def test_runner_unavailable_requires_refusal_before_lane_start(self):
        for reason in (
            "unreachable: Windows handshake timed out",
            "runner_draining: retry after 2000 ms",
            "runner_full: hosted_capacity (retry after 5000 ms)",
        ):
            output = f"ck motor run: refused before start: {reason}\n"
            self.assertEqual(gate.unavailable_reason(200, output), reason)
            for status in (0, 1, 101, 201, 202):
                self.assertEqual(gate.unavailable_reason(status, output), "")
            self.assertEqual(gate.unavailable_reason(200, f"BASAL_GATE_LANE_STARTED windows\n{output}"), "")
        for reason in ("network_unsupported: unsupported", "unreachable_other: error", "bad_arguments: invalid"):
            self.assertEqual(gate.unavailable_reason(200, f"ck motor run: refused before start: {reason}\n"), "")
        self.assertEqual(gate.unavailable_reason(200, "error: runner_draining after tests ran\n"), "")

    def test_allow_unavailable_never_allows_a_failed_lane(self):
        self.assertEqual(gate.gate_result(["pass", "unavailable"], False), 1)
        self.assertEqual(gate.gate_result(["pass", "unavailable"], True), 0)
        self.assertEqual(gate.gate_result(["pass", "fail", "unavailable"], True), 1)
        self.assertEqual(gate.gate_result(["fail"], False), 1)
        self.assertEqual(gate.gate_result(["pass"], False), 0)

    def _exit_block(self):
        # The gate's own EXIT-trap block, so this test fails if it regresses.
        text = (Path(__file__).resolve().parents[1] / "gate.sh").read_text()
        start = text.index("gate_finished=0\n")
        end = text.index("trap on_exit EXIT\n") + len("trap on_exit EXIT\n")
        return text[start:end]

    def _run(self, body):
        with tempfile.TemporaryDirectory() as tmp:
            scratch = Path(tmp) / "scratch"
            scratch.mkdir()
            script = f'set -euo pipefail\nscratch={scratch}\n{self._exit_block()}{body}\n'
            # /bin/bash on macOS is 3.2, where an unbound variable under an
            # EXIT trap used to end the script with status 0.
            return subprocess.run(["/bin/bash", "-c", script], text=True, capture_output=True), scratch

    def test_an_unbound_variable_fails_the_gate_instead_of_passing(self):
        result, scratch = self._run('echo "${undefined_gate_variable}"\ngate_finished=1\nexit 0')
        self.assertNotEqual(result.returncode, 0, result.stderr)
        self.assertIn("stopped before reaching a verdict", result.stderr)
        self.assertFalse(scratch.exists())

    def test_explicit_failures_keep_their_status_and_a_verdict_passes(self):
        failed, _ = self._run("exit 7")
        self.assertEqual(failed.returncode, 7)
        passed, scratch = self._run("gate_finished=1\nexit 0")
        self.assertEqual(passed.returncode, 0, passed.stderr)
        self.assertFalse(scratch.exists())

    def test_every_lane_skipped_expands_empty_arrays_safely(self):
        result, _ = self._run(
            'kept=()\nlanes=(${kept[@]+"${kept[@]}"})\n'
            'for lane in ${lanes[@]+"${lanes[@]}"}; do echo "$lane"; done\n'
            'gate_finished=1\nexit 0'
        )
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
