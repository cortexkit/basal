"""Offline placement cards: real strings and SQLite, isolated homes, no builds."""

import json
from contextlib import closing
import os
from pathlib import Path
import plistlib
import shlex
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from zipfile import ZipFile


SCRIPT = Path(__file__).resolve().parents[1] / "stage.sh"
PRELUDES = [(SCRIPT.parents[1] / "crates/basal-worker/src" / name).read_text(encoding="utf-8")
            for name in ("prelude.js", "codemode_prelude.js")]
SOURCE = SCRIPT.read_text()
# Exercise the production option parser, validation and card functions without
# running the build/sign/stage side effects, as the offline flow rig tests do.
HELPERS = (SOURCE.split("# ---------------------------------------------------------------- verify")[0]
           + SOURCE.split("# ---------------------------------------------------------------- marker\n")[1]
           .split("# ---------------------------------------------------------------- prepare card\n")[0]
           + SOURCE.split("# ---------------------------------------------------------------- card\n")[1]
           .split("# ---------------------------------------------------------------- output\n")[0])
SHA = "a" * 40


def locked_version(name):
    """The crate's version in Cargo.lock, which the card reports as the subc stack."""
    lines = (SCRIPT.parents[1] / "Cargo.lock").read_text().splitlines()
    return lines[lines.index(f'name = "{name}"') + 1].split('"')[1]


def fill_stack(text):
    return (text.replace("@SUBC_PROTOCOL@", locked_version("subc-protocol"))
            .replace("@SUBC_CLIENT@", locked_version("subc-client-rs")))
OPTIONS = ["--basal-marker", "new basal", "--basal-control", "basal control",
           "--worker-marker", "new worker", "--worker-control", "worker control"]


class StageBinaryChecks(unittest.TestCase):
    def inspect_binaries(self, readers):
        checks = SOURCE.split('[ -z "$(git -C "$ROOT" status --porcelain --untracked-files=all)" ]')[1]
        checks = checks.split('\n', 2)[2].split('# ---------------------------------------------------------------- sign')[0]
        code = '''set -eu
ROOT=$1
BUILT=/unused/release
say() { :; }
die() { echo "$*" >&2; exit 1; }
uname() { echo Darwin; }
strings() { :; }
nm() { :; }
''' + readers + '\n' + checks
        return subprocess.run(['/bin/sh', '-c', code, str(SCRIPT), str(SCRIPT.parents[1])],
                              text=True, capture_output=True, check=False)

    def test_binary_inspection_fails_closed(self):
        # Isolate each reader's failure to one executable so another failed
        # inspection cannot mask a fail-open check on the first executable.
        for reader, binary in [('strings', 'ck-basal'), ('strings', 'ck-basal-worker'),
                               ('nm', 'ck-basal'), ('nm', 'ck-basal-worker')]:
            with self.subTest(reader=reader, binary=binary):
                result = self.inspect_binaries(reader + '''() {
  for inspected in "$@"; do
    case "$inspected" in
      */''' + binary + ''') printf '%s\\n' 'partial inspection'; return 17 ;;
    esac
  done
  return 0
}
''')
                self.assertNotEqual(result.returncode, 0,
                                     reader + ' failure was accepted for ' + binary)
                self.assertIn('cannot inspect', result.stderr)

    def test_test_support_is_rejected_in_each_staged_binary(self):
        for contaminated in ['ck-basal', 'ck-basal-worker', 'none']:
            with self.subTest(binary=contaminated):
                result = self.inspect_binaries('''strings() {
  case "$1" in
    */''' + contaminated + ''') printf '%s\\n' BASAL_TEST_SUPPORT_ENABLED ;;
    *) printf '%s\\n' production ;;
  esac
}
''')
                if contaminated == 'none':
                    self.assertEqual(result.returncode, 0, result.stderr)
                else:
                    self.assertNotEqual(result.returncode, 0,
                                        contaminated + ' test support was accepted')
                    self.assertIn(contaminated + ' contains test support', result.stderr)

    def test_rig_hook_is_rejected(self):
        result = self.inspect_binaries('''strings() { echo BASAL_RIG_KILL_FILE; }''')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('contains the rig kill switch', result.stderr)

    def test_debug_map_is_rejected_in_each_staged_binary(self):
        for contaminated in ['ck-basal', 'ck-basal-worker']:
            with self.subTest(binary=contaminated):
                result = self.inspect_binaries('''nm() {
  case "$2" in */''' + contaminated + ''') echo '0000 - 00 0000 OSO artifact.o' ;; esac
}
''')
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(contaminated + ' still carries 1 debug-map entries', result.stderr)


class StagePackageChecks(unittest.TestCase):
    APP_PROGRAM = "CortexKit.app/Contents/MacOS/ck-basal"

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        for name in ("packages", "control", "scratch"):
            (self.root / name).mkdir()

    def package(self, binary, files, target="darwin-arm64"):
        archive = self.root / "packages" / f"{binary}-{target}.zip"
        with ZipFile(archive, "w") as zipped:
            for name, path in files.items():
                zipped.write(path, name)
        digest = subprocess.check_output(["shasum", "-a", "256", archive.name], cwd=archive.parent)
        archive.with_suffix(".zip.sha256").write_bytes(digest)

    def text_program(self, binary, text):
        path = self.root / f"{binary}.built"
        path.write_text(text)
        path.chmod(0o755)
        return path

    def stage_packages(self, sign=False, arch="arm64"):
        section = SOURCE.split("# ---------------------------------------------------------------- build\n")[1]
        section = section.split('[ -z "$(git -C "$ROOT" status --porcelain --untracked-files=all)" ]')[0]
        if sign:
            section += SOURCE.split("# ---------------------------------------------------------------- sign\n")[1].split(
                "# ---------------------------------------------------------------- dev names\n")[0]
        code = '''set -eu
ROOT=$1
PACKAGES=$2/packages
CONTROL_DIR=$2/control
SCRATCH=$2/scratch
SHA=''' + SHA + '''
PUSHED=fixture
BINARIES="ck-basal ck-basal-worker"
arch=$3
uname() { if [ "${1:-}" = -m ]; then echo "$arch"; else command uname "$@"; fi; }
. "$ROOT/script/signing.sh"
say() { printf '%s\\n' "$*"; }
die() { echo "$*" >&2; exit 1; }
''' + section
        return subprocess.run(["/bin/sh", "-c", code, str(SCRIPT), str(SCRIPT.parents[1]), str(self.root), arch],
                              text=True, capture_output=True, check=False)

    def test_intel_stages_only_the_intel_archives(self):
        for binary in ("ck-basal", "ck-basal-worker"):
            member = self.APP_PROGRAM if binary == "ck-basal" else binary
            self.package(binary, {member: self.text_program(binary, f"Arm {SHA}\n")})
            self.package(binary, {member: self.text_program(binary, f"Intel {SHA}\n")}, "darwin-x64")
        result = self.stage_packages(arch="x86_64")
        self.assertEqual(result.returncode, 0, result.stderr)
        for binary in ("ck-basal", "ck-basal-worker"):
            self.assertEqual((self.root / "control/packages" / binary).read_text(), f"Intel {SHA}\n")

    def test_the_bare_programs_come_out_of_old_and_new_packages(self):
        basal = self.text_program("ck-basal", f"module {SHA}\n")
        worker = self.text_program("ck-basal-worker", f"worker {SHA}\n")
        other = self.text_program("other", "facts\n")
        self.package("ck-basal-worker", {"ck-basal-worker": worker, "THIRD-PARTY-NOTICES.md": other})
        for form, files in (
            ("plain", {"ck-basal": basal, "THIRD-PARTY-NOTICES.md": other}),
            ("app", {"CortexKit.app/Contents/Info.plist": other, self.APP_PROGRAM: basal,
                     "CortexKit.app/Contents/Resources/THIRD-PARTY-NOTICES.md": other}),
        ):
            with self.subTest(form=form):
                shutil.rmtree(self.root / "control/packages", ignore_errors=True)
                self.package("ck-basal", files)
                result = self.stage_packages()
                self.assertEqual(result.returncode, 0, result.stderr)
                built = self.root / "control/packages"
                self.assertEqual({p.name: p.read_text() for p in built.iterdir()},
                                 {"ck-basal": basal.read_text(), "ck-basal-worker": worker.read_text()})
                self.assertTrue(os.access(built / "ck-basal", os.X_OK))

    def test_a_package_without_exactly_one_program_of_this_commit_is_refused(self):
        basal = self.text_program("ck-basal", f"module {SHA}\n")
        stale = self.text_program("stale", "module of another commit\n")
        for files, reason in (
            ({"Other.app/Contents/MacOS/ck-basal": basal}, "does not hold exactly one ck-basal"),
            ({"ck-basal": basal, self.APP_PROGRAM: basal}, "does not hold exactly one ck-basal"),
            ({self.APP_PROGRAM: stale}, "was not built from " + SHA),
        ):
            with self.subTest(files=list(files), reason=reason):
                shutil.rmtree(self.root / "control/packages", ignore_errors=True)
                self.package("ck-basal", files)
                result = self.stage_packages()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(reason, result.stderr)

    @unittest.skipUnless(sys.platform == "darwin" and shutil.which("cc"), "needs Apple's codesign and a C compiler")
    def test_signing_anew_drops_the_apps_info_plist_from_the_signature(self):
        def details(path):
            shown = subprocess.run(["codesign", "-d", "--verbose=4", str(path)], text=True, capture_output=True, check=True)
            return shown.stderr.splitlines()

        def verifies(path):
            return subprocess.run(["codesign", "--verify", "--strict", str(path)],
                                  capture_output=True, check=False).returncode == 0

        source = self.root / "program.c"
        source.write_text(f'#include <stdio.h>\nint main(void) {{ puts("fixture {SHA}"); return 0; }}\n')
        app = self.root / "CortexKit.app"
        program = self.root / self.APP_PROGRAM
        program.parent.mkdir(parents=True)
        subprocess.run(["cc", str(source), "-o", str(program)], check=True)
        info = app / "Contents/Info.plist"
        info.write_bytes(plistlib.dumps({"CFBundleIdentifier": "io.cortexkit.projects", "CFBundleExecutable": "ck-basal",
                                         "CFBundlePackageType": "APPL"}))
        worker = self.root / "ck-basal-worker"
        shutil.copy(program, worker)
        subprocess.run(["codesign", "--force", "--options", "runtime", "--sign", "-", str(app)],
                       check=True, capture_output=True)
        self.assertTrue(verifies(app))
        self.package("ck-basal", {path.relative_to(self.root).as_posix(): path
                                  for path in app.rglob("*") if path.is_file()})
        self.package("ck-basal-worker", {"ck-basal-worker": worker})
        result = self.stage_packages(sign=True)
        self.assertEqual(result.returncode, 0, result.stderr)

        taken_out = self.root / "control/packages/ck-basal"
        self.assertIn("Identifier=io.cortexkit.projects", details(taken_out))
        self.assertFalse(verifies(taken_out), "the program alone kept a valid signature, so this test shows nothing")
        staged = self.root / "scratch/ck-basal"
        self.assertTrue(verifies(staged))
        self.assertLessEqual({"Identifier=ck-basal", "Info.plist=not bound", "Sealed Resources=none"}, set(details(staged)))
        self.assertEqual(subprocess.check_output([str(staged)], text=True), f"fixture {SHA}\n")


class StageSmokeNameChecks(unittest.TestCase):
    def test_signed_bytes_run_only_under_development_names(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            scratch = root / "scratch"
            controls = root / "controls"
            scratch.mkdir()
            controls.mkdir()
            for name in ("ck-basal", "ck-basal-worker"):
                binary = scratch / name
                binary.write_text('''#!/usr/bin/env python3
import json, pathlib, sys
name = pathlib.Path(sys.argv[0]).name
assert name.startswith("ckdev-"), name
if sys.argv[1] == "--manifest":
    print(json.dumps({"module_id": "basal", "module_version": "fixture", "provenance": {"build_git_sha": "fixture-sha"}}))
else:
    print("ck-" + name[len("ckdev-"):] + " fixture (fixture-sha)")
''')
                binary.chmod(0o755)
            aliases = SOURCE.split("# ---------------------------------------------------------------- dev names")[1].split("# ---------------------------------------------------------------- smoke")[0]
            smoke = SOURCE.split('say "=== smoke tests (on the signed files)"')[1].split("# ---------------------------------------------------------------- marker")[0]
            code = '''set -eu
SCRATCH=$1
CONTROL_DIR=$2
ROOT=$3
SHA=fixture-sha
BINARIES="ck-basal ck-basal-worker"
say() { :; }
die() { echo "$*" >&2; exit 1; }
codesign() { :; }
codesign_flags() { case "$1" in */sleep) printf '0x0';; *) printf '0x10000(runtime)';; esac; }
identity() { python3 -c 'import os, sys; print(os.stat(sys.argv[1]).st_ino)' "$1"; }
sh() { [ "$3" = "$SCRATCH/ckdev-basal-worker" ] || die "worker verify ran $3"; }
debugger_probe() {
  case "$1" in
    "$CONTROL_DIR/sleep") VERDICT=attached ;;
    "$SCRATCH/ckdev-basal" | "$SCRATCH/ckdev-basal-worker") VERDICT=refused ;;
    *) die "debugger ran $1" ;;
  esac
}
''' + aliases + smoke
            result = subprocess.run(["/bin/sh", "-c", code, str(SCRIPT), str(scratch), str(controls), str(root)],
                                    text=True, capture_output=True, check=False)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            for name in ("ck-basal", "ck-basal-worker"):
                original = scratch / name
                alias = scratch / ("ckdev-" + name[len("ck-"):])
                self.assertEqual(original.read_bytes(), alias.read_bytes())
                self.assertEqual(original.stat().st_ino, alias.stat().st_ino)


class StageCardChecks(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.home = Path(self.temp.name)
        self.stage = self.home / "stage with spaces"
        self.stage.mkdir()
        self.share = self.home / ".local/share/cortexkit"
        self.live = self.share / "bin"
        self.live.mkdir(parents=True)
        (self.home / "controls").mkdir()
        # Deliberately unordered: the newest migration is the maximum, not the
        # last declaration. git's committed-schema read is the only mocked input.
        (self.home / "schema.rs").write_text("version: 1,\nversion: 7,\nversion: 4,\n")
        self.write_binaries()
        for binary, digest in [("ck-basal", "basal-digest"), ("ck-basal-worker", "worker-digest")]:
            (self.stage / (binary + ".sha256")).write_text(digest + "  " + binary + "\n")
        # The fake gh answers by the --event filter it is given: with --event
        # push it returns the push-triggered CI run (success); without a filter
        # it returns a newer scheduled run (failure). The card must report the
        # push run, so a missing filter shows up as the wrong conclusion.
        tools = self.home / "tools"
        tools.mkdir()
        gh = tools / "gh"
        gh.write_text('''#!/usr/bin/env python3
import json, os, pathlib, sys
args = sys.argv[1:]
pathlib.Path(os.environ["HOME"], "gh-args.json").write_text(json.dumps(args))
if "--event" in args and args[args.index("--event") + 1] == "push":
    print("completed success, https://example.test/push")
else:
    print("completed failure, https://example.test/nightly")
''')
        gh.chmod(0o755)
        self.env = {**os.environ, "HOME": str(self.home),
                    "PATH": str(tools) + os.pathsep + os.environ["PATH"],
                    "PYTHONDONTWRITEBYTECODE": "1"}

    def write_binaries(self):
        for binary, marker, control, install_control in [
            ("ck-basal", "new basal", "basal control", "flow.install"),
            ("ck-basal-worker", "new worker", "worker control", "refusing to run unconfined"),
        ]:
            (self.stage / binary).write_bytes(
                b"\x00" + (SHA + "\n" + marker + "\n" + marker + "\n" + control
                          + "\n" + install_control + "\n").encode() + b"\x00")
            (self.live / binary).write_bytes(b"\x00old revision\n" + control.encode() + b"\n\x00")
        self.write_worker(self.stage, 7, staged=True)
        self.write_worker(self.live, 7)

    def write_worker(self, directory, protocol, staged=False, response=None, exit_code=0,
                     preludes=PRELUDES):
        needles = ([SHA, "new worker", "new worker", "worker control", "refusing to run unconfined"]
                   if staged else ["old revision", "worker control"])
        binary = directory / "ck-basal-worker"
        code = "#!/usr/bin/env python3\n" + "".join("# " + needle + "\n" for needle in needles)
        code += '''import pathlib, struct, sys
name = pathlib.Path(sys.argv[0]).name
assert name == "ck-basal-worker" or name.startswith("ckdev-"), name
assert sys.stdin.buffer.read() == struct.pack(">IBI", 5, 1, 0)
'''
        code += (f"sys.stdout.buffer.write(struct.pack('>IBBII', 10, 105, 3, {protocol}, 0))\n"
                 if response is None else f"sys.stdout.buffer.write({response!r})\n")
        code += f"sys.exit({exit_code})\n"
        # Like the real worker, the stand-in contains its preludes word for word.
        code += "".join(f"r'''{prelude}'''\n" for prelude in preludes)
        binary.write_text(code)
        binary.chmod(0o755)

    def store(self, version):
        path = self.share / "basal/store.db"
        path.parent.mkdir(exist_ok=True)
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("CREATE TABLE cortexkit_schema_version(version INTEGER)")
            db.executemany("INSERT INTO cortexkit_schema_version VALUES (?)", [(1,), (version,)])
            db.execute("CREATE TABLE retained(value TEXT)")
            db.execute("INSERT INTO retained VALUES ('unchanged')")
        return path

    def run_card(self, options=None, prepared=False):
        code = HELPERS + '''
SHA=''' + shlex.quote(SHA) + '''
DIRTY=false
PUSHED='on origin/main (fixture)'
BUILD_LINE="release, clean tree, CK_BUILD_GIT_SHA=$SHA CK_BUILD_GIT_DIRTY=$DIRTY, commit $PUSHED"
STAGE_DIR="$HOME/stage with spaces"
CONTROL_DIR="$HOME/controls"
codesign_flags() { printf '0x10000(runtime)'; }
git() {
  [ "$*" = "-C $ROOT show HEAD:crates/basal-core/src/run_cutover/schema.rs" ] || exit 90
  /bin/cat "$HOME/schema.rs"
}
''' + ('''prepare_card "$STAGE_DIR"
prepare_card() { die "unexpected second validation after publication"; }
write_card --prepared
''' if prepared else 'write_card\n')
        result = subprocess.run(["/bin/sh", "-c", code, str(SCRIPT)]
                                + (OPTIONS if options is None else options),
                                env=self.env, text=True, capture_output=True, check=False)
        card = self.stage / "card.md"
        return result, card.read_text() if card.exists() else None

    def success(self, options=None):
        result, card = self.run_card(options)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIsNotNone(card)
        assert card is not None
        return card

    def commands(self, card):
        return [shlex.split(line.strip().strip("`")) for line in card.splitlines()
                if line.strip().startswith("`place-module.sh ")]

    def test_first_install_card_is_unchanged(self):
        for path in self.live.iterdir():
            path.unlink()
        card = self.success([])
        expected = fill_stack((Path(__file__).parent / "fixtures/first_install_card.md").read_text())
        self.assertEqual(card, expected.replace("@STAGE@", str(self.stage)).replace("@SHA@", SHA))

    def test_prepared_card_does_not_repeat_live_validation(self):
        self.store(7)
        result, card = self.run_card(prepared=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIsNotNone(card)

    def test_update_counts_controls_and_post_placement_checks(self):
        path = self.store(7)
        before = path.read_bytes()
        card = self.success()
        self.assertIn('ck-basal marker "new basal": staged 2 / live 0', card)
        self.assertIn('ck-basal-worker marker "new worker": staged 2 / live 0', card)
        self.assertIn('ck-basal control "basal control": staged 1 / live 1', card)
        self.assertIn('ck-basal-worker control "worker control": staged 1 / live 1', card)
        self.assertNotIn("--install", card)
        for claim in [SHA, "same inode", "sign-worker.sh verify", "schema version 7", "tables intact", "flow.list"]:
            self.assertIn(claim, card)
        self.assertEqual(path.read_bytes(), before)
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            self.assertEqual(db.execute("SELECT * FROM retained").fetchall(), [("unchanged",)])

    def test_migrates_exactly_when_schema_rises(self):
        path = self.store(6)
        for live in [6, 7, 8]:
            with self.subTest(live=live):
                with closing(sqlite3.connect(path)) as db, db:
                    db.execute("UPDATE cortexkit_schema_version SET version = ?", (live,))
                card = self.success()
                commands = self.commands(card)
                basal = next(cmd for cmd in commands if str(self.stage / "ck-basal") in cmd)
                worker = next(cmd for cmd in commands if str(self.stage / "ck-basal-worker") in cmd)
                self.assertEqual("--migrates" in basal, live < 7)
                self.assertNotIn("--migrates", worker)
                self.assertIn(f"build schema 7 / live schema {live}", card)
                if live < 7:
                    self.assertEqual(basal[basal.index("--migrates") + 1], "~/.local/share/cortexkit/basal/store.db")
                    self.assertIn("old binary AND the store backup together", card)
                    self.assertIn("this build knows only up to M", card)

    def test_worker_first_without_restart_then_parent_restart(self):
        self.store(7)
        card = self.success()
        commands = self.commands(card)
        self.assertEqual(len(commands), 2)
        worker, basal = commands
        self.assertEqual(worker[worker.index("--staged") + 1], str(self.stage / "ck-basal-worker"))
        self.assertIn("--no-restart", worker)
        self.assertEqual(worker[worker.index("--dest") + 1], "~/.local/share/cortexkit/bin/ck-basal-worker")
        self.assertEqual(basal[basal.index("--staged") + 1], str(self.stage / "ck-basal"))
        self.assertNotIn("--no-restart", basal)
        for cmd in commands:
            self.assertEqual(cmd[cmd.index("--module") + 1], "basal")
        self.assertIn("Warm workers are spawned by ck-basal", card)
        self.assertIn("requires that the worker protocol change is additive", card)

    def test_protocol_change_selects_stop_the_world(self):
        self.store(7)
        for staged, live in [
            (7, 1),
            (6, 7),
            (7, 8),
            (8, 7),
            (11, 10),
            (10, 11),
            (12, 11),
            (11, 12),
            (13, 12),
            (12, 13),
        ]:
            with self.subTest(staged=staged, live=live):
                self.write_worker(self.stage, staged, staged=True)
                self.write_worker(self.live, live)
                card = self.success()
                self.assertIn("a STOP-THE-WORLD UPDATE", card)
                self.assertIn(f"worker protocol: staged {staged} / live {live}", card)
                self.assertNotIn("Worker first, without restarting the parent", card)
                for command in self.commands(card):
                    self.assertIn("--no-restart", command)
                self.assertLess(card.index(".backup"), card.index("ck module stop basal"))
                self.assertLess(card.index("ck module stop basal"), card.index("`place-module.sh"))
                self.assertGreater(card.index("ck module start basal"), card.rindex("`place-module.sh"))

    def test_matching_protocol_keeps_rolling_update(self):
        self.store(7)
        for protocol in [1, 7, 8, 11, 12]:
            with self.subTest(protocol=protocol):
                self.write_worker(self.stage, protocol, staged=True)
                self.write_worker(self.live, protocol)
                card = self.success()
                self.assertIn("worker first and ck-basal restarted last", card)
                self.assertNotIn("STOP-THE-WORLD", card)
                worker, basal = self.commands(card)
                self.assertIn("--no-restart", worker)
                self.assertNotIn("--no-restart", basal)

    def test_changed_prelude_selects_stop_the_world_with_the_same_protocol(self):
        self.store(7)
        for changed in range(len(PRELUDES)):
            with self.subTest(changed=changed):
                live = [text if i != changed else text.replace("function", "func", 1)
                        for i, text in enumerate(PRELUDES)]
                self.assertNotEqual(live[changed], PRELUDES[changed])
                self.write_worker(self.stage, 12, staged=True)
                self.write_worker(self.live, 12, preludes=live)
                self.assertIn("a STOP-THE-WORLD UPDATE", self.success())

    def test_stop_the_world_card_golden(self):
        self.store(6)
        self.write_worker(self.stage, 12, staged=True)
        self.write_worker(self.live, 11)
        card = self.success()
        expected = fill_stack((Path(__file__).parent / "fixtures/stop_the_world_card.md").read_text())
        expected = (expected.replace("@STAGE@", str(self.stage)).replace("@SHA@", SHA)
                    .replace("@HOME@", str(self.home)))
        self.assertEqual(card, expected)

    def test_protocol_measurement_fails_closed(self):
        self.store(7)
        for directory in [self.stage, self.live]:
            for response, exit_code in [(b"", 0), (b"truncated", 0),
                                        (b"\x00\x00\x00\x0a\x69\x03" + b"\x00" * 8, 0),
                                        (b"\x00\x00\x00\x0a\x69\x03\x00\x00\x00\x07\x00\x00\x00\x01", 0),
                                        (None, 17)]:
                with self.subTest(directory=directory, response=response, exit_code=exit_code):
                    self.write_binaries()
                    self.write_worker(directory, 7, staged=directory == self.stage,
                                      response=response, exit_code=exit_code)
                    result, card = self.run_card()
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("cannot measure", result.stderr)
                    self.assertIsNone(card)

    def test_marker_refusal_writes_no_card(self):
        self.store(7)
        for binary, needle in [("ck-basal", "new basal"), ("ck-basal-worker", "new worker")]:
            for invalid in ["missing staged", "present live"]:
                with self.subTest(binary=binary, invalid=invalid):
                    self.write_binaries()
                    if invalid == "missing staged":
                        path = self.stage / binary
                        path.write_bytes(path.read_bytes().replace(needle.encode(), b"absent"))
                    else:
                        with (self.live / binary).open("ab") as dest:
                            dest.write(needle.encode() + b"\n")
                    result, card = self.run_card()
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("need staged >= 1 / live 0", result.stderr)
                    self.assertIsNone(card)

    def test_control_refusal_writes_no_card(self):
        self.store(7)
        for binary, needle in [("ck-basal", "basal control"), ("ck-basal-worker", "worker control")]:
            for directory in [self.stage, self.live]:
                with self.subTest(binary=binary, directory=directory):
                    self.write_binaries()
                    path = directory / binary
                    path.write_bytes(path.read_bytes().replace(needle.encode(), b"absent"))
                    result, card = self.run_card()
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("need both >= 1", result.stderr)
                    self.assertIsNone(card)

    def test_update_requires_each_option_and_both_live_files(self):
        self.store(7)
        for index in range(0, len(OPTIONS), 2):
            with self.subTest(missing=OPTIONS[index]):
                result, card = self.run_card(OPTIONS[:index] + OPTIONS[index + 2:])
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("an update requires", result.stderr)
                self.assertIsNone(card)
        (self.live / "ck-basal-worker").unlink()
        result, card = self.run_card()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("needs the live destination", result.stderr)
        self.assertIsNone(card)

    def test_missing_store_is_not_created(self):
        (self.share / "basal").mkdir()
        result, card = self.run_card()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("cannot compare", result.stderr)
        self.assertIsNone(card)
        self.assertFalse((self.share / "basal/store.db").exists())

    def test_live_schema_reads_committed_wal(self):
        path = self.store(6)
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA wal_autocheckpoint=0")
            db.execute("INSERT INTO cortexkit_schema_version VALUES (7)")
            db.commit()
            self.assertTrue(Path(str(path) + "-wal").exists())
            card = self.success()
            self.assertIn("build schema 7 / live schema 7", card)
            self.assertNotIn("--migrates", card)

    def test_push_event_ci_run_not_newer_nightly(self):
        self.store(7)
        card = self.success()
        self.assertIn("CI for that commit (push event): completed success, https://example.test/push", card)
        self.assertNotIn("nightly", card)
        args = json.loads((self.home / "gh-args.json").read_text())
        self.assertEqual(args[args.index("--commit") + 1], SHA)
        self.assertEqual(args[args.index("--event") + 1], "push")
        self.assertEqual(args[args.index("--workflow") + 1], "CI")

    def test_literal_needles_are_preserved_in_commands(self):
        self.store(7)
        needle = "new 'basal' $(false)"
        path = self.stage / "ck-basal"
        path.write_bytes(path.read_bytes().replace(b"new basal", needle.encode()))
        options = OPTIONS.copy()
        options[1] = needle
        basal = next(cmd for cmd in self.commands(self.success(options))
                     if str(self.stage / "ck-basal") in cmd)
        self.assertEqual(basal[basal.index("--marker") + 1], needle)


if __name__ == "__main__":
    unittest.main(verbosity=2)
