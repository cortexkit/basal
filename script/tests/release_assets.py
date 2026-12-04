"""Exercise the release asset format and verification without building Rust."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile

from script.release import assets


REVISION = "a" * 40
VERSION = "0.1.0"
BINARIES = ("ck-basal", "ck-basal-worker")
UNIX_TARGETS = ("darwin-arm64", "linux-x64", "linux-arm64")
WINDOWS_TARGETS = ("windows-x64", "windows-arm64")
TARGETS = (*UNIX_TARGETS, *WINDOWS_TARGETS)


def readelf_fixture(*versions):
    # Exporting a new version is not the same as requiring it.
    return """
Version definition section '.gnu.version_d' contains 1 entry:
  0x0000: Rev: 1  Flags: none  Index: 2  Cnt: 1  Name: GLIBC_9.99

Version needs section '.gnu.version_r' contains 2 entries:
  0x0000: Version: 1  File: libgcc_s.so.1  Cnt: 1
  0x0010:   Name: GCC_3.0  Flags: none  Version: 2
""" + f"  0x0020: Version: 1  File: libc.so.6  Cnt: {len(versions)}\n" + "".join(
        f"  0x{(index + 3) * 16:04x}:   Name: {version}  Flags: none  Version: {index + 3}\n"
        for index, version in enumerate(versions)
    )


class ReleaseAssets(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.source = self.root / "source"
        self.source.mkdir()
        self.built = self.root / "built"

    def pack(self, target, binary):
        assets.pack(argparse.Namespace(source=self.source, directory=self.built, target=target, binary=binary))

    def args(self, target):
        return argparse.Namespace(directory=self.built, target=target, revision=REVISION, version=VERSION)

    def build_pair(self, target, worker_revision=REVISION, dirty=False, confinement_ok=False):
        parent = self.source / "ck-basal"
        manifest = {"module_id": "basal", "module_version": VERSION, "provenance": {"build_git_sha": REVISION}}
        parent.write_text(f'''#!/usr/bin/env python3
import pathlib, sys
self = pathlib.Path(sys.argv[0])
assert self.name == "ckdev-basal"
assert self.with_name(self.name + "-worker").is_file()
if sys.argv[1] == "--version":
    print("ck-basal {VERSION} ({REVISION})")
elif sys.argv[1] == "--manifest":
    print({json.dumps(manifest)!r})
else:
    sys.exit(2)
''')
        worker = self.source / "ck-basal-worker"
        worker_version = f"ck-basal-worker 0.2.0 ({worker_revision}{', dirty' if dirty else ''})"
        worker.write_text(f'''#!/usr/bin/env python3
import pathlib, sys
assert pathlib.Path(sys.argv[0]).name == "ckdev-basal-worker"
if sys.argv[1] == "--version":
    print({worker_version!r})
elif sys.argv[1] == "--gate-fixture":
    sys.exit({0 if confinement_ok else 3})
else:
    sys.exit(2)
''')
        for binary in (parent, worker):
            binary.chmod(0o755)
            self.pack(target, binary.name)

    # These probes exercise the actual launch path using scripts, not ELF binaries.
    @patch.object(assets, "verify_glibc")
    def test_checksums_follow_verifying_both_archive_members_side_by_side(self, _verify_glibc):
        self.build_pair("linux-x64")
        assets.verify_target(self.args("linux-x64"))
        for binary in BINARIES:
            archive = self.built / f"{binary}-linux-x64.zip"
            digest = hashlib.sha256(archive.read_bytes()).hexdigest()
            self.assertEqual(archive.with_suffix(".zip.sha256").read_text(), f"{digest}  {archive.name}\n")

    @patch.object(assets, "verify_glibc")
    def test_rejects_dirty_or_mismatched_worker(self, _verify_glibc):
        for index, (revision, dirty) in enumerate((("b" * 40, False), (REVISION, True))):
            with self.subTest(revision=revision, dirty=dirty):
                self.built = self.root / f"built-{index}"
                self.build_pair("linux-x64", worker_revision=revision, dirty=dirty)
                with self.assertRaisesRegex(ValueError, "ck-basal-worker-linux-x64.zip: unexpected --version"):
                    assets.verify_target(self.args("linux-x64"))
                self.assertEqual(list(self.built.glob("*.sha256")), [])

    def stub_readelf(self):
        # Feed GNU readelf output through the real command path on any test host.
        readelf = self.root / "readelf"
        readelf.write_text('''#!/bin/sh
test "$#" = 4 && test "$1 $2 $3" = '--wide --version-info --' && test "$LC_ALL" = C || exit 2
exec cat -- "$4"
''')
        readelf.chmod(0o755)
        return patch.dict(os.environ, PATH=f"{readelf.parent}{os.pathsep}{os.defpath}")

    def pack_linux_readelf_pair(self, target, *, too_new=None):
        self.built = self.root / f"built-{target}-{too_new}"
        for binary in BINARIES:
            versions = ("GLIBC_2.4", "GLIBC_2.28")
            if binary == too_new:
                versions += ("GLIBC_2.29",)
            path = self.source / binary
            path.write_text(readelf_fixture(*versions))
            path.chmod(0o755)
            self.pack(target, binary)

    def mock_linux_probes(self):
        manifest = {"module_id": "basal", "module_version": VERSION, "provenance": {"build_git_sha": REVISION}}
        return patch.object(assets, "probe", side_effect=[
            f"ck-basal {VERSION} ({REVISION})", json.dumps(manifest), f"ck-basal-worker 0.2.0 ({REVISION})",
        ])

    def test_glibc_guard_rejects_either_linux_binary_above_2_28(self):
        for target in ("linux-x64", "linux-arm64"):
            for binary in BINARIES:
                with self.subTest(target=target, binary=binary), self.stub_readelf(), self.mock_linux_probes() as probe:
                    self.pack_linux_readelf_pair(target, too_new=binary)
                    with self.assertRaisesRegex(ValueError, rf"{binary}-{target}\.zip: requires GLIBC_2\.29"):
                        assets.verify_target(self.args(target))
                    probe.assert_not_called()
                    self.assertEqual(list(self.built.glob("*.sha256")), [])

    def test_glibc_guard_accepts_linux_binaries_at_or_below_2_28(self):
        for target in ("linux-x64", "linux-arm64"):
            with self.subTest(target=target), self.stub_readelf(), self.mock_linux_probes():
                self.pack_linux_readelf_pair(target)
                assets.verify_target(self.args(target))
                self.assertEqual(len(list(self.built.glob("*.sha256"))), 2)

    def test_check_glibc_command_reports_the_numeric_maximum_and_fails_above_2_28(self):
        basal, worker = (self.source / binary for binary in BINARIES)
        basal.write_text(readelf_fixture("GLIBC_2.28", "GLIBC_2.4"))
        worker.write_text(readelf_fixture("GLIBC_2.4", "GLIBC_2.29"))
        with self.stub_readelf():
            result = subprocess.run([sys.executable, assets.__file__, "check-glibc", basal, worker],
                                    capture_output=True, text=True, check=False)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertEqual(result.stdout.splitlines(), [
            f"{basal}: requires GLIBC_2.28 (limit GLIBC_2.28)",
            f"{worker}: requires GLIBC_2.29 (limit GLIBC_2.28)",
        ])
        self.assertIn(f"{worker}: requires GLIBC_2.29, not supported by glibc 2.28", result.stderr)

    def test_macos_worker_gate_must_accept_the_extracted_worker(self):
        gate = self.root / "sign-worker.sh"
        gate.write_text('''set -eu
[ "$1" = verify ]
[ "$BASAL_WORKER_IDENTIFIER" = ck-basal-worker ]
"$2" --gate-fixture
''')
        for passes in (False, True):
            with self.subTest(gate_passes=passes), patch.object(assets, "WORKER_GATE", gate):
                self.built = self.root / f"built-{passes}"
                self.build_pair("darwin-arm64", confinement_ok=passes)
                if passes:
                    assets.verify_target(self.args("darwin-arm64"))
                    self.assertEqual(len(list(self.built.glob("*.sha256"))), 2)
                else:
                    with self.assertRaises(subprocess.CalledProcessError) as failure:
                        assets.verify_target(self.args("darwin-arm64"))
                    self.assertEqual(failure.exception.returncode, 3)
                    self.assertEqual(list(self.built.glob("*.sha256")), [])

    def make_inventory(self):
        for target in TARGETS:
            for binary in BINARIES:
                name = binary + (".exe" if target in WINDOWS_TARGETS else "")
                path = self.source / name
                path.write_text(f"fixture for {binary} on {target}\n")
                path.chmod(0o644 if target in WINDOWS_TARGETS else 0o755)
                self.pack(target, binary)
                archive = self.built / f"{binary}-{target}.zip"
                with ZipFile(archive) as zipped:
                    self.assertEqual(zipped.namelist(), [name])
                digest = hashlib.sha256(archive.read_bytes()).hexdigest()
                archive.with_suffix(".zip.sha256").write_text(f"{digest}  {archive.name}\n")

    def assemble(self, output, *, dry_run=False, publish_windows=False):
        assets.assemble(argparse.Namespace(directory=self.built, output=output, revision=REVISION,
                                            dry_run=dry_run, publish_windows=publish_windows))

    def test_windows_assets_are_published_only_for_rehearsals_or_with_ci_approval(self):
        self.make_inventory()
        dry = self.root / "dry"
        release = self.root / "release"
        approved = self.root / "approved"
        with patch.dict(os.environ, {"BASAL_REQUIRES_CORE": ""}):
            with self.assertRaisesRegex(ValueError, "BASAL_REQUIRES_CORE must be set"):
                self.assemble(release)
            self.assemble(dry, dry_run=True)
        with patch.dict(os.environ, {"BASAL_REQUIRES_CORE": "1.2.3"}):
            self.assemble(release)
            self.assemble(approved, publish_windows=True)
        manifest = {"binaries": {"ck-basal": {"reports": REVISION},
                                 "ck-basal-worker": {"reports": None}}}
        self.assertEqual(json.loads((dry / "release-manifest.json").read_text()), manifest)
        self.assertEqual(json.loads((release / "release-manifest.json").read_text()),
                         {**manifest, "requires_core": "1.2.3"})
        for output, targets in ((dry, TARGETS), (release, UNIX_TARGETS), (approved, TARGETS)):
            with self.subTest(output=output.name):
                expected = {f"{binary}-{target}.zip{suffix}"
                            for binary in BINARIES for target in targets for suffix in ("", ".sha256")}
                self.assertEqual({p.name for p in output.glob("*.zip*")}, expected)

    def test_assembly_publishes_the_module_page_with_a_checksum_sidecar(self):
        self.assertTrue(assets.MODULE_PAGE.is_file(), assets.MODULE_PAGE)
        self.make_inventory()
        page = self.root / "page.md"
        page.write_text("## Intro\n\nFixture page.\n")
        output = self.root / "release"
        with patch.object(assets, "MODULE_PAGE", page), patch.dict(os.environ, {"BASAL_REQUIRES_CORE": "1.2.3"}):
            self.assemble(output)
        published = output / "module-basal.md"
        self.assertEqual(published.read_bytes(), page.read_bytes())
        digest = hashlib.sha256(page.read_bytes()).hexdigest()
        self.assertEqual((output / "module-basal.md.sha256").read_text(), f"{digest}  module-basal.md\n")

    def test_assembly_refuses_corrupt_windows_archive_even_when_withheld(self):
        self.make_inventory()
        for target in WINDOWS_TARGETS:
            with self.subTest(target=target), patch.dict(os.environ, {"BASAL_REQUIRES_CORE": "1.2.3"}):
                archive = self.built / f"ck-basal-worker-{target}.zip"
                original = archive.read_bytes()
                archive.write_bytes(b"not the archived worker")
                try:
                    error = rf"ck-basal-worker-{target}\.zip\.sha256: checksum does not match"
                    with self.assertRaisesRegex(ValueError, error):
                        self.assemble(self.root / f"release-{target}")
                finally:
                    archive.write_bytes(original)
