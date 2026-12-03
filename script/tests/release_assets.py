"""Exercise the release asset format and verification without building Rust."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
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


def linux_elf_fixture(machine, versions):
    # An unreferenced version-looking string must not affect verification.
    strings = bytearray(b"\0GLIBC_9.99\0")

    def intern(text):
        offset = len(strings)
        strings.extend(text.encode("ascii") + b"\0")
        return offset

    # Use multiple dependencies and multiple versions of libc so the check
    # must follow both kinds of relative link to reach a planted requirement.
    needs = bytearray()
    dependencies = [("libgcc_s.so.1", ("GCC_3.0",)), ("libc.so.6", versions)]
    version_index = 2
    for lib_index, (library, required) in enumerate(dependencies):
        next_need = 16 * (1 + len(required)) if lib_index + 1 < len(dependencies) else 0
        needs.extend(struct.pack("<HHIII", 1, len(required), intern(library), 16, next_need))
        for index, name in enumerate(required):
            next_aux = 16 if index + 1 < len(required) else 0
            needs.extend(struct.pack("<IHHII", 0, 0, version_index, intern(name), next_aux))
            version_index += 1

    section_names = b"\0.dynstr\0.gnu.version_r\0.shstrtab\0"
    strings_offset = 64
    needs_offset = strings_offset + len(strings)
    names_offset = needs_offset + len(needs)
    table_offset = names_offset + len(section_names)
    header = struct.pack("<16sHHIQQQIHHHHHH", b"\x7fELF\x02\x01\x01", 3, machine, 1,
                         0, 0, table_offset, 0, 64, 0, 0, 64, 4, 3)
    section = struct.Struct("<IIQQQQIIQQ")
    return b"".join((header, strings, needs, section_names, bytes(section.size),
                     section.pack(1, 3, 0, 0, strings_offset, len(strings), 0, 0, 1, 0),
                     section.pack(section_names.index(b".gnu.version_r"), 0x6fff_fffe, 0, 0,
                                  needs_offset, len(needs), 1, len(dependencies), 1, 0),
                     section.pack(section_names.index(b".shstrtab"), 3, 0, 0,
                                  names_offset, len(section_names), 0, 0, 1, 0)))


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

    def pack_linux_elf_pair(self, target, machine, *, too_new=None):
        self.built = self.root / f"built-{target}-{too_new}"
        for binary in BINARIES:
            versions = ("GLIBC_2.17", "GLIBC_2.34")
            if binary == too_new:
                versions += ("GLIBC_2.35",)
            path = self.source / binary
            path.write_bytes(linux_elf_fixture(machine, versions))
            path.chmod(0o755)
            self.pack(target, binary)

    def mock_linux_probes(self):
        manifest = {"module_id": "basal", "module_version": VERSION, "provenance": {"build_git_sha": REVISION}}
        return patch.object(assets, "probe", side_effect=[
            f"ck-basal {VERSION} ({REVISION})", json.dumps(manifest), f"ck-basal-worker 0.2.0 ({REVISION})",
        ])

    def test_glibc_guard_rejects_either_linux_binary_above_2_34(self):
        for target, machine in (("linux-x64", 62), ("linux-arm64", 183)):
            for binary in BINARIES:
                with self.subTest(target=target, binary=binary), self.mock_linux_probes() as probe:
                    self.pack_linux_elf_pair(target, machine, too_new=binary)
                    with self.assertRaisesRegex(ValueError, rf"{binary}-{target}\.zip: requires GLIBC_2\.35"):
                        assets.verify_target(self.args(target))
                    probe.assert_not_called()
                    self.assertEqual(list(self.built.glob("*.sha256")), [])

    def test_glibc_guard_accepts_linux_binaries_at_or_below_2_34(self):
        for target, machine in (("linux-x64", 62), ("linux-arm64", 183)):
            with self.subTest(target=target), self.mock_linux_probes():
                self.pack_linux_elf_pair(target, machine)
                assets.verify_target(self.args(target))
                self.assertEqual(len(list(self.built.glob("*.sha256"))), 2)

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
