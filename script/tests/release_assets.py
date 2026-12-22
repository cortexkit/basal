"""Exercise the release asset format and verification without building Rust."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import struct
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


def pe_fixture(*, direct=(), delay=(), by_address=False, pe32=False):
    # One section with room for both tables, their zero terminators, and names.
    image = bytearray(0x600)
    image[:2] = b"MZ"
    struct.pack_into("<I", image, 0x3C, 0x80)
    image[0x80:0x84] = b"PE\0\0"
    optional = 0x98
    optional_size = 0xE0 if pe32 else 0xF0
    machine = 0x14C if pe32 else 0x8664
    struct.pack_into("<HHIIIHH", image, 0x84, machine, 1, 0, 0, 0, optional_size, 2)
    image_base = 0x400000 if pe32 or by_address else 0x140000000
    if pe32:
        struct.pack_into("<H", image, optional, 0x10B)
        struct.pack_into("<I", image, optional + 28, image_base)
        directories = optional + 96
    else:
        struct.pack_into("<H", image, optional, 0x20B)
        struct.pack_into("<Q", image, optional + 24, image_base)
        directories = optional + 112
    struct.pack_into("<I", image, directories - 4, 16)
    struct.pack_into("<I", image, optional + 60, 0x200)
    struct.pack_into("<8sIIII", image, optional + optional_size, b".rdata", 0x400, 0x1000, 0x400, 0x200)

    name_offset = 0x300
    for index, names, offset, stride in ((1, direct, 0x200, 20), (13, delay, 0x280, 32)):
        if not names:
            continue
        struct.pack_into("<II", image, directories + 8 * index, offset + 0xE00, (len(names) + 1) * stride)
        for dll in names:
            name_rva = name_offset + 0xE00
            name = dll.encode("ascii") + b"\0"
            image[name_offset:name_offset + len(name)] = name
            name_offset += len(name)
            if index == 1:
                struct.pack_into("<I", image, offset + 12, name_rva)
            elif by_address:
                struct.pack_into("<II", image, offset, 0, image_base + name_rva)
            else:
                struct.pack_into("<II", image, offset, 1, name_rva)
            offset += stride
    return image


class ReleaseAssets(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.source = self.root / "source"
        self.source.mkdir()
        self.built = self.root / "built"
        self.notices = self.root / "notices"
        for binary in BINARIES:
            path = self.notices / binary / assets.NOTICE_NAME
            path.parent.mkdir(parents=True)
            path.write_bytes(f"Third-party notices for {binary}\n".encode())

    def pack(self, target, binary):
        assets.pack(argparse.Namespace(source=self.source, directory=self.built, target=target,
                                       binary=binary, notices=self.notices))

    def args(self, target):
        return argparse.Namespace(directory=self.built, target=target, revision=REVISION,
                                  version=VERSION, notices=self.notices)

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
    def test_verify_target_refuses_missing_notices(self, _verify_glibc):
        self.build_pair("linux-x64")
        path = self.built / "ck-basal-worker-linux-x64.zip"
        with ZipFile(path, "w") as archive:
            archive.write(self.source / "ck-basal-worker", "ck-basal-worker")
        with self.assertRaisesRegex(ValueError, r"ck-basal-worker-linux-x64\.zip: expected only .*THIRD-PARTY-NOTICES\.md"):
            assets.verify_target(self.args("linux-x64"))
        self.assertEqual(list(self.built.glob("*.sha256")), [])

    @patch.object(assets, "verify_glibc")
    def test_verify_target_refuses_stale_notices(self, _verify_glibc):
        self.build_pair("linux-x64")
        path = self.notices / "ck-basal-worker" / "THIRD-PARTY-NOTICES.md"
        path.write_bytes(path.read_bytes().replace(b"Third-party", b"Stale-party"))
        with self.assertRaisesRegex(ValueError, r"ck-basal-worker-linux-x64\.zip: THIRD-PARTY-NOTICES\.md does not match"):
            assets.verify_target(self.args("linux-x64"))
        self.assertEqual(list(self.built.glob("*.sha256")), [])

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

    def windows_fixture(self, image):
        path = self.source / "fixture.exe"
        path.write_bytes(image)
        return path

    def test_windows_crt_accepts_system_dlls_and_ucrt(self):
        path = self.windows_fixture(pe_fixture(
            direct=("KERNEL32.dll", "msvcrt.dll", "ucrtbase.dll"),
            delay=("api-ms-win-crt-runtime-l1-1-0.dll",),
        ))
        assets.verify_windows_crt(path, path.name)

    def test_windows_crt_command_refuses_direct_vcruntime(self):
        path = self.windows_fixture(pe_fixture(direct=("KERNEL32.dll", "VCRUNTIME140.dll")))
        result = subprocess.run([sys.executable, assets.__file__, "check-windows-crt", path],
                                capture_output=True, text=True, check=False)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn(f"{path}: imports Visual C++ runtime DLL(s): VCRUNTIME140.dll", result.stderr)

    def test_windows_crt_refuses_delay_loaded_msvcp(self):
        path = self.windows_fixture(pe_fixture(delay=("MSVCP140.dll",)))
        with self.assertRaisesRegex(ValueError, r"fixture\.exe: imports .* MSVCP140\.dll"):
            assets.verify_windows_crt(path, path.name)

    def test_windows_crt_refuses_by_address_delay_import(self):
        for pe32 in (False, True):
            with self.subTest(pe32=pe32):
                path = self.windows_fixture(pe_fixture(delay=("mSvCp140_1.DlL",), by_address=True, pe32=pe32))
                with self.assertRaisesRegex(ValueError, r"fixture\.exe: imports .* mSvCp140_1\.DlL"):
                    assets.verify_windows_crt(path, path.name)

    def test_windows_crt_refuses_other_redistributable_families(self):
        for dll in ("MSVCR120.dll", "CONCRT140.dll", "VCOMP140.dll", "VCCORLIB140.dll", "UCRTBASED.DLL"):
            with self.subTest(dll=dll):
                path = self.windows_fixture(pe_fixture(direct=(dll,)))
                with self.assertRaises(ValueError) as failure:
                    assets.verify_windows_crt(path, path.name)
                self.assertEqual(str(failure.exception), f"fixture.exe: imports Visual C++ runtime DLL(s): {dll}")

    def test_windows_crt_refuses_non_pe(self):
        path = self.windows_fixture(b"not a PE file")
        with self.assertRaisesRegex(ValueError, r"fixture\.exe: invalid PE: missing PE DOS signature"):
            assets.verify_windows_crt(path, path.name)

    def test_windows_crt_refuses_truncated_delay_directory(self):
        path = self.windows_fixture(pe_fixture(delay=("KERNEL32.dll",))[:0x290])
        with self.assertRaisesRegex(ValueError, r"fixture\.exe: invalid PE: truncated PE import directory 13"):
            assets.verify_windows_crt(path, path.name)

    def test_windows_crt_checks_both_packaged_binaries_before_checksums(self):
        for target in WINDOWS_TARGETS:
            for blocked in BINARIES:
                with self.subTest(target=target, blocked=blocked), patch.object(assets, "probe") as probe:
                    self.built = self.root / f"built-{target}-{blocked}"
                    for binary in BINARIES:
                        path = self.source / f"{binary}.exe"
                        imports = ("VCRUNTIME140.dll",) if binary == blocked else ()
                        path.write_bytes(pe_fixture(direct=imports))
                        self.pack(target, binary)
                        # The check must read the archive member, not the build output.
                        path.write_bytes(pe_fixture())
                    error = rf"{blocked}-{target}\.zip: {blocked}\.exe: .* VCRUNTIME140\.dll"
                    with self.assertRaisesRegex(ValueError, error):
                        assets.verify_target(self.args(target))
                    probe.assert_not_called()
                    self.assertEqual(list(self.built.glob("*.sha256")), [])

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

    def write_program_bytes(self, contents):
        path = self.source / "program"
        path.write_bytes(contents)
        return path

    def test_build_paths_refuses_macos_runner_home(self):
        example = "/Users/runner/.cargo/registry/src/index.crates.io-abc/tokio-1.0.0/src/lib.rs"
        path = self.write_program_bytes(b"\0" + example.encode() + b"\0")
        with self.assertRaises(ValueError) as failure:
            assets.check_build_paths(path, self.root / "checkout")
        self.assertIn("/Users/runner/", str(failure.exception))
        self.assertIn(example, str(failure.exception))

    def test_build_paths_refuses_linux_runner_home(self):
        example = "/home/runner/work/basal/crates/basal-core/src/lib.rs"
        path = self.write_program_bytes(b"\0" + example.encode() + b"\0")
        with self.assertRaises(ValueError) as failure:
            assets.check_build_paths(path, self.root / "checkout")
        self.assertIn("/home/runner/", str(failure.exception))
        self.assertIn(example, str(failure.exception))

    def test_build_paths_refuses_windows_workspace_root_with_either_slash(self):
        for example in (r"D:\a\basal\basal\src\main.rs", "D:/a/basal/basal/src/main.rs", r"C:\a\lib.rs"):
            with self.subTest(example=example):
                path = self.write_program_bytes(b"\0" + example.encode() + b"\0")
                with self.assertRaises(ValueError) as failure:
                    assets.check_build_paths(path, self.root / "checkout")
                self.assertIn(example, str(failure.exception))

    def test_build_paths_refuses_windows_runner_home_with_either_slash(self):
        for example in (r"C:\Users\runner\.cargo\registry\src\lib.rs", "C:/Users/runner/.cargo/registry/src/lib.rs"):
            with self.subTest(example=example):
                path = self.write_program_bytes(b"\0" + example.encode() + b"\0")
                with self.assertRaises(ValueError) as failure:
                    assets.check_build_paths(path, self.root / "checkout")
                self.assertIn(example, str(failure.exception))

    def test_build_paths_refuses_windows_runneradmin_home_with_either_slash(self):
        for example in (r"C:\Users\runneradmin\.cargo\registry\src\lib.rs", "D:/Users/runneradmin/.cargo/registry/src/lib.rs"):
            with self.subTest(example=example):
                path = self.write_program_bytes(b"\0" + example.encode() + b"\0")
                with self.assertRaises(ValueError) as failure:
                    assets.check_build_paths(path, self.root / "checkout")
                self.assertIn(example, str(failure.exception))

    def test_build_paths_refuses_checkout_folder_with_either_slash(self):
        for checkout, suffix in (
            (self.root / "checkout", "/crates/basal-core/src/lib.rs"),
            (Path("D:/work/checkout"), r"\src\main.rs"),
            (Path("D:/work/checkout"), "/src/main.rs"),
        ):
            example = f"{checkout}{suffix}"
            with self.subTest(example=example):
                path = self.write_program_bytes(b"\0" + example.encode() + b"\0")
                with self.assertRaises(ValueError) as failure:
                    assets.check_build_paths(path, checkout)
                self.assertIn(str(checkout), str(failure.exception))

    def test_build_paths_quotes_one_example_for_each_root_kind_found(self):
        examples = (
            "/Users/runner/.cargo/a.rs",
            "/home/runner/work/b.rs",
            r"D:\a\repo\c.rs",
            r"C:\Users\runner\.cargo\d.rs",
        )
        path = self.write_program_bytes("\0".join(examples).encode())
        with self.assertRaises(ValueError) as failure:
            assets.check_build_paths(path, self.root / "checkout")
        for example in examples:
            self.assertIn(f'"{example}"', str(failure.exception))

    def test_build_paths_allows_remapped_and_similar_prefixes(self):
        checkout = self.root / "checkout"
        allowed = (
            "/cargo/registry/src/index.crates.io-abc/tokio-1.4.0/src/runtime/mod.rs",
            "/basal/crates/basal-core/src/lib.rs",
            "/Users/<name>/example",
            "/Users/<name>/example/src/main.rs",
            "/home/runnership/work/src/main.rs",
            f"{checkout}-old/crates/basal-core/src/lib.rs",
            f"{checkout}2/src/lib.rs",
            f"{checkout}",
        )
        for example in allowed:
            with self.subTest(example=example):
                path = self.write_program_bytes(b"\0" + example.encode() + b"\0")
                assets.check_build_paths(path, checkout)

    @patch.object(assets, "verify_glibc")
    def test_verify_target_refuses_build_paths_for_every_target_without_checksums(self, _verify_glibc):
        cases = (
            ("/Users/runner/.cargo/registry/src/lib.rs", "/Users/runner/"),
            ("/home/runner/.cargo/registry/src/lib.rs", "/home/runner/"),
            (r"D:\a\basal\basal\src\main.rs", "D:\\a\\"),
            ("C:/Users/runner/.cargo/registry/src/lib.rs", "C:/Users/runner/"),
            (r"C:\Users\runneradmin\.cargo\registry\src\lib.rs", "C:\\Users\\runneradmin\\"),
        )
        for index, (target, binary) in enumerate((t, b) for t in TARGETS for b in BINARIES):
            payload, expected = cases[index % len(cases)]
            with self.subTest(target=target, binary=binary), patch.object(assets, "probe") as probe:
                self.source = self.root / f"source-{index}"
                self.source.mkdir()
                self.built = self.root / f"built-{index}"
                for member in BINARIES:
                    name = assets.member_name(target, member)
                    path = self.source / name
                    if target in WINDOWS_TARGETS:
                        contents = bytes(pe_fixture())
                    else:
                        contents = b"#!/usr/bin/env python3\n"
                    if member == binary:
                        contents += b"\0" + payload.encode() + b"\0"
                    path.write_bytes(contents)
                    path.chmod(0o644 if target in WINDOWS_TARGETS else 0o755)
                    self.pack(target, member)
                with self.assertRaises(ValueError) as failure:
                    assets.verify_target(self.args(target))
                self.assertIn(expected, str(failure.exception))
                probe.assert_not_called()
                self.assertEqual(list(self.built.glob("*.sha256")), [])

    @patch.object(assets, "verify_glibc")
    def test_verify_target_refuses_its_own_checkout_path_in_a_program(self, _verify_glibc):
        payload = f"{assets.CHECKOUT}/crates/basal-core/src/lib.rs"
        for binary in BINARIES:
            path = self.source / binary
            path.write_text("#!/usr/bin/env python3\n")
            if binary == "ck-basal-worker":
                with path.open("ab") as output:
                    output.write(f"# {payload}\n".encode())
            path.chmod(0o755)
            self.pack("linux-x64", binary)
        with self.assertRaises(ValueError) as failure:
            assets.verify_target(self.args("linux-x64"))
        self.assertIn(str(assets.CHECKOUT), str(failure.exception))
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
                    self.assertCountEqual(zipped.namelist(), [name, "THIRD-PARTY-NOTICES.md"])
                    self.assertEqual(zipped.read("THIRD-PARTY-NOTICES.md"),
                                     f"Third-party notices for {binary}\n".encode())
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
                                 "ck-basal-worker": {"reports": None}},
                    "stores": {"store.db": assets.store_schema()}}
        self.assertEqual(json.loads((dry / "release-manifest.json").read_text()), manifest)
        self.assertEqual(json.loads((release / "release-manifest.json").read_text()),
                         {**manifest, "requires_core": "1.2.3"})
        for output, targets in ((dry, TARGETS), (release, UNIX_TARGETS), (approved, TARGETS)):
            with self.subTest(output=output.name):
                expected = {f"{binary}-{target}.zip{suffix}"
                            for binary in BINARIES for target in targets for suffix in ("", ".sha256")}
                self.assertEqual({p.name for p in output.glob("*.zip*")}, expected)

    def test_the_store_version_is_the_newest_migration(self):
        schema = self.root / "schema.rs"
        with patch.object(assets, "SCHEMA", schema):
            schema.write_text("        version: 1,\n        version: 2,\n        version: 7,\n")
            self.assertEqual(assets.store_schema(), 7)
            schema.write_text("pub const NOTHING: u32 = 1;\n")
            with self.assertRaisesRegex(ValueError, "no migration versions"):
                assets.store_schema()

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
