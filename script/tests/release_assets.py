"""Exercise the release asset format and verification without building Rust."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import struct
import subprocess
import sys
import tempfile
import textwrap
import unittest
from unittest.mock import patch
from zipfile import ZipFile, ZipInfo

from script.release import assets


REVISION = "a" * 40
VERSION = "0.1.0"
BINARIES = ("ck-basal", "ck-basal-worker")
MACOS_TARGETS = ("darwin-arm64", "darwin-x64")
WINDOWS_TARGETS = ("windows-x64", "windows-arm64")
TARGETS = (*MACOS_TARGETS, "linux-x64", "linux-arm64", *WINDOWS_TARGETS)
CHECKOUT = Path(__file__).resolve().parents[2]
WORKFLOW = CHECKOUT / ".github/workflows/release.yml"
APP_PROGRAM = "CortexKit.app/Contents/MacOS/ck-basal"
APP_NOTICES = "CortexKit.app/Contents/Resources/THIRD-PARTY-NOTICES.md"
APP_TICKET = "CortexKit.app/Contents/CodeResources"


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
        # These Mac programs are executable scripts, not Mach-O binaries.
        linkage = patch.object(assets, "macos_linkage", return_value=(
            "program:\n\t/usr/lib/libSystem.B.dylib (compatibility version 1.0.0)\n"
            "\t/System/Library/Frameworks/Security.framework/Versions/A/Security (compatibility version 1.0.0)\n"))
        self.linkage = linkage.start()
        self.addCleanup(linkage.stop)
        for binary in BINARIES:
            path = self.notices / binary / assets.NOTICE_NAME
            path.parent.mkdir(parents=True)
            path.write_bytes(f"Third-party notices for {binary}\n".encode())

    def pack(self, target, binary):
        assets.pack(argparse.Namespace(source=self.source, directory=self.built, target=target,
                                       binary=binary, notices=self.notices))

    def pack_app(self, target, change=lambda files: None):
        """Write the ZIP that commons' macos-module-app step makes, folder entries included.

        `change` edits the map from each file's name to its contents and mode.
        """
        contents = "CortexKit.app/Contents"
        files = {
            f"{contents}/Info.plist": (b"facts", 0o100644),
            APP_PROGRAM: ((self.source / "ck-basal").read_bytes(), 0o100755),
            f"{contents}/Resources/CortexKit.icns": (b"picture", 0o100644),
            APP_NOTICES: ((self.notices / "ck-basal" / assets.NOTICE_NAME).read_bytes(), 0o100644),
            f"{contents}/_CodeSignature/CodeResources": (b"seal", 0o100644),
            APP_TICKET: (b"ticket", 0o100644),
        }
        change(files)
        self.built.mkdir(parents=True, exist_ok=True)
        with ZipFile(self.built / f"ck-basal-{target}.zip", "w") as archive:
            for folder in ("", "/Contents", "/Contents/MacOS", "/Contents/Resources", "/Contents/_CodeSignature"):
                archive.writestr(ZipInfo(f"CortexKit.app{folder}/"), b"")
            for name, (data, mode) in files.items():
                entry = ZipInfo(name)
                entry.external_attr = mode << 16
                archive.writestr(entry, data)

    def args(self, target, macos_app=False):
        return argparse.Namespace(directory=self.built, target=target, revision=REVISION,
                                  version=VERSION, notices=self.notices, macos_app=macos_app)

    def build_pair(self, target, worker_revision=REVISION, dirty=False, confinement_ok=False, macos_app=False,
                   revision=REVISION, manifest_revision=REVISION):
        parent = self.source / "ck-basal"
        manifest = {"module_id": "basal", "module_version": VERSION, "provenance": {"build_git_sha": manifest_revision}}
        parent.write_text(f'''#!/usr/bin/env python3
import pathlib, sys
self = pathlib.Path(sys.argv[0])
assert self.name == "ckdev-basal"
assert self.with_name(self.name + "-worker").is_file()
# A program inside an app is started through a link, and macOS needs the whole app.
assert self.is_symlink() == {macos_app}
assert not self.is_symlink() or (self.resolve().parents[1] / "Info.plist").is_file()
if sys.argv[1] == "--version":
    print("ck-basal {VERSION} ({revision})")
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
            if macos_app and binary == parent:
                self.pack_app(target)
            else:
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

    def test_macos_requires_system_libraries_before_starting_either_program(self):
        for target in MACOS_TARGETS:
            self.build_pair(target, macos_app=True)
            for blocked in BINARIES:
                for bad in ("", "program:\n", "program:\n\t/usr/local/opt/openssl/lib/libssl.dylib\n",
                            "program:\n\t/opt/homebrew/lib/libssl.dylib\n", "program:\n\t@rpath/libssl.dylib\n"):
                    with self.subTest(target=target, binary=blocked, linkage=bad), patch.object(assets, "probe") as probe:
                        self.linkage.side_effect = lambda path: (
                            bad if path.name == blocked.replace("ck-", "ckdev-") else self.linkage.return_value)
                        with self.assertRaisesRegex(ValueError, rf"{blocked}-{target}\.zip: .*macOS library"):
                            assets.verify_target(self.args(target, macos_app=True))
                        probe.assert_not_called()
                        self.assertEqual(list(self.built.glob("*.sha256")), [])

    def test_macos_worker_gate_must_accept_the_extracted_worker(self):
        gate = self.root / "sign-worker.sh"
        gate.write_text('''set -eu
[ "$1" = verify ]
[ "$BASAL_WORKER_IDENTIFIER" = ck-basal-worker ]
"$2" --gate-fixture
''')
        for target in MACOS_TARGETS:
            for passes in (False, True):
                with self.subTest(target=target, gate_passes=passes), patch.object(assets, "WORKER_GATE", gate):
                    self.built = self.root / f"built-{target}-{passes}"
                    self.build_pair(target, confinement_ok=passes)
                    if passes:
                        assets.verify_target(self.args(target))
                        self.assertEqual(len(list(self.built.glob("*.sha256"))), 2)
                    else:
                        with self.assertRaises(subprocess.CalledProcessError) as failure:
                            assets.verify_target(self.args(target))
                        self.assertEqual(failure.exception.returncode, 3)
                        self.assertEqual(list(self.built.glob("*.sha256")), [])

    def accept_worker(self):
        gate = self.root / "sign-worker.sh"
        gate.write_text("exit 0\n")
        return patch.object(assets, "WORKER_GATE", gate)

    def test_macos_app_is_verified_whole_and_beside_the_worker(self):
        for target in MACOS_TARGETS:
            with self.subTest(target=target), self.accept_worker():
                self.build_pair(target, macos_app=True)
                assets.verify_target(self.args(target, macos_app=True))
                for binary in BINARIES:
                    archive = self.built / f"{binary}-{target}.zip"
                    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
                    self.assertEqual(archive.with_suffix(".zip.sha256").read_text(), f"{digest}  {archive.name}\n")

    def test_macos_app_must_report_the_released_commit(self):
        stale = "b" * 40
        for target in MACOS_TARGETS:
            for revision, manifest_revision, message in ((stale, REVISION, "unexpected --version"),
                                                         (REVISION, stale, "--manifest reports")):
                with self.subTest(target=target, reason=message), self.accept_worker():
                    self.built = self.root / f"built-{target}-{revision}"
                    self.build_pair(target, macos_app=True, revision=revision, manifest_revision=manifest_revision)
                    with self.assertRaisesRegex(ValueError, rf"ck-basal-{target}\.zip: {message}"):
                        assets.verify_target(self.args(target, macos_app=True))
                    self.assertEqual(list(self.built.glob("*.sha256")), [])

    def test_macos_app_with_wrong_contents_is_refused_before_it_runs(self):
        def put(name, data, mode=0o100644):
            return lambda files: files.update({name: (data, mode)})

        for target in MACOS_TARGETS:
            self.build_pair(target, macos_app=True)
            program = (self.source / "ck-basal").read_bytes()
            for reason, change in (
                ("expected exactly the files", lambda files: files.pop(APP_TICKET)),
                ("expected exactly the files", put("CortexKit.app/Contents/MacOS/other", b"program", 0o100755)),
                ("expected exactly the files", put("ck-basal", program, 0o100755)),
                ("MacOS/ck-basal must be a nonempty regular file", put(APP_PROGRAM, b"", 0o100755)),
                ("CodeResources must be a nonempty regular file", put(APP_TICKET, b"elsewhere", stat.S_IFLNK | 0o755)),
                ("MacOS/ck-basal must be a regular executable", put(APP_PROGRAM, program)),
                ("does not match the generated notices", put(APP_NOTICES, b"Stale notices\n")),
                ("build machine paths found", put(APP_PROGRAM, program + b"# /Users/runner/work/lib.rs\n", 0o100755)),
            ):
                with self.subTest(target=target, reason=reason), patch.object(assets, "probe") as probe:
                    self.pack_app(target, change)
                    with self.assertRaisesRegex(ValueError, reason):
                        assets.verify_target(self.args(target, macos_app=True))
                    probe.assert_not_called()
                    self.assertEqual(list(self.built.glob("*.sha256")), [])

    def test_the_macos_package_must_have_the_chosen_form(self):
        for target in MACOS_TARGETS:
            for macos_app in (False, True):
                with self.subTest(target=target, macos_app=macos_app), self.accept_worker():
                    self.built = self.root / f"built-{target}-{macos_app}"
                    self.build_pair(target, macos_app=macos_app)
                    with self.assertRaisesRegex(ValueError, rf"ck-basal-{target}\.zip: expected"):
                        assets.verify_target(self.args(target, macos_app=not macos_app))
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

    def make_inventory(self, targets=TARGETS):
        for target in targets:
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

    def assemble(self, output, *, macos_app=False):
        assets.assemble(argparse.Namespace(directory=self.built, output=output, revision=REVISION,
                                           macos_app=macos_app))

    def test_assembly_takes_the_app_only_when_chosen_and_keeps_the_manifest(self):
        self.make_inventory()
        with patch.dict(os.environ, {"BASAL_REQUIRES_CORE": "1.2.3"}):
            self.assemble(self.root / "plain")
            with self.assertRaisesRegex(ValueError, "ck-basal-darwin-arm64.zip: expected exactly the files"):
                self.assemble(self.root / "plain-refused", macos_app=True)
            for target in MACOS_TARGETS:
                (self.source / "ck-basal").write_text(f"fixture for the {target} app's ck-basal\n")
                self.pack_app(target)
                archive = self.built / f"ck-basal-{target}.zip"
                archive.with_suffix(".zip.sha256").write_bytes(assets.checksum(archive))
                if target == "darwin-arm64":
                    with self.assertRaisesRegex(ValueError, r"ck-basal-darwin-x64\.zip: expected exactly the files"):
                        self.assemble(self.root / "mixed-refused", macos_app=True)
            self.assemble(self.root / "app", macos_app=True)
            with self.assertRaisesRegex(ValueError, "ck-basal-darwin-arm64.zip: expected only ck-basal"):
                self.assemble(self.root / "app-refused")
        plain, app = ({p.name for p in (self.root / name).iterdir()} for name in ("plain", "app"))
        self.assertEqual(plain, app)
        self.assertEqual((self.root / "plain/release-manifest.json").read_text(),
                         (self.root / "app/release-manifest.json").read_text())
        for target in MACOS_TARGETS:
            for suffix in (".zip", ".zip.sha256"):
                name = f"ck-basal-{target}{suffix}"
                self.assertEqual((self.root / "app" / name).read_bytes(), (self.built / name).read_bytes())

    def test_assembly_needs_a_core_floor_and_takes_all_six_targets(self):
        self.make_inventory()
        release = self.root / "release"
        with patch.dict(os.environ, {"BASAL_REQUIRES_CORE": ""}):
            with self.assertRaisesRegex(ValueError, "BASAL_REQUIRES_CORE must be set"):
                self.assemble(release)
        self.assertFalse(release.exists())
        with patch.dict(os.environ, {"BASAL_REQUIRES_CORE": "1.2.3"}):
            self.assemble(release)
        self.assertEqual(json.loads((release / "release-manifest.json").read_text()), {
            "binaries": {"ck-basal": {"reports": REVISION}, "ck-basal-worker": {"reports": None}},
            "stores": {"store.db": assets.store_schema()},
            "requires_core": "1.2.3",
            "restore": {"how": "command", "after": ["entorhinal"], "copies": True},
        })
        expected = {f"{binary}-{target}.zip{suffix}"
                    for binary in BINARIES for target in TARGETS for suffix in ("", ".sha256")}
        self.assertEqual({p.name for p in release.glob("*.zip*")}, expected)
        self.assertEqual({p.name for p in release.iterdir()}, expected | {
            "module-basal.md", "module-basal.md.sha256", "causes-basal.json", "causes-basal.json.sha256",
            "release-manifest.json",
        })

    def test_assembly_refuses_an_inventory_without_the_intel_archives_and_sidecars(self):
        self.make_inventory(target for target in TARGETS if target != "darwin-x64")
        release = self.root / "release"
        missing = ["ck-basal-darwin-x64.zip", "ck-basal-darwin-x64.zip.sha256",
                   "ck-basal-worker-darwin-x64.zip", "ck-basal-worker-darwin-x64.zip.sha256"]
        with patch.dict(os.environ, {"BASAL_REQUIRES_CORE": "1.2.3"}):
            with self.assertRaisesRegex(ValueError, re.escape(f"wrong asset inventory: missing {missing}; unexpected []")):
                self.assemble(release)
        self.assertFalse(release.exists())

    def test_a_tag_publishes_a_finished_folder_only_whole_and_unchanged(self):
        self.make_inventory()
        release = self.root / "release"
        check = argparse.Namespace(directory=release, revision=REVISION)
        with patch.dict(os.environ, {"BASAL_REQUIRES_CORE": "1.2.3"}):
            self.assemble(release)
            assets.check_release(check)
            for name, contents, error in (
                ("ck-basal-linux-x64.zip", b"another build", "checksum does not match the ZIP"),
                ("ck-basal-linux-x64.zip", None, "wrong asset inventory: missing"),
                ("ck-basal-darwin-x64.zip", None, r"wrong asset inventory: missing \['ck-basal-darwin-x64\.zip'\]"),
                ("ck-basal-worker-darwin-x64.zip.sha256", None,
                 r"wrong asset inventory: missing \['ck-basal-worker-darwin-x64\.zip\.sha256'\]"),
                ("extra.txt", b"", "unexpected \\['extra.txt'\\]"),
                ("module-basal.md", b"another page", "differs from"),
                ("module-basal.md.sha256", b"wrong", "checksum does not match the page"),
                ("causes-basal.json", None, r"wrong asset inventory: missing \['causes-basal\.json'\]"),
                ("causes-basal.json.sha256", None, r"wrong asset inventory: missing \['causes-basal\.json\.sha256'\]"),
                ("causes-basal.json.sha256", b"wrong", "checksum does not match the cause list"),
                ("release-manifest.json", b"{}", "isn't the manifest of"),
            ):
                with self.subTest(name=name, removed=contents is None):
                    path = release / name
                    original = path.read_bytes() if path.exists() else None
                    path.unlink() if contents is None else path.write_bytes(contents)
                    with self.assertRaisesRegex(ValueError, error):
                        assets.check_release(check)
                    path.unlink() if original is None else path.write_bytes(original)
            assets.check_release(check)
            with self.assertRaisesRegex(ValueError, "isn't the manifest of"):
                assets.check_release(argparse.Namespace(directory=release, revision="b" * 40))

    def test_a_tag_refuses_a_changed_cause_list_even_with_a_matching_checksum(self):
        self.make_inventory()
        release = self.root / "release"
        with patch.dict(os.environ, {"BASAL_REQUIRES_CORE": "1.2.3"}):
            self.assemble(release)
            published = release / "causes-basal.json"
            published.write_bytes(published.read_bytes() + b"\n")
            published.with_suffix(".json.sha256").write_bytes(assets.checksum(published))
            with self.assertRaisesRegex(ValueError, r"causes-basal\.json: differs from"):
                assets.check_release(argparse.Namespace(directory=release, revision=REVISION))

    def test_a_tag_takes_the_one_manual_run_of_its_commit(self):
        def tested(*runs):
            """Each run is (id, commit, expired, event, conclusion, workflow)."""
            artifacts = [{"expired": expired, "workflow_run": {"id": run, "head_sha": sha}}
                         for run, sha, expired, *_ in runs]
            answers = {f"repos/o/r/actions/artifacts?name=release-assets&per_page=100&page={page + 1}":
                       {"artifacts": artifacts[page * 100:(page + 1) * 100]}
                       for page in range(len(artifacts) // 100 + 1)}
            for run, _, _, event, conclusion, workflow in runs:
                answers[f"repos/o/r/actions/runs/{run}"] = {
                    "event": event, "conclusion": conclusion, "path": f".github/workflows/{workflow}@refs/heads/main"}
            with patch.object(assets, "github", answers.__getitem__), \
                    patch.dict(os.environ, {"GITHUB_REPOSITORY": "o/r"}), \
                    patch("builtins.print") as printed:
                assets.tested_run(argparse.Namespace(revision=REVISION))
            return printed.call_args.args[0]

        good = (1, REVISION, False, "workflow_dispatch", "success", "release.yml")
        others = (
            (2, "b" * 40, False, "workflow_dispatch", "success", "release.yml"),
            (3, REVISION, True, "workflow_dispatch", "success", "release.yml"),
            (4, REVISION, False, "push", "success", "release.yml"),
            (5, REVISION, False, "workflow_dispatch", "failure", "release.yml"),
            (6, REVISION, False, "workflow_dispatch", "success", "ci.yml"),
        )
        self.assertEqual(tested(good, *others), 1)
        for other in others:
            with self.subTest(other=other), self.assertRaisesRegex(ValueError, "no finished run made packages"):
                tested(other)
        with self.assertRaisesRegex(ValueError, r"runs \[1, 7\] all made packages"):
            tested(good, (7, *good[1:]))
        # GitHub answers at most 100 artifacts at a time.
        page = [(100 + n, "b" * 40, False, "push", "success", "release.yml") for n in range(100)]
        self.assertEqual(tested(*page, good), 1)
        with self.assertRaisesRegex(ValueError, r"runs \[1, 7\] all made packages"):
            tested(good, *page, (7, *good[1:]))
        with self.assertRaisesRegex(ValueError, "no finished run made packages"):
            tested(*page)

    def test_the_store_requirement_is_the_minimum_reader(self):
        needed = self.root / "store-needed.txt"
        with patch.object(assets, "STORE_NEEDED", needed):
            needed.write_bytes(b"78\n")
            self.assertEqual(assets.store_schema(), 78)
            for bad in (b"", b"0\n", b"-1\n", b"78\n79\n", b"4294967296\n"):
                needed.write_bytes(bad)
                with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "invalid minimum store reader"):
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

    def test_assembly_publishes_the_exact_cause_list_with_a_checksum_sidecar(self):
        self.make_inventory()
        output = self.root / "release"
        with patch.dict(os.environ, {"BASAL_REQUIRES_CORE": "1.2.3"}):
            self.assemble(output)
        source = (CHECKOUT / "crates/basal-module/causes-basal.json").read_bytes()
        self.assertEqual((output / "causes-basal.json").read_bytes(), source)
        digest = hashlib.sha256(source).hexdigest()
        self.assertEqual((output / "causes-basal.json.sha256").read_bytes(), f"{digest}  causes-basal.json\n".encode())

    def test_assembly_refuses_a_corrupt_windows_archive(self):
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

    def test_assembly_refuses_a_corrupt_intel_archive_even_with_a_matching_checksum(self):
        self.make_inventory()
        path = self.built / "ck-basal-worker-darwin-x64.zip"
        with ZipFile(path, "w") as archive:
            archive.write(self.source / "ck-basal-worker", "ck-basal-worker")
            archive.write(self.notices / "ck-basal-worker" / assets.NOTICE_NAME, assets.NOTICE_NAME)
        # Change the stored worker bytes without updating the ZIP member's checksum.
        path.write_bytes(path.read_bytes().replace(b"fixture for", b"corrupt for", 1))
        path.with_suffix(".zip.sha256").write_bytes(assets.checksum(path))
        with patch.dict(os.environ, {"BASAL_REQUIRES_CORE": "1.2.3"}):
            with self.assertRaisesRegex(ValueError, r"ck-basal-worker-darwin-x64\.zip: ZIP integrity check failed"):
                self.assemble(self.root / "release")


class ReleaseWorkflowSwitch(unittest.TestCase):
    """Run the workflow's own shell blocks with and without the macOS app."""

    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.tools = self.root / "tools"
        self.tools.mkdir()
        self.calls = self.root / "calls"
        (self.root / "script").symlink_to(CHECKOUT / "script")

    def step(self, name):
        """The text of a step, up to the next step or job."""
        found = re.search(rf"(?ms)^      - name: {re.escape(name)}\n(.*?)(?=^      (?:- |#)|^  \S|\Z)", WORKFLOW.read_text())
        self.assertIsNotNone(found, name)
        assert found is not None
        return found[1]

    def tool(self, name, body):
        path = self.tools / name
        path.write_text(body)
        path.chmod(0o755)

    def run_step(self, name, **environment):
        code = textwrap.dedent(self.step(name).split("        run: |\n")[1])
        self.assertNotIn("${{", code)
        # The options that GitHub gives to `shell: bash`.
        return subprocess.run(
            ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", code], cwd=self.root, text=True,
            capture_output=True, check=False,
            env={**os.environ, "PATH": f"{self.tools}{os.pathsep}{os.environ['PATH']}", "CALLS": str(self.calls),
                 "RUNNER_TEMP": str(self.root), "PYTHONDONTWRITEBYTECODE": "1", **environment})

    def sign(self, target, macos_app):
        """Run the signing step with stand-ins for Apple's tools."""
        shutil.rmtree(self.root / "target", ignore_errors=True)
        self.calls.write_text("")
        for binary in BINARIES:
            for path, text in ((self.root / "target/release" / binary, "program"),
                               (self.root / "target/release-notices" / binary / assets.NOTICE_NAME, "notices")):
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(f"{text} {binary}\n")
                path.chmod(0o755)
        self.tool("python", f'#!/bin/sh\nexec "{sys.executable}" "$@"\n')
        self.tool("security", """#!/bin/sh
echo '  1) AAAA "Developer ID Application: Example (ABCDE12345)"'
""")
        self.tool("codesign", """#!/bin/sh
for file; do :; done
case "$*" in
  *--sign*) echo "codesign $*" >> "$CALLS" ;;
  *-dv*) { echo "Identifier=$(basename "$file")"; echo 'CodeDirectory v=1 flags=0x10000(runtime) hashes=1'; } >&2 ;;
esac
""")
        self.tool("xcrun", """#!/bin/sh
case "$1" in
  notarytool)
    [ "$(cat "$RUNNER_TEMP/notary-key.p8")" = "$EXPECTED_KEY" ] || exit 9
    echo "notarize $(basename "$3")" >> "$CALLS"
    echo '{"status": "Accepted"}' ;;
esac
""")
        return self.run_step(
            "Sign, package and notarize the plain macOS programs", RELEASE_TARGET=target, RELEASE_DIR="target/release",
            RELEASE_NOTICES="target/release-notices", RELEASE_MACOS_APP=macos_app, EXPECTED_KEY="key material",
            APP_STORE_CONNECT_API_KEY="key material", APP_STORE_CONNECT_API_KEY_ID="id",
            APP_STORE_CONNECT_API_ISSUER_ID="issuer")

    def test_the_script_signs_the_module_only_when_it_ships_plain(self):
        for target in MACOS_TARGETS:
            for macos_app, programs in (("false", BINARIES), ("true", ("ck-basal-worker",))):
                with self.subTest(target=target, macos_app=macos_app):
                    result = self.sign(target, macos_app)
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                    self.assertEqual({p.name for p in (self.root / "target/release-assets").iterdir()},
                                     {f"{binary}-{target}.zip" for binary in programs})
                    identity = "Developer ID Application: Example (ABCDE12345)"
                    expected = []
                    for binary in programs:
                        expected += [f"codesign --force --options runtime --timestamp --sign {identity}"
                                     f" --identifier {binary} target/release/{binary}",
                                     f"notarize {binary}-{target}.zip"]
                    self.assertEqual(self.calls.read_text().splitlines(), expected)

    def test_the_key_file_lasts_for_the_app_step_and_is_then_removed_in_every_case(self):
        self.assertEqual(self.sign("darwin-arm64", "true").returncode, 0)
        key = self.root / "notary-key.p8"
        self.assertEqual((key.read_text(), stat.S_IMODE(key.stat().st_mode)), ("key material", 0o600))
        removal = "Remove signing credentials"
        self.assertIn("if: always() && runner.os == 'macOS'\n", self.step(removal))
        self.assertEqual(self.run_step(removal).returncode, 0)
        self.assertFalse(key.exists())
        # Only the signing steps come between writing the key and removing it.
        names = re.findall(r"(?m)^      - name: (.*)$", WORKFLOW.read_text())
        first = names.index("Sign, package and notarize the plain macOS programs")
        self.assertEqual(names[first:first + 5], [
            "Sign, package and notarize the plain macOS programs",
            "Sign, package and notarize ck-basal as an app",
            removal,
            "Put the app's ZIP beside the worker's",
            "Check the app in the finished ZIP",
        ])

    def test_the_signing_script_refuses_missing_and_unknown_programs(self):
        script = CHECKOUT / "script/release/macos-sign-notarize.sh"
        for programs, reason in (((), "name the programs"), (("ck-other",), "unknown release program: ck-other")):
            with self.subTest(programs=programs):
                result = subprocess.run(["bash", str(script), "source", "assets", "darwin-arm64", "notices", *programs],
                                        capture_output=True, text=True, check=False)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(reason, result.stderr)

    def test_the_signing_script_refuses_targets_outside_the_exact_macos_allowlist(self):
        script = CHECKOUT / "script/release/macos-sign-notarize.sh"
        for target in ("linux-x64", "darwin-amd64", "darwin-x64-extra"):
            with self.subTest(target=target):
                result = subprocess.run(["bash", str(script), "source", "assets", target, "notices", "ck-basal"],
                                        capture_output=True, text=True, check=False)
                self.assertEqual(result.returncode, 1)
                self.assertIn(f"only darwin-arm64 and darwin-x64 can be signed for release, got: {target}", result.stderr)

    def test_the_app_steps_run_only_with_the_switch(self):
        for name in ("Sign, package and notarize ck-basal as an app", "Put the app's ZIP beside the worker's",
                     "Check the app in the finished ZIP"):
            with self.subTest(step=name):
                self.assertIn("        if: runner.os == 'macOS' && env.RELEASE_MACOS_APP == 'true'\n", self.step(name))
        # Off unless the manual run or the repository's default says otherwise.
        text = WORKFLOW.read_text()
        self.assertIn("      macos_app: ${{ inputs.macos_app || env.BASAL_MACOS_APP == 'true' }}\n", text)
        self.assertRegex(text, r"(?m)^      macos_app:\n(?:        .*\n)*        default: false\n")
        self.assertRegex(text, r"(?m)^  BASAL_MACOS_APP: (?:true|false)$")

    def test_a_tag_builds_nothing_and_a_rehearsal_publishes_nothing(self):
        text = WORKFLOW.read_text()
        jobs = dict(re.findall(r"(?ms)^  (\w+):\n    name: [^\n]*\n(.*?)(?=^  \w+:\n|\Z)", text[text.index("\njobs:"):]))
        self.assertEqual(list(jobs), ["verify", "build", "intel", "assemble", "publish"])
        self.assertIn("    if: github.event_name == 'workflow_dispatch' && !inputs.rehearse_publishing\n", jobs["build"])
        self.assertIn("    needs: [verify, build]\n", jobs["intel"])
        self.assertIn("    needs: [verify, build, intel]\n", jobs["assemble"])
        tag = "github.event_name == 'push' && github.ref_type == 'tag'"
        self.assertIn(f"    if: {tag} || inputs.rehearse_publishing\n    needs: verify\n", jobs["publish"])
        self.assertIn(f"        if: {tag}\n", self.step("Upload to a draft, verify remote bytes, then publish"))
        self.assertEqual(text.count("gh release create"), 1)

    def test_the_verifying_steps_ask_for_the_app_only_with_the_switch(self):
        record = '#!/bin/sh\nprintf "%s\\n" "$@" > "$CALLS"\n'
        self.tool("python", record)
        self.tool("python3", record)
        for name, environment, expected in (
            ("Verify packaged binaries (including Windows CRT imports) and checksum final ZIPs",
             {"RELEASE_TARGET": "darwin-arm64", "RELEASE_VERSION": VERSION, "RELEASE_NOTICES": "notices"},
             ["script/release/assets.py", "verify-target", "target/release-assets", "darwin-arm64", VERSION, REVISION,
              "notices"]),
            ("Verify inventory, checksums and manifest inputs",
             {},
             ["script/release/assets.py", "assemble", "built-assets", "release-assets", REVISION]),
        ):
            for macos_app, extra in (("false", []), ("true", ["--macos-app"])):
                with self.subTest(step=name, macos_app=macos_app):
                    result = self.run_step(name, RELEASE_REVISION=REVISION, RELEASE_MACOS_APP=macos_app, **environment)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(self.calls.read_text().splitlines(), expected + extra)
