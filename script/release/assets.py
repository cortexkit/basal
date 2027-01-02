"""Package and verify Basal's installer assets on the release runners."""

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import struct
import subprocess
import tempfile
from zipfile import ZIP_DEFLATED, BadZipFile, ZipFile


BINARIES = ("ck-basal", "ck-basal-worker")
TARGETS = ("darwin-arm64", "darwin-x64", "linux-x64", "linux-arm64", "windows-x64", "windows-arm64")
TRIPLET = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
WORKER_GATE = Path(__file__).resolve().parents[1] / "sign-worker.sh"
GLIBC_FLOOR = (2, 28)
VC_RUNTIME_PREFIXES = ("vcruntime", "msvcp", "concrt", "vcomp", "vccorlib")
# The public module page is published beside the binaries under this name.
MODULE_PAGE = Path(__file__).resolve().parents[2] / "docs" / "module" / "basal.md"
MODULE_PAGE_ASSET = "module-basal.md"
CAUSE_LIST = Path(__file__).resolve().parents[2] / "crates" / "basal-module" / "causes-basal.json"
CAUSE_LIST_ASSET = "causes-basal.json"
MANIFEST = "release-manifest.json"
WORKFLOW = ".github/workflows/release.yml"
STORE_NEEDED = Path(__file__).with_name("store-needed.txt")
CHECKOUT = Path(__file__).resolve().parents[2]
# Trailing separators keep /home/runnership and similarly prefixed sibling folders
# out of these roots; the checkout root adds its own separator below.
BUILD_PATH_ROOTS = (
    ("/Users/runner/", (re.compile(rb"/Users/runner/"),)),
    ("/home/runner/", (re.compile(rb"/home/runner/"),)),
    ("Windows workspace <drive>:\\a\\", (re.compile(rb"[A-Za-z]:[\\/]a[\\/]"),)),
    ("Windows home <drive>:\\Users\\runner\\", (re.compile(rb"[A-Za-z]:[\\/]Users[\\/]runner[\\/]"),)),
    ("Windows home <drive>:\\Users\\runneradmin\\", (re.compile(rb"[A-Za-z]:[\\/]Users[\\/]runneradmin[\\/]"),)),
)


def archive_path(directory, target, binary):
    return directory / f"{binary}-{target}.zip"


def member_name(target, binary):
    return f"{binary}.exe" if target.startswith("windows-") else binary


NOTICE_NAME = "THIRD-PARTY-NOTICES.md"
# The app that commons' macos-module-app step makes of the macOS ck-basal.
MACOS_APP = "CortexKit.app"


def notice_bytes(directory, binary):
    path = directory / binary / NOTICE_NAME
    contents = path.read_bytes()
    if not contents:
        raise ValueError(f"{path}: notices file is empty")
    return contents


def pack(args):
    name = member_name(args.target, args.binary)
    notices = notice_bytes(args.notices, args.binary)
    args.directory.mkdir(parents=True, exist_ok=True)
    with ZipFile(archive_path(args.directory, args.target, args.binary), "x", ZIP_DEFLATED) as archive:
        archive.write(args.source / name, arcname=name)
        archive.writestr(NOTICE_NAME, notices)


def checksum(archive):
    digest = hashlib.sha256()
    with archive.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return f"{digest.hexdigest()}  {archive.name}\n".encode("ascii")


def is_app(target, binary, macos_app):
    return macos_app and target.startswith("darwin-") and binary == "ck-basal"


def app_files():
    """Every file of a notarized app, all of which must be there."""
    contents = f"{MACOS_APP}/Contents"
    return (
        f"{contents}/MacOS/ck-basal",
        f"{contents}/Resources/{NOTICE_NAME}",
        f"{contents}/Resources/CortexKit.icns",
        f"{contents}/Info.plist",
        f"{contents}/_CodeSignature/CodeResources",
        # Apple's notarization ticket.
        f"{contents}/CodeResources",
    )


def check_app_files(archive):
    files = app_files()
    folders = {f"{parent}/" for name in files for parent in PurePosixPath(name).parents if parent.name}
    entries = [entry for entry in archive.infolist() if entry.filename not in folders]
    names = sorted(entry.filename for entry in entries)
    if names != sorted(files):
        raise ValueError(f"{archive.filename}: expected exactly the files {sorted(files)}, found {names}")
    for entry in entries:
        if not entry.file_size or stat.S_IFMT(entry.external_attr >> 16) not in (0, stat.S_IFREG):
            raise ValueError(f"{archive.filename}: {entry.filename} must be a nonempty regular file")


def archive_member(archive, target, binary, notices=None, macos_app=False):
    if is_app(target, binary, macos_app):
        check_app_files(archive)
        expected, notice_name = app_files()[:2]
    else:
        expected, notice_name = member_name(target, binary), NOTICE_NAME
        if sorted(entry.filename for entry in archive.infolist()) != sorted((expected, NOTICE_NAME)):
            raise ValueError(f"{archive.filename}: expected only {expected} and {NOTICE_NAME} at the ZIP root")
    executable = archive.getinfo(expected)
    if not executable.file_size:
        raise ValueError(f"{archive.filename}: {expected} is empty")
    notice = archive.getinfo(notice_name)
    if not notice.file_size or stat.S_IFMT(notice.external_attr >> 16) not in (0, stat.S_IFREG):
        raise ValueError(f"{archive.filename}: {NOTICE_NAME} must be a nonempty regular file")
    if notices is not None and (notice.file_size != len(notices) or archive.read(notice) != notices):
        raise ValueError(f"{archive.filename}: {NOTICE_NAME} does not match the generated notices for {binary}")
    if not target.startswith("windows-"):
        mode = executable.external_attr >> 16
        if not stat.S_ISREG(mode) or not mode & stat.S_IXUSR:
            raise ValueError(f"{archive.filename}: {expected} must be a regular executable")
    return executable


def probe(path, flag):
    return subprocess.check_output([str(path), flag], text=True, timeout=15).strip()


def verify_glibc(executable, label):
    result = subprocess.run(
        ["readelf", "--wide", "--version-info", "--", str(executable)],
        env=dict(os.environ, LC_ALL="C"), capture_output=True, text=True, check=False,
    )
    # readelf can report malformed ELF sections on stderr even when it exits zero.
    if result.returncode or result.stderr:
        detail = result.stderr.strip() or f"exited with status {result.returncode}"
        raise ValueError(f"{label}: readelf: {detail}")
    # Version needs entries have Name before Flags; version definitions
    # are exports, not requirements, and have Flags first.
    versions = re.findall(r"^\s*0x[0-9a-f]+:\s+Name: GLIBC_(\S+)\s+Flags:", result.stdout, re.M)
    floor = ".".join(map(str, GLIBC_FLOOR))
    required = None
    for version in versions:
        if not re.fullmatch(r"[0-9]+(?:\.[0-9]+)+", version):
            # Private and feature-specific requirements do not establish floor compatibility.
            raise ValueError(f"{label}: requires GLIBC_{version}, not supported by glibc {floor}")
        numeric = tuple(map(int, version.split(".")))
        required = numeric if required is None else max(required, numeric)

    if required is None:
        print(f"{label}: no GLIBC version requirements")
        return
    version = ".".join(map(str, required))
    print(f"{label}: requires GLIBC_{version} (limit GLIBC_{floor})")
    if required > GLIBC_FLOOR:
        raise ValueError(f"{label}: requires GLIBC_{version}, not supported by glibc {floor}")


def pe_imports(image):
    """Yield the DLL names from the regular and delay-load PE import tables."""
    if image[:2] != b"MZ":
        raise ValueError("missing PE DOS signature")
    pe, = struct.unpack_from("<I", image, 0x3C)
    if pe < 0x40 or image[pe:pe + 4] != b"PE\0\0":
        raise ValueError("missing PE signature")

    section_count, = struct.unpack_from("<H", image, pe + 6)
    optional_size, = struct.unpack_from("<H", image, pe + 20)
    optional = pe + 24
    section_table = optional + optional_size
    if section_table + section_count * 40 > len(image):
        raise ValueError("truncated PE headers")
    magic, = struct.unpack_from("<H", image, optional)
    if magic == 0x10B:  # PE32
        directories_offset, base_offset, base_type = 96, 28, "<I"
    elif magic == 0x20B:  # PE32+
        directories_offset, base_offset, base_type = 112, 24, "<Q"
    else:
        raise ValueError(f"unsupported PE optional header magic {magic:#x}")
    if optional_size < directories_offset:
        raise ValueError("truncated PE optional header")
    image_base, = struct.unpack_from(base_type, image, optional + base_offset)
    headers_size, = struct.unpack_from("<I", image, optional + 60)
    directories = optional + directories_offset
    directory_count, = struct.unpack_from("<I", image, directories - 4)
    if directories + directory_count * 8 > section_table:
        raise ValueError("truncated PE data directories")

    # Resolve RVAs only to file-backed data. The end bounds each string or
    # descriptor table so an unterminated read cannot spill into adjacent data.
    ranges = [(0, headers_size, 0)]
    for section in range(section_table, section_table + section_count * 40, 40):
        rva, raw_size, raw_offset = struct.unpack_from("<III", image, section + 12)
        ranges.append((rva, raw_size, raw_offset))

    def file_range(rva):
        for start_rva, size, offset in ranges:
            if start_rva <= rva < start_rva + size:
                start = offset + rva - start_rva
                end = min(offset + size, len(image))
                if start < end:
                    return start, end
        raise ValueError(f"PE RVA {rva:#x} is not backed by file data")

    for index, words, name_field in ((1, 5, 3), (13, 8, 1)):
        if index >= directory_count:
            continue
        rva, size = struct.unpack_from("<II", image, directories + index * 8)
        if not (rva or size):
            continue
        if not rva or not size:
            raise ValueError(f"incomplete PE import directory {index}")
        start, end = file_range(rva)
        if start + size > end:
            raise ValueError(f"truncated PE import directory {index}")
        descriptor = struct.Struct(f"<{words}I")
        for offset in range(start, start + size - descriptor.size + 1, descriptor.size):
            fields = descriptor.unpack_from(image, offset)
            if not any(fields):
                break
            name_rva = fields[name_field]
            if index == 13:
                # Legacy delay descriptors record a virtual address, not an RVA.
                if fields[0] == 0:
                    name_rva -= image_base
                elif fields[0] != 1:
                    raise ValueError(f"unsupported PE delay-import attributes {fields[0]:#x}")
            if name_rva <= 0:
                raise ValueError(f"missing DLL name in PE import directory {index}")
            name, limit = file_range(name_rva)
            terminator = image.find(b"\0", name, limit)
            if terminator <= name:
                raise ValueError(f"invalid DLL name in PE import directory {index}")
            yield image[name:terminator].decode("ascii")
        else:
            raise ValueError(f"unterminated PE import directory {index}")


def verify_windows_crt(executable, label):
    try:
        imports = list(pe_imports(executable.read_bytes()))
    except (ValueError, struct.error) as error:
        raise ValueError(f"{label}: invalid PE: {error}") from error
    blocked = []
    for dll in imports:
        name = dll.lower().removesuffix(".dll")
        # Versioned msvcr DLLs are redistributables; the system msvcrt.dll is not.
        if name.startswith(VC_RUNTIME_PREFIXES) or re.fullmatch(r"msvcr[0-9]+d?|ucrtbased", name):
            if dll not in blocked:
                blocked.append(dll)
    if blocked:
        raise ValueError(f"{label}: imports Visual C++ runtime DLL(s): {', '.join(blocked)}")
    print(f"{label}: no Visual C++ runtime DLL imports")


def build_path_example(data, start):
    end = start
    limit = min(len(data), start + 160)
    while end < limit and 32 <= data[end] < 127:
        end += 1
    return data[start:end].decode("ascii", errors="replace")


def check_build_paths(executable, checkout):
    """Refuse an unpacked program that still names build-machine paths."""
    data = Path(executable).read_bytes()
    roots = list(BUILD_PATH_ROOTS)
    folder = os.fspath(checkout).rstrip("/\\")
    if folder:
        checkout_patterns = tuple(dict.fromkeys((
            re.compile(re.escape(folder.replace("\\", "/").encode("utf-8")) + rb"[\\/]"),
            re.compile(re.escape(folder.replace("/", "\\").encode("utf-8")) + rb"[\\/]"),
        )))
        roots.append((f"checkout {folder}", checkout_patterns))
    found = []
    for label, patterns in roots:
        matches = [m for m in (pattern.search(data) for pattern in patterns) if m is not None]
        if matches:
            first = min(matches, key=lambda m: m.start())
            found.append(f'{label}: "{build_path_example(data, first.start())}"')
    if found:
        raise ValueError(f"{executable}: build machine paths found: " + "; ".join(found))


def macos_linkage(executable):
    return subprocess.check_output(["otool", "-L", str(executable)], text=True, timeout=30)


def verify_macos_libraries(executable, archive):
    # A GitHub Mac can start a program linked to Homebrew even when a clean Mac cannot.
    lines = macos_linkage(executable).splitlines()
    if len(lines) < 2 or not lines[0].endswith(":"):
        raise ValueError(f"{archive}: missing macOS library list")
    for line in lines[1:]:
        library = line.strip().split(" (", 1)[0]
        if not library.startswith(("/usr/lib/", "/System/Library/")) or ".." in PurePosixPath(library).parts:
            raise ValueError(f"{archive}: unexpected macOS library: {library}")
    print(f"{archive.name}: only macOS system libraries")


def unpack_app(archive, scratch):
    """Unpack the whole app, because its program's signature covers the other files too."""
    app = scratch / f"ckdev-{MACOS_APP}"
    for name in app_files():
        path = app / PurePosixPath(name).relative_to(MACOS_APP)
        path.parent.mkdir(parents=True, exist_ok=True)
        with archive.open(name) as source, path.open("xb") as destination:
            shutil.copyfileobj(source, destination)
    return app / "Contents" / "MacOS" / "ck-basal"


def verify_target(args):
    validate_revision(args.revision)
    # macOS can take minutes to let a new app in $TMPDIR start, but not in /tmp.
    folder = "/tmp" if is_app(args.target, "ck-basal", args.macos_app) else None
    with tempfile.TemporaryDirectory(dir=folder) as scratch:
        executables = {}
        for binary in BINARIES:
            path = archive_path(args.directory, args.target, binary)
            with ZipFile(path) as archive:
                member = archive_member(archive, args.target, binary, notice_bytes(args.notices, binary), args.macos_app)
                # Run the archived bytes side by side, with the same suffix
                # relationship as the installed names, but under ckdev- names
                # to distinguish verification from a running installation.
                executable = Path(scratch) / f"ckdev-{member_name(args.target, binary).removeprefix('ck-')}"
                if is_app(args.target, binary, args.macos_app):
                    # An installed app is also started through a link beside the worker.
                    executable.symlink_to(unpack_app(archive, Path(scratch)))
                else:
                    with archive.open(member) as source, executable.open("xb") as destination:
                        shutil.copyfileobj(source, destination)
                check_build_paths(executable, CHECKOUT)
                if args.target.startswith("linux-"):
                    verify_glibc(executable, path)
                elif args.target.startswith("windows-"):
                    verify_windows_crt(executable, f"{path}: {member.filename}")
                elif args.target.startswith("darwin-"):
                    verify_macos_libraries(executable, path)
                executable.chmod(0o755)
                executables[binary] = (path, executable)

        for binary, (path, executable) in executables.items():
            version = probe(executable, "--version")
            reported = re.fullmatch(rf"{binary} (\S+) \({args.revision}\)", version)
            if not reported or (binary == "ck-basal" and reported[1] != args.version):
                raise ValueError(f"{path}: unexpected --version for {args.revision}: {version!r}")
            if binary == "ck-basal":
                manifest = json.loads(probe(executable, "--manifest"))
                if manifest["module_id"] != "basal" or manifest["module_version"] != args.version:
                    raise ValueError(f"{path}: --manifest must declare basal {args.version}")
                revision = manifest["provenance"]["build_git_sha"]
                if revision != args.revision:
                    raise ValueError(f"{path}: --manifest reports {revision!r}, expected {args.revision}")
            elif args.target.startswith("darwin-"):
                # Check the embedded Seatbelt profile and live confinement
                # after Developer ID signing, on the bytes from the ZIP.
                subprocess.run(["sh", str(WORKER_GATE), "verify", str(executable)], check=True, timeout=60,
                               env={**os.environ, "BASAL_WORKER_IDENTIFIER": "ck-basal-worker"})
            print(f"{path.name}: {version}")

    for path, _ in executables.values():
        path.with_suffix(".zip.sha256").write_bytes(checksum(path))


def validate_revision(revision):
    if not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise ValueError("expected a full 40-character Git commit SHA")


def core_floor():
    floor = os.environ.get("BASAL_REQUIRES_CORE", "")
    if not re.fullmatch(TRIPLET, floor):
        raise ValueError("BASAL_REQUIRES_CORE must be set to the confirmed MAJOR.MINOR.PATCH floor")
    return floor


def release_archives(directory):
    return [archive_path(directory, target, binary) for target in TARGETS for binary in BINARIES]


def check_archives(directory, beside=()):
    """Check that a folder holds every ZIP with its checksum, the files named in `beside`, and nothing else."""
    archives = release_archives(directory)
    files = {path.name for path in archives} | {f"{path.name}.sha256" for path in archives} | set(beside)
    actual = {path.name for path in directory.iterdir()}
    if actual != files:
        raise ValueError(f"wrong asset inventory: missing {sorted(files - actual)}; unexpected {sorted(actual - files)}")
    for path in archives:
        sidecar = path.with_suffix(".zip.sha256")
        if sidecar.read_bytes() != checksum(path):
            raise ValueError(f"{sidecar}: checksum does not match the ZIP")
        with ZipFile(path) as archive:
            if archive.testzip() is not None:
                raise ValueError(f"{path}: ZIP integrity check failed")
    return archives


def assemble(args):
    validate_revision(args.revision)
    manifest = release_manifest(args.revision)
    archives = check_archives(args.directory)
    args.output.mkdir(parents=True)
    for target in TARGETS:
        for binary in BINARIES:
            path = archive_path(args.directory, target, binary)
            with ZipFile(path) as archive:
                archive_member(archive, target, binary, macos_app=args.macos_app)
            sidecar = path.with_suffix(".zip.sha256")
            shutil.copyfile(path, args.output / path.name)
            shutil.copyfile(sidecar, args.output / sidecar.name)

    # Standalone assets come from the checked-out revision, not from the build
    # jobs, and use the same checksum sidecar format as each ZIP.
    for source, name in ((MODULE_PAGE, MODULE_PAGE_ASSET), (CAUSE_LIST, CAUSE_LIST_ASSET)):
        asset = args.output / name
        shutil.copyfile(source, asset)
        (args.output / f"{name}.sha256").write_bytes(checksum(asset))
    (args.output / MANIFEST).write_text(manifest, encoding="utf-8")
    print(f"Verified {len(archives)} ZIPs and sidecars; prepared {len(list(args.output.iterdir()))} files in {args.output}")


def release_manifest(revision):
    """The text of this commit's release manifest."""
    # `ck upgrade` compares a binary's first --version token with the release
    # version whenever `reports` is set. The worker prints its own crate
    # version, which need not match, so it publishes `reports: null`: upgrade
    # then checks only that it runs, and its provenance is the archive's sha256.
    manifest: dict[str, object] = {"binaries": {
        "ck-basal": {"reports": revision},
        "ck-basal-worker": {"reports": None},
    }}
    # A rise tells `ck upgrade` to take a copy for undo. Restoring that copy
    # would lose newer work, so only incompatible steps should raise it.
    manifest["stores"] = {"store.db": store_schema()}
    manifest["requires_core"] = core_floor()
    # How `ck restore` brings Automations back: it stops the service and calls
    # its `restore` command, after Fonsos and Projects because the restored
    # automations belong to Fonsos. The command copies the backup's files, so
    # they need their room twice meanwhile.
    manifest["restore"] = {"how": "command", "after": ["entorhinal"], "copies": True}
    return json.dumps(manifest, indent=2) + "\n"


def check_release(args):
    """Check that a finished folder holds this commit's release and nothing else."""
    validate_revision(args.revision)
    page = args.directory / MODULE_PAGE_ASSET
    sidecar = args.directory / f"{MODULE_PAGE_ASSET}.sha256"
    causes = args.directory / CAUSE_LIST_ASSET
    causes_sidecar = args.directory / f"{CAUSE_LIST_ASSET}.sha256"
    manifest = args.directory / MANIFEST
    archives = check_archives(args.directory, (page.name, sidecar.name, causes.name, causes_sidecar.name, manifest.name))
    if page.read_bytes() != MODULE_PAGE.read_bytes():
        raise ValueError(f"{page}: differs from {MODULE_PAGE} at {args.revision}")
    if sidecar.read_bytes() != checksum(page):
        raise ValueError(f"{sidecar}: checksum does not match the page")
    if causes.read_bytes() != CAUSE_LIST.read_bytes():
        raise ValueError(f"{causes}: differs from {CAUSE_LIST} at {args.revision}")
    if causes_sidecar.read_bytes() != checksum(causes):
        raise ValueError(f"{causes_sidecar}: checksum does not match the cause list")
    if manifest.read_text(encoding="utf-8") != release_manifest(args.revision):
        raise ValueError(f"{manifest}: isn't the manifest of {args.revision}")
    for path in (manifest, *archives):
        print(checksum(path).decode("ascii"), end="")


def github(path):
    return json.loads(subprocess.run(["gh", "api", path], check=True, stdout=subprocess.PIPE).stdout)


def tested_run(args):
    """Print the id of the one run that made this commit's packages.

    People install and test the packages of a run that was started by hand, and a
    tag publishes exactly those. With two such runs nobody could tell which files
    were tested, so that stops the release.
    """
    validate_revision(args.revision)
    actions = f"repos/{os.environ['GITHUB_REPOSITORY']}/actions"
    artifacts, page = [], 0
    # A page that isn't full is the last one.
    while len(artifacts) == page * 100:
        page += 1
        artifacts += github(f"{actions}/artifacts?name=release-assets&per_page=100&page={page}")["artifacts"]
    ids = {
        artifact["workflow_run"]["id"]
        for artifact in artifacts
        if not artifact["expired"] and artifact["workflow_run"]["head_sha"] == args.revision
    }
    runs = []
    for run_id in sorted(ids):
        run = github(f"{actions}/runs/{run_id}")
        workflow = run["path"].partition("@")[0]
        if (run["event"], run["conclusion"], workflow) == ("workflow_dispatch", "success", WORKFLOW):
            runs.append(run_id)
    if not runs:
        raise ValueError(f"no finished run made packages from {args.revision}; start this workflow by hand and test its files first")
    if len(runs) > 1:
        raise ValueError(f"runs {runs} all made packages from {args.revision}; delete those whose files weren't tested")
    print(runs[0])


def store_schema() -> int:
    """The minimum reader, checked against MarkedChain::needed by basal-core."""
    text = STORE_NEEDED.read_bytes()
    if not re.fullmatch(rb"[1-9][0-9]{0,9}\n", text) or int(text) > 0xFFFFFFFF:
        raise ValueError(f"{STORE_NEEDED}: invalid minimum store reader")
    return int(text)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    packaging = commands.add_parser("pack")
    packaging.add_argument("source", type=Path)
    packaging.add_argument("directory", type=Path)
    packaging.add_argument("target", choices=TARGETS)
    packaging.add_argument("binary", choices=BINARIES)
    packaging.add_argument("notices", type=Path, help="directory containing one notices file per binary subdirectory")
    verification = commands.add_parser("verify-target")
    verification.add_argument("directory", type=Path)
    verification.add_argument("target", choices=TARGETS)
    verification.add_argument("version")
    verification.add_argument("revision")
    verification.add_argument("notices", type=Path, help="directory containing one notices file per binary subdirectory")
    verification.add_argument("--macos-app", action="store_true", help=f"the darwin ck-basal must be inside {MACOS_APP}")
    glibc = commands.add_parser("check-glibc")
    glibc.add_argument("binaries", nargs="+", type=Path)
    windows_crt = commands.add_parser("check-windows-crt")
    windows_crt.add_argument("binaries", nargs="+", type=Path)
    assembly = commands.add_parser("assemble")
    assembly.add_argument("directory", type=Path)
    assembly.add_argument("output", type=Path)
    assembly.add_argument("revision")
    assembly.add_argument("--macos-app", action="store_true", help=f"the darwin ck-basal must be inside {MACOS_APP}")
    finished = commands.add_parser("check-release")
    finished.add_argument("directory", type=Path)
    finished.add_argument("revision")
    tested = commands.add_parser("tested-run")
    tested.add_argument("revision")
    commands.add_parser("check-floor")
    args = parser.parse_args()
    try:
        if args.command == "pack":
            pack(args)
        elif args.command == "verify-target":
            verify_target(args)
        elif args.command == "check-glibc":
            for binary in args.binaries:
                verify_glibc(binary, binary)
        elif args.command == "check-windows-crt":
            for binary in args.binaries:
                verify_windows_crt(binary, binary)
        elif args.command == "assemble":
            assemble(args)
        elif args.command == "check-floor":
            print(f"requires_core: {core_floor()}")
        elif args.command == "check-release":
            check_release(args)
        elif args.command == "tested-run":
            tested_run(args)
    except (BadZipFile, KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"release assets: {error}\n")


if __name__ == "__main__":
    main()
