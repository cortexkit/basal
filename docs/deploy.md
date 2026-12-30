# Deploying basal

The staging scripts, deploy cards and placement procedure below are the developer placement path on a macOS host; users on Windows, Linux and macOS install with `ck setup` and update with `ck upgrade`.

basal never places its own binaries. In this fleet the operator places every module binary with `subconscious/scripts/fleet/place-module.sh`, from a card the module stages. basal ships two binaries, `ck-basal` (the module) and `ck-basal-worker` (the confined QuickJS worker it runs flows in). [`script/stage.sh`](../script/stage.sh) builds, signs, smoke-tests and stages both and prints one card covering the two gate invocations. The operator posts the card and performs every step after staging.

## GitHub releases

The [Release workflow](../.github/workflows/release.yml) uses [`script/release-build.sh`](../script/release-build.sh) to build `ck-basal` and `ck-basal-worker` from the same clean commit, without test hooks. It verifies both programs' reported revision and publishes a ZIP and SHA-256 checksum per program and platform. `ck setup` uses the release manifest to install the two programs side by side.

Each release also includes one copy of `module-basal.md` and the Automations cause list, `causes-basal.json`, with a `.sha256` file for each. These are separate downloads, not files inside the program ZIPs or install targets in the release manifest. `ck-basal --causes` prints the exact bytes of `causes-basal.json` from that build, without a running daemon.

The release targets are `darwin-arm64`, `darwin-x64`, `linux-x64`, `linux-arm64`, `windows-x64` and `windows-arm64`. Each pair of signed Mac packages is built on Apple silicon. An Intel Mac starts the programs from the `darwin-x64` ZIPs and checks the confined worker before those packages can enter the release. All other targets build and run on their own architecture.

The Linux release binaries support glibc 2.28 or newer, and need a kernel with Landlock (5.13 or newer, see [docs/sandbox.md](sandbox.md#linux)). The release builds target that version and check the glibc requirements of both binaries before packaging.

On macOS, both programs use Developer ID signing with the hardened runtime and no entitlements, and Apple notarizes both packages. The workflow runs the worker's confinement gate on the signed bytes extracted from its ZIP. On both architectures the worker ZIP always holds the plain program, with the signing identifier `ck-basal-worker`, and its notices. The `ck-basal` ZIP has one of two forms, chosen by `BASAL_MACOS_APP` in the workflow:

- **Plain** (`false`): `ck-basal`, with the signing identifier `ck-basal`, and `THIRD-PARTY-NOTICES.md`.
- **App** (`true`): only `CortexKit.app`, so that macOS shows the name CortexKit and a reason in its permission windows. The program is `CortexKit.app/Contents/MacOS/ck-basal`, the notices are in `CortexKit.app/Contents/Resources/`, and Apple's notarization ticket is in the app. The signing identifier is `io.cortexkit.projects`. The signature covers the whole app, so the program runs only from inside it: copy the app, never the program alone. The [shared app step](https://github.com/cortexkit/commons/tree/master/.github/actions/macos-module-app) makes the app and checks the finished ZIP.

Releases ship the app. That needs a `BASAL_REQUIRES_CORE` that names a core version that runs a module inside an app as its own: 0.25.37 or newer, for all systems. `script/stage.sh --packages` takes the program out of the app and signs it anew, so staging works with both forms.

A version is built once. To release one:

1. **Build:** start the workflow by hand on a commit of `main`. It makes the final packages and publishes nothing. They are the run's `release-assets` artifact.
2. **Test** exactly those files. Start only one such run for a commit: with two, nobody could tell which files were tested, and the release stops.
3. **Rehearse (optional):** start the workflow on the same commit with `rehearse_publishing`. It does what a tag does and stops before it publishes.
4. **Publish:** push the tag `v<version>` on the same commit. It builds nothing. It takes the packages of that run, verifies the ZIPs and checksums, and checks the module page, cause list and manifest against the commit before publishing.

A tag publishes only when the push CI run for its commit passed the production worker suites on both architectures of Linux and macOS, and all six native Windows jobs (two suites on each of `windows-latest`, `windows-2022` and `windows-11-arm`). `BASAL_REQUIRES_CORE` names the oldest public core version that the release works with.

## Staging

```sh
script/stage.sh                                   # first install, from a pushed commit
# An update needs a marker/control pair for each binary. These example needles
# distinguish the flow-scope/host-rejection build from its predecessor:
script/stage.sh --basal-marker flow_scope_required --basal-control operator_attestation_required \
  --worker-marker hostRejection --worker-control rquickjs
script/stage.sh --packages <dir> --basal-marker …         # an update from GitHub's release packages, without building here
script/stage.sh --local-only --staging-root "$(mktemp -d)"   # rig testing only
script/stage.sh --verify <stage dir>              # re-check an existing stage
```

In order, `stage.sh`:

1. **Refuses a dirty tree**, untracked files included, and refuses unless basal has a remote `origin` and `HEAD` is on `origin/main` (it fetches `origin main` first). `--local-only` skips only the `origin/main` check, for staging an unpushed commit onto the rig; the card, and a `pushed=no` line in each `.current` file, then say it was not pushed. Such a stage is for testing, never for handing over.
2. **Builds** `ck-basal` and `ck-basal-worker` in release mode, `--locked`, into `target/stage/`, with `CK_BUILD_GIT_SHA=<HEAD>` and `CK_BUILD_GIT_DIRTY` set as prefrontal's deploy script sets them. Each crate's `build.rs` embeds the commit: `ck-basal` declares it as the manifest's build provenance (`build_git_sha`), and both binaries print it from `--version`. It refuses if the build changed the tree, or if `ck-basal` contains the rig's kill switch (the string `BASAL_RIG_KILL_FILE`, present only in a `rig-kill-hook` build). With `--packages <dir>` it builds nothing: it unpacks both macOS programs from the release packages in that folder, `ck-basal` also out of `CortexKit.app`, and refuses if a checksum differs or a program doesn't carry `HEAD`'s commit.
3. **Signs for macOS** a copy of each, by the policy in [`script/signing.sh`](../script/signing.sh): `codesign --force --sign - --options runtime --identifier ck-basal` (and `ck-basal-worker`). Ad hoc, hardened runtime, a plain identifier, no entitlements. This replaces the whole signature of a release package, so a `ck-basal` out of `CortexKit.app` no longer needs the app's other files. The worker's QuickJS is an interpreter and needs no JIT, and its macOS sandbox is a Seatbelt profile it applies to itself. Never `get-task-allow`. It then refuses unless the signature verifies strictly, the identifier is exact, the `flags=` line carries `runtime`, and there are no entitlements.
4. **Smoke-tests the signed files** directly, never through cargo, which relinks a binary and silently reverts it to a linker signature:
   - `ck-basal --manifest` must name module `basal` and declare the commit as `build_git_sha`; `--version` on both must name the commit, clean;
   - the macOS worker's sandbox self-check, `script/sign-worker.sh verify` with `BASAL_WORKER_IDENTIFIER=ck-basal-worker`, as `flows-rig.sh place` runs it: the checked-in Seatbelt profile is embedded, and a file read, a socket connect and a program launch are all denied. [sandbox.md](sandbox.md) describes confinement and verification on each OS;
   - macOS debugger hardening: an unhardened ad-hoc copy of `/bin/sleep` is held running and `lldb -p` must attach to it (the control, without which a refusal proves nothing), then each signed binary is held running (`--version`, with its stdout a full pipe so it blocks) and `lldb -p` must be refused. Each held process is checked to be running that file's image, by inode, before the attach.
   Each file's inode and macOS codesign flags are recorded before and after; if either changed, it fails.
5. **Chooses first install or update** from whether `~/.local/share/cortexkit/bin/ck-basal` exists, and **checks the marker and control** before publishing a stage or writing a card. Both binaries must still embed the full commit sha. For a first install, the card is unchanged: the full sha is the marker, with controls `flow.install` and `refusing to run unconfined`. For an update, `--basal-marker`, `--basal-control`, `--worker-marker` and `--worker-control` are required, and both live destinations must be readable. Each marker must read at least 1 staged and 0 live; each control must read at least 1 in both. The card prints the actual `strings` counts, not expected counts. Choose needles against the outgoing build; the example above is not a permanent default.
   For updates it also compares the highest migration `version:` in `crates/basal-core/src/run_cutover/schema.rs` at `HEAD` with `SELECT max(version) FROM cortexkit_schema_version` in the live store. The store is opened with a SQLite `mode=ro` URI, never read-write; a missing or unreadable store refuses the card. The ck-basal command, not the worker command, gets `--migrates ~/.local/share/cortexkit/basal/store.db` if the build raises the schema version or converts the legacy SQLite `journal` table to the file-backed run log. That conversion removes the legacy table without raising the schema version, so a live store that still has the table needs a backup even at the same version.
   It measures the staged and live workers' protocol versions by sending a Hello requesting reserved version 0 and reading each VersionMismatch reply. No flow is activated. A failed or malformed reply refuses the card. Different versions automatically select a stop-the-world card: back up the store read-only, stop and disable basal, place both files with `--no-restart`, then start basal only after both placements succeed. Matching versions keep the worker-first update card.
6. **Stages** both under `<staging root>/basal-<short sha>/`, with a `.sha256` sidecar each that passes `shasum -c`, and a `revision` file. The default staging root is `~/.local/share/cortexkit/staging`. A stage directory is never rewritten: staging the same commit twice refuses.
7. **Declares it current**, writing `<staging root>/basal.current` and `<staging root>/basal-worker.current` through a temp file and a rename. Each holds `stage=` (the stage directory), `revision=` (the full 40-character sha) and `declared_at=` (UTC), plus `pushed=no (--local-only)` for a local-only stage. place-module.sh derives the file name from the destination binary's name without `ck-`, so the worker's card reads `basal-worker.current`.
8. **Prints the card** and saves it in the stage directory as `card.md`: card, signing, marker and control, store/rollback, order, and the post-placement check. Its CI line looks up the push-triggered CI run for the exact commit and names its conclusion and URL. It is not posted.

## What the placement gate checks, and what a first placement changes

place-module.sh runs one binary per call (`--dest` names the worker's destination), read-only unless given `--place`. Against this card:

| Arm | Result |
|---|---|
| sidecar (`<binary>.sha256` beside the staged file, `shasum -c`) | passes |
| kind (macOS Mach-O, and the same kind as the running file) | the staged files are Mach-O; there is no running file to compare |
| currency (`<staging>/basal.current` and `basal-worker.current`, `stage=` equal to the staged file's directory) | passes |
| macOS signing posture compared with the running binary; hardened runtime may be added, and is removed only with `--allow-unhardened` | no running binary to compare. Both carry runtime. |
| macOS `get-task-allow` refused | passes: no entitlements at all |
| designated requirement satisfied by the staged file | no running binary; ad-hoc requirements are cdhashes in any case |
| marker (staged ≥ 1, live 0) and control (both ≥ 1) | staged counts pass; no live binary to read |
| format floors (`check-format-floors.sh basal`) | no floors: none recorded, which passes |

The first-install card uses `--install` for each binary, with `--dest ~/.local/share/cortexkit/bin/ck-basal-worker` for the worker. Install mode requires that the destination not exist and checks the staged marker, macOS hardened signature, identifier and sidecar without comparing to a live image. It never restarts: both files must be in place before the operator approves basal's reserved, exclusive config entry and runs `ck module rescan`. Without `--install`, a missing destination refuses as an install rather than an update. The gate is read-only by default; the operator adds `--place` to perform either kind of placement.

basal's store is new, so there is no migration and no format on disk: no `format-floor.json` is written, and none is needed for the gate to pass.

## The update card

An update names a discriminator and shared control for each staged/live pair, their measured counts, the live and build schema versions, and the rollback. For matching worker protocols, run the two commands in the printed order:

1. **ck-basal-worker first**, `--module basal --dest ~/.local/share/cortexkit/bin/ck-basal-worker --no-restart`, with the worker's staged path, marker and control.
2. **ck-basal last**, `--module basal`, with its staged path, marker and control, and `--migrates ~/.local/share/cortexkit/basal/store.db` for a schema version rise or a conversion from the legacy `journal` table to the file-backed run log. Leave the default update restart enabled.

Warm workers are spawned by ck-basal. Restarting ck-basal last ensures every worker comes from the newly placed worker file, not a warm outgoing image. Between the two placements the old parent may spawn a new worker, so this order requires that every change to the parent-worker protocol (`crates/basal-proto`) since the live build is additive: the old parent must decode every message the new worker sends. A change that isn't additive needs basal stopped while both binaries are replaced. The commands on the card are gate-only; the operator adds `--place` to each after checking them.

For different measured worker protocols, or if the live worker embeds other script preludes than the build, follow the stop-the-world card instead: a worker refuses a script from a parent that was built with other preludes. Its SQLite `.backup` opens the live store with `mode=ro`, and records a checksum beside the backup. `ck module stop basal` disables the module until `ck module start basal`; confirm the parent and workers have exited before either placement. Both placement commands use `--no-restart`. The same schema-rise and journal conversion rules apply to ck-basal's `--migrates` snapshot. Never start basal between placements or after a failed placement. Rollback still requires both old binaries and a matching store snapshot together.

These parent-worker protocol bumps require replacing both binaries together:

| Version | Change |
|---|---|
| 10 | Adds board writes through `sink.board` (primitive code 25). |
| 11 | Adds wait resolution through `sink.wait.resolve` (primitive code 26). |
| 12 | Adds codemode's `sleep` pause (primitive code 27), which the flow profile refuses. |
| 13 | Adds room posts through `sink.room.post` (primitive code 28). |

Every new primitive requires a protocol-version bump, even when existing wire
codes are unchanged: an older peer cannot decode the new code. The stage card
measures the worker versions rather than assuming compatibility. Staged protocol
13 with live protocol 12 therefore selects the stop-the-world update, never a
mixed parent-worker pair.

On macOS, privacy (TCC) grants such as Files & Folders belong to a "responsible process", which a child normally shares with its parent. So `ck-basal` launches each worker *disclaimed*, making it its own responsible process, so flow code can never use a grant `ck-basal` holds. It does this with `subc-os`'s trampoline: `ck-basal` re-executes itself in a hidden single-threaded mode that sets the disclaim attribute and then becomes the worker. The environment stays empty, and the worker still closes inherited descriptors and applies its own Seatbelt profile. After its first Subconscious connection and before starting any warm spares, `ck-basal` runs the trampoline once in its check mode (the startup probe), which confirms it can launch disclaimed. If that fails, `ck-basal` exits rather than ever launching a worker plainly.

Fatal exits are reported to the supervisor, which restarts the module:

| Status | Name | Cause |
|---|---|---|
| 1 | startup failure | The first Subconscious connection or another startup prerequisite failed. |
| 75 | `EXIT_STORE_FAILURE` | A store failure, or a panic of a thread that the whole program depends on, requires a restart (`EX_TEMPFAIL`). |
| 76 | `EXIT_PRIVACY_IDENTITY_FAILURE` | `ck-basal` couldn't find its own executable, or the startup probe (the trampoline run once in its check mode) failed. No worker is launched. |

After placement, basal checks that `ck --json provenance basal` names the commit, the parent's and a worker's running images match their placed files by inode (allow up to five seconds for the ck-subc trampoline to exec, and fail if it never becomes the placed file), the sandbox verifies at the placed worker path, the store reads the build's new schema version with its tables intact, and `flow.list` answers.

## The rig run before a handover

Before staging, run the formatting, both clippy configurations, workspace tests and shell checks listed in [CONTRIBUTING.md](../CONTRIBUTING.md#the-gate). These complement, rather than replace, the signed-binary and live rig checks below.

On macOS, run the staged bytes on the ckdev-flows rig, basal's isolated test stack ([`script/flows-rig.sh`](../script/flows-rig.sh) documents it in its header; see also [testing.md](testing.md#the-ckdev-flows-rig)). Its root defaults to `~/Work/Projects/CortexKit-scratch/ckdev-flows`; set `BASAL_RIG_ROOT` to an absolute path to override it. The guard refuses roots under `~/.local/share/cortexkit/` or macOS external volumes (`/Volumes/`).

The head agent with access to production staging runs `copy-stage` first. It copies `ck-basal`, `ck-basal-worker`, their two `.sha256` sidecars, `card.md` and `revision` into the rig, and verifies both binary digests. Workers place from that rig-local copy, never from `~/.local/share/cortexkit/staging`:

```sh
STAGING=$(mktemp -d)
script/stage.sh --local-only --staging-root "$STAGING"
script/flows-rig.sh copy-stage "$STAGING/basal-<short sha>"
# The head agent gives the worker this copied rig-local directory; both use
# the same rig root.
RIG_ROOT=${BASAL_RIG_ROOT:-"$HOME/Work/Projects/CortexKit-scratch/ckdev-flows"}
script/flows-rig.sh build --prefrontal-rev <rev> ...      # basal at the same HEAD
script/flows-rig.sh place --from-stage "$RIG_ROOT/stages/basal-<short sha>"
script/flows-rig.sh config
script/flows-rig.sh test        # every case but the crash case, which is reported as not run
script/flows-rig.sh place       # the rig's own build again, with the kill switch
script/flows-rig.sh test        # the crash case too
rm -rf "$STAGING"
```

The staged `ck-basal` has no kill switch, so the contract suite cannot run its crash case on those bytes. The evidence for a commit is both runs at that commit.

## Rollback

For public releases, `stores.store.db` in `release-manifest.json` is the minimum
database step a reader must understand, not the latest step applied. The
`release_store` test checks `script/release/store-needed.txt` against the
startup chain's `needed()` value. A step is required unless explicitly marked
harmless. Before marking one harmless, test both directions: the older program
can still use the migrated data, and the newer program can read what the older
one wrote without running the migration again. Step 78 is required: programs
before it cannot read a watch without an end date. An undo across that boundary
restores a snapshot, so changes since the update can be lost and waiting work
can happen again.

- **First placement:** disable basal in the daemon's config (`"enabled": false` in its `subc.jsonc` entry, or remove the entry) and remove `ck-basal` and `ck-basal-worker` from `~/.local/share/cortexkit/bin`. basal's store, `<data_home>/cortexkit/basal/store.db`, holds only what basal wrote since; keep it for diagnosis or delete it with the binaries.
- **Later placements:** with `--place`, place-module.sh keeps the previous binary as `~/.local/share/cortexkit/staging/<binary>.rollback-<timestamp>` with its sidecar (the newest three per binary are kept), and the operator places it back with `--older`. `--older` only waives the currency arm: the rollback still passes every other arm, so its marker and control are chosen against the binary being rolled back. Roll back both binaries together: the module and the worker speak a protocol to each other and are built and tested as a pair.
- **Migrating update:** the ck-basal invocation includes `--migrates <store>`, which makes place-module.sh snapshot the live store before changing the binary. Rollback is the **old binary AND the store backup together**, with both binaries restored as a pair. A binary-only rollback fails closed: `basal_core::Store::open` returns "the store's schema is at version N but this build knows only up to M". Stop basal before restoring the store backup, restore both old binaries and the matching store snapshot, then restart. Never restore a store underneath the running module. If the schema did not rise, the card requests no migration snapshot.
- **Stage:** an unused stage is removed with its directory. If it was declared current, point the `.current` files back at the previous stage (or remove them) so the gate never takes a superseded build.
