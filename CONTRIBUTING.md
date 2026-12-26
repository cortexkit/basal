# Contributing to basal

## The gate

A change lands only when everything below passes. CI runs it on every pull request and every push to `main` (`.github/workflows/ci.yml`); run it locally first. [README.md](README.md#build-and-test) says which commands need more than the Rust toolchain.

Formatting and lints, both clippy configurations:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --workspace --all-targets --features basal-module/rig-kill-hook -- -D warnings
```

Tests, with and without the rig kill hook. Portable production-mode tests run on both Linux architectures; their hook-enabled pass runs on x86_64 Linux only. Worker packages run in production mode on every Linux, macOS and Windows image. The hook-enabled worker pass runs on macOS (where the rig uses the hook) and x86_64 Linux (for Linux coverage); hook-enabled clippy still runs on all three platforms in the `checks` job (x86_64 Linux, Linux aarch64 and macOS):

```sh
cargo test --locked -p basal-proto -p basal-core -p basal-host
cargo test --locked -p basal-proto -p basal-core -p basal-host --features basal-host/rig-kill-hook
cargo test --locked -p basal-worker -p basal-module -p basal-testkit -p basal-rig
cargo test --locked -p basal-module -p basal-rig --features basal-module/rig-kill-hook
```

CI also builds every target at the workspace's `rust-version` in `Cargo.toml`:

```sh
minimum=$(sed -n 's/^rust-version = "\([^"]*\)".*/\1/p' Cargo.toml)
cargo +"$minimum" check --workspace --all-targets --locked
cargo +"$minimum" check --workspace --all-targets --locked --features basal-module/rig-kill-hook
```

Formatting and the script checks run once in a build-cache-free `lint` job:

```sh
shellcheck -x script/*.sh
/bin/sh -n script/stage.sh
python3 script/check-path-deps.py
python3 script/check-ckdev-names.py
python3 script/check-local-paths.py
python3 -m unittest script.tests
```

Tests are ordinary cargo tests, run per crate as above. Each Windows image (`windows-latest`, `windows-2022` and `windows-11-arm`) runs two parallel package groups: launcher + worker + host (including the remaining workspace packages), and module + core + testkit + rig. The workspace pass includes all host tests once; launcher and worker suites retain both production and `deviations` modes.

## Commits

- Author commits with your GitHub no-reply address (`<id>+<user>@users.noreply.github.com`), not a personal or work address.
- Keep local paths out of tracked files. `script/check-local-paths.py` refuses absolute user-home paths; also leave out machine names and other paths that exist only on your machine.
- Don't commit raw logs or generated machine output. Measurements that back a performance claim belong in [`evidence/`](evidence/README.md), with the command that produced them.
- Commit a safety guard together with the source it guards and the test that catches a broken guard.

## Where code goes

[STRUCTURE.md](STRUCTURE.md) has the full directory map and the steps for each kind of change.

| Crate | Owns |
|---|---|
| `basal-proto` | The parent–worker IPC protocol. A change that isn't additive needs the stop-the-world update ([docs/deploy.md](docs/deploy.md#the-update-card)). |
| `basal-worker` | `ck-basal-worker`: the QuickJS engine and its self-confinement on each operating system ([docs/sandbox.md](docs/sandbox.md)). |
| `basal-launch` | Windows process creation: the LPAC worker launch, job-owned child processes and the shared spawn lock. |
| `basal-core` | The SQLite store and schema, admission, the run log and in-memory run actors, manifests and authorization, the scheduler and the activation driver. |
| `basal-host` | The `Host` boundary for flow calls, the built-ins, the adapters to the fleet's modules, and the deterministic mock. |
| `basal-module` | `ck-basal`: the subc manifest and serving, the codemode tool-provider role, the worker pool, the flow ops, dry runs and consent cards. |
| `basal-testkit` | Test parents, crash and cut harnesses, and benchmarks. |
| `basal-rig` | Test support for the ckdev-flows rig only; never deployed. |

Test doubles and test-only helpers stay behind `cfg(test)` or the owning crate's `test-support` feature ([docs/testing.md](docs/testing.md#test-only-code)). Scripts live in `script/`, with their offline tests in `script/tests/`. Checked-in flows live in `flows/` and templates in `templates/`.
