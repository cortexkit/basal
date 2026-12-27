# Working in basal

Standing rules for workers. Follow them without asking. Ask only about what the last section lists.

## Building and testing

- Never compile, test or format Rust on the Mac. Use `runon: "linux"` (`linux,4c` for a build that needs it) for every cargo command, and `runon: "windows"` for Windows-only code.
- The build servers are shared by every CortexKit project and are the scarcest thing we have. Ask for `linux,4c,8gb` unless a build has failed for lack of memory. Run `cargo check -p <package>` first when you expect errors. Run each filtered test once: no repeat of a green run, and no second run of a red one without a change. Use your checkout's own target folder. Stop a build with bash_kill when you no longer need its result.
- Run only filtered tests: the tests for the files and behaviour you changed, by name or module filter (`cargo test -p <pkg> --test <file> <filter>`). Never run a whole package suite, the workspace, or `script/gate.sh`; the supervising agent runs the full suites once in its push gate. A filtered run longer than about 15 minutes means the filter is too broad.
- A failure that looks unrelated to your change: rerun that one test by name on the base commit, never the suite.
- macOS-only tests (Seatbelt, process attribution) can't run inside a worker shell, because macOS refuses a nested sandbox. When the change touches macOS code, run the affected tests by name on a fresh macOS machine with `runon: "macos"`. Otherwise leave them to CI and say so.
- Format on Linux with `cargo fmt --all -- --emit stdout`, then apply its output to the files you changed with your edit tool, and confirm with `cargo fmt --all --check`. Plain `cargo fmt --all` under `runon` is refused before it starts, because the write guard treats it as rewriting the whole checkout, so naming files in `return_paths` doesn't help. Don't wrap it in `sh -c` to get around the guard.
- `Cargo.lock` may be updated on the Mac with `cargo update -p <crate>` for the crates your change needs. That command records versions and compiles nothing. Never use `--workspace`.

## Before you deliver

- Before delivery: `cargo fmt --all --check`, `cargo clippy -p <changed packages> --all-targets --locked -- -D warnings`, and your filtered tests, all on Linux. Report the commands and results. Don't run `script/gate.sh` or its lanes, and don't call `ck motor run` (worker Seatbelt can't read MOTOR's connection file).
- After adding, changing or removing a log line in `basal-module`, `basal-core` or `basal-host`, regenerate `crates/basal-module/doctor-manifest.json` on Linux with `cargo run --locked -p basal-module --example doctor-log-manifest -- --crate crates/basal-module --crate crates/basal-core --crate crates/basal-host --out crates/basal-module/doctor-manifest.json` and bring it back with `return_paths`. `ck doctor` recognises log lines by this file, and the gate refuses an outdated one.
- A bug fix comes with a test that fails without the fix. Show it once (revert the fix, run that test by name, restore) and quote the failure in your report. A remote job can't edit tracked files, so make the revert in your own checkout with your edit tool, run only that test remotely, and restore the fix as soon as the job ends. Do one control at a time, and finish with `git diff` showing only your intended changes.
- `Cargo.lock` updates that need the network: run them under `runon: "linux,net"` with `CARGO_NET_OFFLINE=false CARGO_REGISTRIES_CRATES_IO_PROTOCOL=sparse`, and return `Cargo.lock` with `return_paths`. The build server's default index is a stale git copy, which can miss recent releases. An exact pin in `Cargo.toml` must be changed first; `cargo update --precise` can't cross it.
- Run a sidekick comment review on your diff and fix what it flags.
- Keep searches, including requests to the `sidekick` tool, inside your checkout. If you need a contract or facts about another repository, ask the Fonso that assigned the work. It will ask the owner or supply the agreed samples.
- Commit as `ualtinok <94532+ualtinok@users.noreply.github.com>`.
- Design notes, field mappings, evidence and investigation write-ups go in the git-ignored `.cortexkit/internal-docs/` (they reach the main checkout when your work is settled). Never commit them under `crates/` or `docs/`; `docs/` is public user documentation. Anything a later engineer needs to read the code goes in a code comment.

## Pre-approved; don't ask

- Updating test fixtures, stand-ins and assertions that encode the old behaviour your change deliberately replaces. Say which ones, and why.
- Regenerating a sample or golden file with its own generator when the output differs only because of your change. Never hand-edit a generated file.
- Adding a test-only seam behind `#[cfg(test)]` or the `test-support` feature.
- Merging `origin/main` into your branch and keeping both sides of a conflict.
- Adding a fingerprint to `.gitleaksignore` for a synthetic test value, with a comment saying why.
- Bounding a hanging test with a deadline. Widening a timing assertion only with measured evidence.

## Ask first

- A store migration, a worker protocol change, or anything a rollback can't undo.
- A change to a tool's description or input schema (`codemode`, `flow`). Agents' hosts register these, and a change can lock agents out.
- A new manifest field, refusal code or wire shape another module reads.
- Security boundaries: sandbox, caller admission, secrets, route scopes.
- A premise in your brief that turns out to be false. Stop and say so; don't build around it.
- Removing or loosening an assertion.
