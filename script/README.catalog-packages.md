# Built-in catalog flow packages

Run `script/catalog-packages.sh <out-dir>` with Git and the workspace Rust
toolchain available. Use a new or empty output directory. The script writes
one `flow-<name>` folder per built-in flow; it does not archive, sign, or publish
anything.

The script reads the built-in flows under `templates/` at Git `HEAD`, so
uncommitted edits are not packaged and each `ck.json` links to the source files
at the named commit.
`flow.js` is copied byte for byte. `flow.json` changes only the `id` value to
Basal's catalog id and is serialized with sorted object keys, two-space
indentation and a final newline.

The script takes each package's Catalog version from the table below, also as it
is at Git `HEAD`. If a flow version has none there, the script stops and makes no
package at all. So whoever raises a flow version also writes its row: the new
flow version, the Catalog version and the code hash.

Choose the Catalog version so that the published personas accept it. Compare it
with the ranges in `requires.packages` of the published `persona-base` and
`persona-swe-head`: a version outside the range never reaches a new customer.
Most new flow versions are therefore patches of the Catalog version before them.
`remind-at` 7 was 6.0.1, for example, so 8 is 6.0.2. To try another number once,
add `--package-version <flow-name>=<major.minor.patch>`.

From a package's second release on, the author writes `CHANGELOG.md` in its
template directory, newest version first. The first line must be `## <version>`
using the effective Catalog version (including any override), not the inner
flow version. The script copies the committed note byte for byte to the package
root and lists it in `ck.json`. Correct stale notes and commit them before
generating.

Take only the packages that you want to release from the output. `watch-file` and
`watch-git` need an Automations that declares `cap-basal-projects/v1`; older
computers skip them. A manifest with `template.max_lifetime` set to
`"until_stopped"` adds `cap/basal.ongoing@1` to its package requirements. This
applies to `github-repo-events`, `github-ci-watch`, `review-findings`,
`daily-check-in`, and `remind-every` in the table below. Computers that don't
advertise `cap-basal-ongoing/v1` skip those package versions.

`packages/flow-docs-proposals` 3 is released as 1.0.2. That folder isn't built by
this script; its `ck.json` follows the published one.

When signing later, use the integer flow version as the record's `flow_version`.

Run this command from the repo root to check the code hashes. The test prints
the generated hashes and reports any missing or stale rows:

```sh
cargo test -p basal-core --test catalog_packages --locked catalog_packages_match_basal_intake -- --exact --nocapture
```

| Basal id | Flow version | Catalog version | Basal code hash |
| --- | ---: | ---: | --- |
| `cortexkit--flow-remind-at` | 9 | 6.0.3 | `6fd643b007d808b0d1f712d801a8a9fe7954f7e6840fd1714f026ebf79778ed6` |
| `cortexkit--flow-remind-every` | 2 | 1.0.1 | `d9da64649cd1d3011cc0d811503ff5b14e1d46f39891359a265c0f0f6fb46a36` |
| `cortexkit--flow-watch-file` | 8 | 5.1.1 | `d8ea69b90664602b40d60c3309fe691a20f121c8e65ef00e29364b6b43bd68da` |
| `cortexkit--flow-watch-git` | 9 | 5.2.1 | `5bfb220bdc0b0556283774f6ad46a0ec1264f7ed19e162c2b1b957ef0d8274d3` |
| `cortexkit--flow-watch-github` | 10 | 7.0.3 | `5e65d7f32e03ab9f5ab0bde2fa81348fcaade0d89a098240722b66a532736e50` |
| `cortexkit--flow-review-findings` | 7 | 2.1.1 | `dd0f061a227103888dc214a8003dc2c63161cc4182313b77e5cb877c3a9de2f5` |
| `cortexkit--flow-github-repo-events` | 10 | 5.3.1 | `9070d0598014b37d4224a129332b1c5febc5f72b1eb21d95255703e2d69f05cb` |
| `cortexkit--flow-github-ci-watch` | 7 | 3.1.1 | `0cc28f4c4b749b47595dd03c7d4ab447da103b65a60bd7d0f68f5bd236c8c2f4` |
| `cortexkit--flow-board-tidy` | 14 | 9.0.5 | `1ab1720a87cdd7596c9e8d3ff3c47530475dfedfd94647ba4b9117ab4786b5bf` |
| `cortexkit--flow-daily-check-in` | 6 | 2.1.1 | `31992b0057b165eabe9535b1906cc17ea3d49e70262dc5b18af6a56488f8cf7d` |
| `cortexkit--flow-mail-address` | 1 | 1.0.0 | `3bddc8f0f79bddda00bfea0f93ae5a0d5205807d2989206b97cc29a5ee526c6c` |
