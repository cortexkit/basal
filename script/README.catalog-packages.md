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
| `cortexkit--flow-remind-at` | 8 | 6.0.2 | `61f74b7ae283e4db92563b276480698c808ac4fbbeccc33e29fe518ecdc5f69e` |
| `cortexkit--flow-remind-every` | 1 | 1.0.0 | `2c1a0e6b342fb756e8db8a81ed0da0b990f03f7549377ee3504e05ce9535efea` |
| `cortexkit--flow-watch-file` | 7 | 5.1.0 | `37d17da2e7ac3b48724ef22e8abd6e68895a8ad19e8b93b712ce88a213f12eb8` |
| `cortexkit--flow-watch-git` | 8 | 5.2.0 | `e48b5c5af26dae5f67ca1d96352b7692ee1d3541b70f03fe6a0d45d34eb9aaa9` |
| `cortexkit--flow-watch-github` | 9 | 7.0.2 | `f3862cdee3242e082fe2200a30670e11861ebf440ff29ec83bcfe354ea26fe9b` |
| `cortexkit--flow-review-findings` | 6 | 2.1.0 | `03417a0b9b7db579360d4ecbc1910de0e5e90fdb4a6a0b0233fa66b0e2e19e36` |
| `cortexkit--flow-github-repo-events` | 9 | 5.3.0 | `171d35a41d7829081062f97faaf9e307be5073de39b8330f954edd0c2882d7fc` |
| `cortexkit--flow-github-ci-watch` | 6 | 3.1.0 | `0b5c4dd279c03bd6ee5163c6b16b76b5c5731ae8603210d71cc87f14b23c757a` |
| `cortexkit--flow-board-tidy` | 13 | 9.0.4 | `1266af7a5868b12a12685be78f96458944d7687af55eb85bd7fefebdbe3a1b62` |
| `cortexkit--flow-daily-check-in` | 5 | 2.1.0 | `2dff781a901488d237062cbd87f8c20cfaa9c8a06b3ed89d46b938d818e1895f` |
| `cortexkit--flow-mail-address` | 1 | 1.0.0 | `3bddc8f0f79bddda00bfea0f93ae5a0d5205807d2989206b97cc29a5ee526c6c` |
