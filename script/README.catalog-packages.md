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
indentation and a final newline. The catalog version is `<flow version>.0.0`.
To release a new flow version as a patch of an earlier catalog version, add
`--package-version <flow-name>=<major.minor.patch>`, for example
`--package-version board-tidy=9.0.1` for flow version 10.
The flag takes one flow, so run the script once per flow that needs it.
`watch-file` at flow version 7 is released as minor version 5.1.0 and
`watch-git` at flow version 8 as 5.2.0, so personas that ask for `^5.0.0` accept
them:

```sh
script/catalog-packages.sh <out-dir-1> --package-version watch-file=5.1.0
script/catalog-packages.sh <out-dir-2> --package-version watch-git=5.2.0
```

Take only `flow-watch-file` from the first directory and only `flow-watch-git`
from the second. Both need an Automations that declares
`cap-basal-projects/v1`; older computers skip them.

`github-repo-events` at flow version 8 is released as patch 5.2.1 (7 was 5.2.0),
so that those personas accept it, too. Take only `flow-github-repo-events` from its output:

```sh
script/catalog-packages.sh <out-dir> --package-version github-repo-events=5.2.1
```

Released as patches: `board-tidy` 13 as 9.0.4, `review-findings` 5 as 2.0.3, and
`packages/flow-docs-proposals` 3 as 1.0.2 (that folder isn't built by this
script; its `ck.json` follows the published one).

Before a release, compare its version with the ranges in `requires.packages` of
the published `persona-base` and `persona-swe-head`. A version outside the range
never reaches a new customer.

When signing later, use the integer flow version as the record's `flow_version`.

To regenerate the code hash rows, run the focused test from the repo root:

```sh
cargo test -p basal-core --test catalog_packages --locked catalog_packages_match_basal_intake -- --exact --nocapture
```

| Basal id | Flow version | Basal code hash |
| --- | ---: | --- |
| `cortexkit--flow-remind-at` | 8 | `61f74b7ae283e4db92563b276480698c808ac4fbbeccc33e29fe518ecdc5f69e` |
| `cortexkit--flow-watch-file` | 7 | `37d17da2e7ac3b48724ef22e8abd6e68895a8ad19e8b93b712ce88a213f12eb8` |
| `cortexkit--flow-watch-git` | 8 | `e48b5c5af26dae5f67ca1d96352b7692ee1d3541b70f03fe6a0d45d34eb9aaa9` |
| `cortexkit--flow-watch-github` | 9 | `f3862cdee3242e082fe2200a30670e11861ebf440ff29ec83bcfe354ea26fe9b` |
| `cortexkit--flow-review-findings` | 5 | `1f81dbe21f3c87afb45842bf582e54d650eea68b7a3f8456ea6faf57cb13020e` |
| `cortexkit--flow-github-repo-events` | 8 | `a243b646de58a2cfe9e63074f6832e80d9b2efd22da2b64ea0a612c75d82fa8c` |
| `cortexkit--flow-github-ci-watch` | 5 | `eac1fe0a9663c48cc69b26ef0afaefacaa0103a5e9a61bafc2278fce64def01d` |
| `cortexkit--flow-board-tidy` | 13 | `1266af7a5868b12a12685be78f96458944d7687af55eb85bd7fefebdbe3a1b62` |
| `cortexkit--flow-daily-check-in` | 4 | `0c07b8f5e789f1eb0ea2e7c807e0c26fa6f89c05eccf8d816800ba2e966d45dc` |
| `cortexkit--flow-mail-address` | 1 | `3bddc8f0f79bddda00bfea0f93ae5a0d5205807d2989206b97cc29a5ee526c6c` |
