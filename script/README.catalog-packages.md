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
`watch-file` and `watch-git` at flow version 7 are released as minor version
5.1.0, so personas that ask for `^5.0.0` accept them:

```sh
script/catalog-packages.sh <out-dir-1> --package-version watch-file=5.1.0
script/catalog-packages.sh <out-dir-2> --package-version watch-git=5.1.0
```

Take only `flow-watch-file` from the first directory and only `flow-watch-git`
from the second. Both need an Automations that declares
`cap-basal-project-folders/v1`; older computers skip them.

When signing later, use the integer flow version as the record's `flow_version`.

To regenerate the code hash rows, run the focused test from the repo root:

```sh
cargo test -p basal-core --test catalog_packages --locked catalog_packages_match_basal_intake -- --exact --nocapture
```

| Basal id | Flow version | Basal code hash |
| --- | ---: | --- |
| `cortexkit--flow-remind-at` | 7 | `50b01aa20e65618f6206d6a746c24a4551194abb880d8b581462bafd33098bc5` |
| `cortexkit--flow-watch-file` | 7 | `37d17da2e7ac3b48724ef22e8abd6e68895a8ad19e8b93b712ce88a213f12eb8` |
| `cortexkit--flow-watch-git` | 7 | `31070d0eed12c54e45d9e0d5b1c973bc71785e33d7cc2b04918ee2ee431a0702` |
| `cortexkit--flow-watch-github` | 8 | `9b75072259f2156aa37cb99a37d0883937f71ce6a5a11b06d2f98370fe7e657b` |
| `cortexkit--flow-review-findings` | 3 | `6e96790cd3bba4811eef362da537d195d96595b8bb62c5b5860934bc60123f5c` |
| `cortexkit--flow-github-repo-events` | 4 | `c4b45e61b37fdf0209b97055ba1f48d0f77f9103707b2ab428a2c50e5b89f886` |
| `cortexkit--flow-github-ci-watch` | 4 | `7e474ad337c40751e327d0a1f64e7b09e527e5e345fac5c5ecbbb5d7cf16a6d5` |
| `cortexkit--flow-board-tidy` | 12 | `14c286dc4a8b5c51e3b0515a4ddafaf7c50d979029fbab8e001e6cfc9b8755e3` |
| `cortexkit--flow-daily-check-in` | 3 | `006e6ea82741910fd9204f1442c457114746859788c62e7501258c248515cbdb` |
| `cortexkit--flow-mail-address` | 1 | `c92a5f4dc5469fd431c8938a3d0570a5a7ced6dca655a8f4dffb1fddd3b2aed2` |
