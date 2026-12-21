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
When signing later, use the integer flow version as the record's `flow_version`.

To regenerate the code hash rows, run the focused test from the repo root:

```sh
cargo test -p basal-core --test catalog_packages --locked catalog_packages_match_basal_intake -- --exact --nocapture
```

| Basal id | Flow version | Basal code hash |
| --- | ---: | --- |
| `cortexkit--flow-remind-at` | 6 | `d18c51f5beba0544864dfb7e54e45bb474ea03150c0fe677b250b6cf12a78a6a` |
| `cortexkit--flow-watch-file` | 5 | `f05122cd1ea9a64f9afa4565bd60411e77d998d754a17d9f24ee7762bfef6db7` |
| `cortexkit--flow-watch-git` | 5 | `6f2b0bf65bde37ce66fd90046c3c804a7e22e2d0f0eed7b54041d6b5e0263358` |
| `cortexkit--flow-watch-github` | 7 | `6c12b0e176728ceff72a082ebbf77ecc04be60c64a6c95cca57101da9c6d2a92` |
| `cortexkit--flow-review-findings` | 2 | `4e20ad24a3ee796046dbb72f45fb7e812a7425b17a2c4be752d476ac4043a986` |
| `cortexkit--flow-github-repo-events` | 3 | `139f619dbbe19da159996c84259a0d7ada145cf32949fceaef874b30a668ed78` |
| `cortexkit--flow-github-ci-watch` | 3 | `ec0f8eb18d089bc9f02e838e1e717b2e2c9891493361dcbdeac4e4b72f0a2257` |
| `cortexkit--flow-board-tidy` | 10 | `f113d5477d6a814554c78f90a72a779d2da44486e76f281688bf634f948b562f` |
| `cortexkit--flow-daily-check-in` | 2 | `efe000545d2ab250df1bfd795e088b5a219b8f4c7709c247ea3e14cf22d800ac` |
