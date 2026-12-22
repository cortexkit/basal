# Release notices

`components.json` covers **both** `ck-basal` and `ck-basal-worker` together.
The shared notices action has no per-program or per-platform component filter,
so both ZIPs carry this list. Each ZIP still gets a separate Rust dependency
report for its program and target.

When a bundled component changes, update its version, source link and full
license text together. The Rust reports cover the licenses shipped by their
crates, including the native sources in `aws-lc-sys` and `ring`, and the CA
root data in `webpki-roots`. The IANA notice is separate from the license of the
`jiff-tzdb` packaging code; `jiff-tzdb.txt` carries both texts.

The shared action adds the SQLite notice when it detects the `bundled` feature
of `libsqlite3-sys`. Do not duplicate SQLite in `components.json`. Before
running this release workflow, the action must be pinned to a revision that
detects bundled SQLite and accepts its SPDX `blessing` notice.
