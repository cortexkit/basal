# Release notices

`components.json` is the shared list for **both** `ck-basal` and
`ck-basal-worker`. Each ZIP also gets its own dependency and runtime report for
the program and target built for that ZIP.

When a bundled component changes, update its version, source link and full
license text together. The Rust reports cover the licenses shipped by their
crates, including the native sources in `aws-lc-sys` and `ring`, and the CA
root data in `webpki-roots`. The IANA notice is separate from the license of the
`jiff-tzdb` packaging code; `jiff-tzdb.txt` carries both texts.

The shared action adds SQLite's `blessing` notice when `libsqlite3-sys` builds
bundled SQLite, and the engine's MIT notice when `rquickjs-sys` builds QuickJS.
Keep the separate Unicode data notice in `components.json`; the action's
QuickJS entry covers the engine, not its Unicode data tables. The action also
adds the Zig runtime notices for the Linux builds and the static Microsoft
runtime notice for Windows.
