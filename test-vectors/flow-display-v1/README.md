# Flow display v1 wire samples

`records.json` contains requests and replies from Basal's `flow.display`
handler. `caller` identifies the daemon-stamped principal on an unscoped
route; it is not part of the request body. The handler returns only the title
used to label an incoming call card, not an authorization decision.

The cases cover an ordinary flow with an omitted, null or historical version,
a template instance with and without a version, an unknown flow, a version
not held for a known flow, and a refused caller.

Check replies and checksums from the real handler with:

```sh
cargo test -p basal-module --locked --test flow_display display_op_vectors_match_phone_titles_and_explicit_versions -- --exact
```

To regenerate, run the same command with `BASAL_READER_VECTOR_OUTPUT` set to
a writable output directory. The test writes `records.json` and `SHA256SUMS`
under its `flow-display-v1` subdirectory. Verify both together with
`shasum -a 256 -c SHA256SUMS` from this sample directory.
