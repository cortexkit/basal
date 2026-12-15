# Catalog compact flow views v2

These files record the real `catalog_consumer.check` handler through the fake
Entorhinal transport. Successful replies and the `review_too_large` error body
are pretty-printed JSON with a final newline. Requests select the new mode with
`"review": "compact/v2"`; the legacy sample omits that member.

The board-tidy and remind-at packages use the exact published `flow.js` and
canonical `flow.json` copies under `test-vectors/catalog-flow-view-v1/packages/`.
The test reconstructs the release `ck.json` with its recorded source revision,
member hashes, and envelope SHA-256, so later template edits cannot change these
samples.

- `cto-added.json`: board-tidy 5 (39,334 script bytes) and remind-at 6, both
  added and both present in request order. Neither the card nor either typed
  view contains script text; each source is a member, SHA-256 and byte length.
- `present-and-added.json`: an already installed flow next to a new flow. The
  present flow has its own source reference and stays out of `card_facts`.
- `update-empty.json`: a new version over an approved version with the same
  script and permissions. Its typed update has `changes: null` and `rows: []`.
- `update-changed.json`: changed, added and removed comparison rows, nullable
  before/after values, and the author's `changes` text.
- `added-provider-need.json`: an added flow declaring an `openai` provider
  secret for `api.openai.com`. The top-level `needs` binds the provider to
  its flow package and version, the typed view carries the "Uses secrets"
  extra row, and no script text appears.
- `added-two-keyed-flows.json`: two added flows, both needing `openai`, one
  also needing `github`. The top-level `needs` carries three entries sorted
  by (package, version, provider), each bound to its flow package.
- `cto-added-legacy.json`: the same two-package check without the review flag. Old mode
  is unchanged, including script text and omission of the over-16-KiB typed
  board-tidy entry. The pre-existing v1 and v1.1 vectors are also unchanged.
- `review-too-large.json`: the named refusal when the canonical reply exceeds
  1,048,576 bytes. `detail.packages` names flow packages from largest typed
  entry to smallest; no partial reply is returned.

`SHA256SUMS` covers this README and all eight JSON samples. Verify it with:

```sh
(cd test-vectors/catalog-flow-view-v2 && shasum -a 256 -c SHA256SUMS)
```

The focused tests compare fresh handler results byte-for-byte with these files
and verify their checksums:

```sh
cargo test --locked -p basal-module --lib catalog_flow_view_compact_v2_
```

To regenerate into a scratch directory, then review and copy the files here:

```sh
BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS=target/scratch/catalog-flow-view-v2 \
  cargo test --locked -p basal-module --lib catalog_flow_view_compact_v2_
```
