# Catalog compact flow views v2.6

The number skips to v2.6 because the tags up to v2.5 were given to earlier states of
this repository, before each set had a folder of its own.

These files record the real `catalog_consumer.check` handler through the fake
Entorhinal transport. They are pretty-printed JSON with a final newline.
Requests select `"review": "compact/v2"`; the legacy sample omits that member.

Only `cto-added.json` and `cto-added-legacy.json` change from
[catalog-flow-view-v2](../catalog-flow-view-v2/), and they supersede the files
of the same names there. In both files only `card_section` changes, on the
`remind-at` template lines:

| Before | After |
| --- | --- |
| `Parameter at: A time at most 365 days ahead` | `Setting: at: A time at most 365 days ahead` |
| `Parameter note: Text up to 4096 bytes` | `Setting: note: Text up to 4096 bytes` |
| `Instance lifetime: Up to 365 days` | `How long a copy lives: Up to 365 days` |
| `Set per instance: at sets the one-shot fire time` | omitted; `Runs` already says `once, at a time each Fonso sets` |

The compact typed views, `card_facts` and everything else in those replies are
unchanged. The other six samples in `catalog-flow-view-v2` also have unchanged
bytes: they stay only in `catalog-flow-view-v2`, where their tests still check
them. The fixtures use the exact published package copies under
`test-vectors/catalog-flow-view-v1/packages/` as described in v2's README.

`SHA256SUMS` covers this README and both JSON samples. Verify it with:

```sh
(cd test-vectors/catalog-flow-view-v2.6 && shasum -a 256 -c SHA256SUMS)
```

The focused tests compare fresh handler results byte-for-byte with these files
and verify their checksums:

```sh
cargo test --locked -p basal-module --lib catalog_flow_view_compact_v2_
```

To regenerate into a scratch directory, then review and copy the two JSON files
here:

```sh
BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS=target/scratch/catalog-flow-view-v2.6 \
  cargo test --locked -p basal-module --lib catalog_flow_view_compact_v2_
```
