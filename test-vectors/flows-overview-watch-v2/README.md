# flows-overview-watch-v2 vectors

Frames of `flow.overview_watch {"changes":true}` and one page of
`flow.overview {"only_removed":true}`, generated from basal's real handlers.
All ids are synthetic.

Without `changes`, the watch sends the frames shown in
`flows-phone-v1/overview-watch.json`.

## Frames of one watch, in this order

Each file holds the JSON body of one StreamData frame.

| File | What it shows |
| --- | --- |
| `snapshot.json` | The first frame: the whole state, as without `changes`. |
| `changes.json` | `flow-watch-synthetic` finished a run, `flow-new` is new and `flow-b` was removed. `base` is the digest of `snapshot.json`. |
| `fallback-snapshot.json` | More than half of the rows changed, so the whole state comes again. |

To apply a `changes` frame, compare its `base` with the digest you got last.
If they are equal, delete the rows named in `gone`, put each row of `flows` in
the place of the one with its `flow_id`, and keep `digest` for the next frame.
If they differ, a frame is missing: open the watch anew. `digest` can't be
computed from the rows, because it also covers `as_of_ms`.

A state that is too large to send arrives as `{"frame":"hint","digest":...}`.
Read `flow.overview` then. No `changes` frame follows a hint until a snapshot
has come.

## Removed rows only

`overview-only-removed.json` is the bare result of
`flow.overview {"only_removed":true,"removed_limit":1}`. `flows` has no live
row, and `removed_next_cursor` leads to the next page. A live reply wraps the
result as `{"result": <body>}`.

## Refusals

Each file holds `{"error": {code, message}}`, which arrives as an error frame.

| File | Request |
| --- | --- |
| `refusal-changes-with-include-removed.json` | `flow.overview_watch {"changes":true,"include_removed":true}` |
| `refusal-changes-not-boolean.json` | `flow.overview_watch {"changes":"true"}` |
| `refusal-only-removed.json` | `flow.overview_watch {"only_removed":true}` |
| `refusal-watch-limit-reached.json` | One more watch while 32 are open. |

An older Automations doesn't know `changes` or `only_removed` and refuses them
with `invalid_params`. Send the request without them then.

## Regenerate

`SHA256SUMS` covers the JSON files. Write them and their checksums with:

```sh
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --lib overview_watch_v2_vectors_match_real_handler_and_sha256sums
```

Without `BASAL_WRITE_VECTORS=1`, the same test checks for drift.
