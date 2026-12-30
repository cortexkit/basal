# Restore review rows for operator apps

These synthetic, pre-tag recordings extend `flows-phone-v1` without changing
its tagged fixtures. Each file contains the bare result from the served handler;
the live response wraps it in `{"result": ...}`.

- `overview.json`: `flow.overview` with `{}` after `flow.restore_status`.
- `details.json`: `flow.details` with `{"flow_id":"restore-review-sample"}` in
  the same review.

Both show an automation held off because it could not be verified. Its
`restore` is the row projection for the current review, not an action or a
receipt. The held row doesn't offer ordinary Resume. See
`restore-review-v1-pretag2` for the other `restore` causes and reminder pages.

Regenerate both samples and their checksums using the real handler:

```sh
BASAL_WRITE_VECTORS=1 cargo test -p basal-module --lib restore_review_wiring_status_page_watch_and_release --locked
```

Run the same command without `BASAL_WRITE_VECTORS` to check for drift.
