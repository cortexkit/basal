# Catalog flow replies v1.7

These captures supersede the corresponding ensure replies and copy events in
[`catalog-flows-v1`](../catalog-flows-v1/). Only `seq` changes: it now starts at
the fixture's Unix millisecond clock and rises by at least one per change to
the same copy, including when several changes share a millisecond. Restoring an
older store no longer resets the next sequence to a low counter value.

The unaffected samples are still compared in `catalog-flows-v1`, with
[`catalog-flows-v1.6`](../catalog-flows-v1.6/) still supplying `check-reply.json`.
To record these samples, point `BASAL_RECORD_CATALOG_VECTORS` at a scratch
directory and run `catalog_ensure_records_real_handler_replies`,
`catalog_copy_changed_events_are_ordered_inline_and_skip_replays`,
`catalog_install_approval_records_real_handler_replies`,
`catalog_require_covered_serves_and_replays_without_a_card`, and
`catalog_ensure_template_defaults_records_copy_and_runs_at_bound_cron`.
`SHA256SUMS` covers the samples published here.
