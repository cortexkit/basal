# Restore review projection samples

These are synthetic `Review::status`, `Review::row`, and `Review::page`
projection samples for Android, desktop, and iPhone readers. This pre-tag set
is a preview, not a tagged compatibility contract. These are **not service
replies**, and no choice to resume an automation has been enacted. All names are made up.
The enclosing case and row labels organize the samples; they are not API fields.

- `mixed.status`, `mixed.rows`, `mixed.page`: an eligible and an ineligible
  automation, plus a missed `not_started` reminder with Fonso and a Unicode
  note/title and a `started_unknown` reminder with no agent, note, or title.
- `deadline.before` and `deadline.after`: an upcoming reminder before and at
  its deadline. The review ID changes; the test asserts that requesting the
  old page from the later review returns `PageError::Stale`. No serialized
  service error is represented here.
- `pagination.status` and `pagination.pages`: 101 small missed reminders,
  with offsets 100 and then null.
- `zero_missed.status` and `zero_missed.page`: an empty review.

Regenerate from the checkout root with
`BASAL_WRITE_VECTORS=1 cargo test -p basal-core restore_review_vectors_match_projections_and_sha256sums`.
The test compares the full generated JSON and checksums to the recorded files.
