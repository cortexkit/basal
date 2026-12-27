# Restore review projection samples with causes

These are synthetic `Review::status`, `Review::row`, and `Review::page`
projection samples for Android, desktop, and iPhone readers. This pre-tag set
is a preview, not a tagged compatibility contract. These are **not service
replies**, and no choice to resume an automation has been enacted. All names
are made up. The enclosing case and row labels are not API fields.

`mixed`, `deadline`, `pagination`, and `zero_missed` repeat the cases in
`restore-review-v1-pretag`, adding only `causes` to rows with
`would_resume: false`. Each row is the value of the app row's `restore` field.
The status and reminder pages are unchanged and do not contain these causes.

`cause_rows` contains held rows from a review joined with synthetic,
validated findings. It shows every cause for an automation that would stay
off. In particular, the folder instruction is present only for the explicit
folder-needed finding. The cause describes the review; it does not offer or
perform an action.

Regenerate from the checkout root with
`BASAL_WRITE_VECTORS=1 cargo test -p basal-core restore_review_vectors_match_projections_and_sha256sums`.
The test checks the full generated JSON and the checksums in both pre-tag sets.
