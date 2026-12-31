# Restore review projection samples with causes

This edition keeps the review, deadline and reminder-page examples from
`restore-review-v1-pretag2`. The `cause_rows` examples distinguish automations
whose kind stays off after a restore onto another computer from registered
package automations that need a fresh approval here before they can resume.

The recorded earlier editions are unchanged. Generate `cases.json` and
`SHA256SUMS` with:

```sh
BASAL_WRITE_VECTORS=1 cargo test -p basal-core --lib restore_review_vectors_match_projections_and_sha256sums
```
