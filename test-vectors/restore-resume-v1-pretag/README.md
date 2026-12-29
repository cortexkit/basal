# Restored automation Resume (private test vectors)

These samples come from `flow.enable`, `flow.overview` and `flow.details`
management handlers with a stamped operator-app caller. The test restores a
database with invented flows and drives the handlers with fake Approvals and
vault outcomes; it does not contact a live provider.

`enable` (and `enable_repeat`) wraps the handler's success body as `reply` or its
failure body as `error`. A confirmed repeat returns the same provider id and
makes no new write or filing. Unconfirmed delivery does not claim that a card
was filed; the key wait does not claim an open card. `ordinary-resume.json`
records the unchanged success reply after a fresh ordinary install and pause.

`overview` is the row selected from `flow.overview`. `details` is the
`flow.details` body without its input manifest. The rows cover no request,
unconfirmed delivery, a confirmed card, a key wait, a person's decline, a
key deadline, expiry, cancellation, a temporary unsent request and a proven
provider refusal. Request bodies, scripts, manifests and vault statements are
not recorded.

To regenerate these files in a writable checkout, run
`BASAL_WRITE_VECTORS=1 cargo test -p basal-module --lib restored_resume_vectors_match_real_handlers_and_sha256sums --locked`.
Without `BASAL_WRITE_VECTORS`, the same test compares the recordings byte for
byte and checks `SHA256SUMS` and the complete file set.
