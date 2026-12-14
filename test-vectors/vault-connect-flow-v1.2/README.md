# Vault Connect flow v1.2 replacements

These are trimmed, synthetic samples from claustrum commit `0dfa0793`, tag
`connect-flow-v1.2`. The confirmed sample contains an approval for the bound
credential and a release for the original flow; the unavailable sample contains
an approval refusal, not a `secret.use` reply. Non-replayed admin and deposit
fields are omitted. Placeholders are filled only in tests: the statement is
encoded from the supplied decoded statement, and the released key is synthetic.
Basal uses the provider as the approval slot name and includes port 443 in its
fetch target, so the tests adapt those fields while checking the requests.

The upstream `SHA256SUMS` hashes to
`aca6de2728ae4ebc8b8e7a78e2006e03c0704b893847f093ec024b2eee63ffc7`.
The original sample hashes are:

- `confirmed-replacement.json`: `4aff1273ba0421ea7f2ab902ddfdc56add2a632fb28bfc660ff7a7fa9591792a`
- `unavailable-replacement.json`: `b10e83d4e2c8a502f0340c3299006298a601aeba7c20395deb05d9f666c2069f`
