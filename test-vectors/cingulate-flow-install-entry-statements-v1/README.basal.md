# Cingulate flow-install entry statement samples in Basal

Copied byte for byte from the Cingulate tag `flow-install-entry-statements-v1`,
commit `7bd88a31a206d1d6a2c4ada40267ce65ed279467`. The upstream README and
`SHA256SUMS` are unchanged. The SHA-256 of `SHA256SUMS` is
`cfb7ace5dcf9460d744d416ec64181bc7f3d94e2046e8578081dc1a90e8ea307`.

Basal's tests use the accepted `consent.request` filings in `credential-phone.json`
and `connect-phone.json`. The fixture vault binds each statement to the test's own
flow identity. For Connect it also replaces `connect.name` (`crash-key`) with
`connect.provider` (`appstoreconnect`): catalog manifests declare the provider,
and Basal uses it as the slot name. The “Flow-install secret entry text” section
of Cingulate's `docs/contracts/consent-card-text-v1.md` says to show the signed
name with “Connection” and show the signed provider; it does not require distinct
values. The saved-key name is unchanged. The tests compare the filed entries
with the original request IDs and the exact encoded bytes returned by the fixture
vault.

`filing-refusals.json` shows that Approvals refuses forwarded statements,
incorrect flow bindings, inconsistent member IDs, durations other than `["version"]`,
and unknown statement kinds. It does not show a refusal for equal Connect name
and provider values.
