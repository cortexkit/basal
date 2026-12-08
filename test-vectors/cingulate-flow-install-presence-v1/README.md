# Cingulate flow install presence samples

Copied byte for byte from Cingulate 0.35.0, commit
`a4f3470784889cee597ad9965cf6dbf598afa48b`, in
`test-vectors/consent-requester-v2/`. The matching hashes are copied from its
`SHA256SUMS`.

- `flow-install-presence-filing-request.json`: the optional top-level
  `require_presence` in a `flow_install` request.
- `flow-install-presence-desktop-approve-reply.json`: a served operator reply
  with `presence: "verified"`. The Basal consent-path test uses this presence
  value in a requester answer for the actual Basal filing, which has its own
  binding and option IDs.
