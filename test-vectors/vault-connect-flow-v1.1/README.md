# Vault Connect flow v1.1 approvals

These vectors are reconstructed from the vault's sanitized samples, not verbatim
wire captures. The source is claustrum commit `affc4628` (vault provenance, not a
revision in this checkout). Only the `secret.request_flow_approval` parameters
and result are included; all IDs are synthetic.

- `before-deposit.json`: the first request with no bound entry returns a
  `ck-secret-flow-connect-statement/v1` statement.
- `live-binding.json`: a request with an existing binding returns a
  `ck-secret-flow-credential-statement/v1` statement for the bound entry,
  even though a second entry is present.
- `replaced-binding.json`: replacing the bound entry results in
  `entry_choice_required`, which Basal reports as `secret_vault_choice_required`.

The successful source results contain the literal placeholder
`<statement_b64url>`. In each vector it is filled with unpadded Base64URL of the
compact JSON of the corresponding exported `statement`. The `<request_id>` and
`<incarnation>` placeholders remain synthetic values. The vectors retain the
source slot label `key`; tests change only the slot label when replaying the
statement for a request that uses Basal's provider-derived name.

The older `connect-flow-v1` `by_entry` sample also uses
`ck-secret-flow-credential-statement/v1`, with `credential.id`,
`credential.incarnation`, and `credential.name`, and no `connect` object. It
contains the decoded statement but no result envelope, so it is not replayed.

SHA-256 of the supplied source files before trimming:

| Source | SHA-256 |
| --- | --- |
| `before-deposit.json` | `34c13b4606e1dcda9cf7cef030ebb03f6d15d3fd4e09f2f5c5287f57aac1be31` |
| `live-binding.json` | `fcf393fcdcaaab24a6163a5867244325c820b8375bccd453a1dfca13786efcb3` |
| `replaced-binding.json` | `f7b60941052e65cff9b5a10c702840a6270a10c83e19b20868ce7417d8151273` |
| `v1-provider-flow.json` | `8d4dfb6da1689fb5f961331ed0d5c41490a3898fd1fc2ef4433363df4aaef06a` |
