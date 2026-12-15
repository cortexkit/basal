# Saved-key and connection flow-install approvals

`secret-flow-credential-v1.json` is the canonical statement source from the
claustrum tag `connect-flow-v1.1` (commit `affc46286508afb41c80c44ff898f4de12cca8a8`),
`crates/credentials-core/tests/vectors/secret-flow-credential-v1.json`.
The generator encodes the supplied bytes as unpadded base64url without rebuilding
the statements:

| Source case | SHA-256 of statement bytes |
|---|---|
| `cred` | `a6ca29aa72f6b427dfa5db1a7b91b59c28ce3d9786db62a57e6713d7c60cc96c` |
| `connect` | `d0b23bb1371f47ad22e766b9916a40e9d0cc8a7cfbbf12a0d5716453e2e08011` |

The real Cingulate handler receives the filings on a `reserved:basal` route with
a seeded clock at `1700000000000`, before the vault deadline `1700086400000`.
`credential-phone.json` and `connect-phone.json` capture paired phone list, get,
watch, and approval or decline. The paired desktop and trusted local desktop
files capture the same reads plus an install choice on a mixed card with both
source entries and an existing v1 statement. The v1 entry has an earlier deadline;
the paired routes record the envelope binding on approval and the local desktop
records only the choice. The example envelopes are not signatures or live grants.

`old-reader.json` shows a paired phone with `secret-use-approval` but without
`flow-install-entry-statements`: list and watch show only the legacy card, even
when replaying removals after pruning. Get and answer cannot act on the mixed
card. `filing-refusals.json` covers forwarded, wrong-flow, wrong-member, wrong-duration,
and unknown-kind statements.

Regenerate with:

```sh
cargo run -p cingulate-vectors --example generate_flow_entry_statements_vectors --locked
```

Pass `-- --check` to compare the handler's output and `SHA256SUMS` without
rewriting any files.
