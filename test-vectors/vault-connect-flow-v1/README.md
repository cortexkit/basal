# Vault Connect flow v1 approvals

`provider-flow.json` is the unmodified synthetic sample from claustrum tag
`connect-flow-v1`, commit `bb3bccee96cd60a5891676939f7c89bb9bd92054`, at
`crates/credentials-module/tests/fixtures/connect-flow-v1/provider-flow.json`.

The `secret.request_flow_approval.by_entry` case records the approval request
and decoded credential statement but not the reply envelope. To replay the
case, encode the statement as unpadded Base64URL and supply an
`approval_required` reply envelope.
