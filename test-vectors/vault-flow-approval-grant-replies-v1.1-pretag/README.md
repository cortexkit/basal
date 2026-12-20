# Vault fleet flow approval grant replies, v1.1 pre-tag

`cases.json` and `SHA256SUMS` are copied byte for byte from the Credential
Vault's pre-tag recordings. The SHA-256 of `SHA256SUMS` is
`72be05e69fe76d41eb0f69ca975a0fd94a4dcd4843247b09ef52979e4b513405`.

The recorded `secret.request_flow_approval` replies bind grants to the daemon
machine `deadbeef200000000000000000000000`. The fleet connection statement in
`saved-key-plus-connection` instead names the vault federation member
`fed-computer:deadbeef100000000000000000000000`. Automations replays the
recorded requests and replies without rewriting the IDs or the statement.
`binding-mismatch` is expected to be refused because the reply's binding
methods differ from the grant row's methods.

The [v1 pre-tag pin](../vault-flow-approval-grant-replies-v1-pretag/) is
unchanged and still backs the v1 replays.
