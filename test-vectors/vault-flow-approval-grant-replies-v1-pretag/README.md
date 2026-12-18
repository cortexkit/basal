# Vault fleet-mode flow approval replies, pre-tag

`flow-approval-grant-replies-v1.json` holds the vault owner's recordings of the
real `secret.request_flow_approval` handler, made before the vault tagged them.
They are pre-tag recordings: a later tagged set may change them. The file is
copied byte for byte. Its SHA-256 is
`3d3c89409d6f0d9ba56ddd43e349b4ffcfb19055ae73ada622eef790f9c62c26`, as listed in
the `SHA256SUMS` file the vault owner shipped beside the recording (that file
hashes to
`ef5495e878ed728eb881c6a023051cc635d082a7dbb1e40a8466da3ebb904daf`).

Each case lists `calls`, each with the `request` Automations sends, the vault's
`reply` and its `form`. Every request names
`client_features: ["flow-install-grants"]`. On a computer the vault runs in
fleet mode, a `grant` reply is
`{request_id, binding, grant: {record_b64url, payload_b64url}, deliver_until_ms}`
with no top-level `status`. A `statement` reply has the same form as before.
`reader` says whether Automations must accept the case.

| Case | Calls | Reader |
| --- | --- | --- |
| `one-key` | One API key granted. | accepts |
| `two-keys` | An API key and a site login, both granted. | accepts |
| `saved-key-plus-connection` | A saved key (`credential`) granted, and a key to connect answered with a `ck-secret-flow-connect-statement/v1` statement. | accepts |
| `binding-mismatch` | `binding.methods` names `POST`, which the grant row does not. | rejects |

The grant rows are held by the automation `daily-fetch` (install `install-A`,
version 7) on the computer `deadbeef100000000000000000000000`. The tests give
the reader that machine ID.

The recorded connect request names the key `connect-key` beside the provider
`anthropic`. Automations' connect requests use the provider as the key's name,
so the tests send `anthropic` and re-encode the recorded statement with that
name. The recorded statement is unsigned, so re-encoding it changes nothing
else. The tests use every other request and reply as recorded.
