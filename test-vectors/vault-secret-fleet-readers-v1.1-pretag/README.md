# Vault fleet secret permissions reader samples, v1.1 pre-tag

The JSON files and `SHA256SUMS` are copied byte for byte from the Credential
Vault's pre-tag recordings. The SHA-256 of `SHA256SUMS` is
`87a527bae0521610329b343ace96e218f419e1ab38b03923db4d9277e91d149d`.

Automations replays `flow-requests.json` with the recording rig's daemon
machine id `deadbeef200000000000000000000000`, distinct from the suffix of
the vault member `fed-computer:deadbeef100000000000000000000000`. This file has
two fleet cases (`declared` and `undeclared-refused`) and two forwarded cases
(`connection-item` and `member-present`). The other JSON files are the
Vault's approval, answer, removal and switch recordings for other readers.

The [tagged v1 pin](../vault-secret-fleet-readers-v1/) is unchanged. Its
`declared` and `mixed-flow-and-connection-batch` flow replies are the
historical sources of the `vault-declared.json` and
`vault-mixed-flow-and-connection-batch.json` Approvals filings introduced in
`flow-install-grants-v1.2`.
