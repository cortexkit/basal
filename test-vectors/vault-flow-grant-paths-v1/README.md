# Paths in named key approvals

Credential Vault 0.6.0 and 0.7.0 recorded these `secret.request_flow_approval`
replies in isolated stores with synthetic identities and no live keys. Each
file covers the same five requests for keys shared across computers. `saved` describes the
stored key rule. `target` is what the automation asked for.

`all` and `exact` describe the same paths on both sides. The vault uses an
empty prefix for the whole site; the automation writes `/`. In `child` and
`narrow` the grant covers more than the automation requested. In `sibling`
the vault itself refuses the request. The test `recorded_vault_path_rules`
checks these decisions and that the accepted grants are carried unchanged.
