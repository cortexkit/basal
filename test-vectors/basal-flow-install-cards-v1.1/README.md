# Basal flow install cards v1.1

These are the outbound requests from [v1](../basal-flow-install-cards-v1/README.md)
with a cached daemon catalog that advertises `card-presence/v1` for `cingulate`.
Each request gains `params.require_presence: true` except `flow-secrets.json`,
which is unchanged: the approval of its vault statements already requires the
person's check. The v1 corpus remains pinned for older catalogs.

These files are pinned under the `basal-flow-install-cards-v1.1` tag and are
never rewritten. Check them from the repository root with:

```sh
cargo test --locked -p basal-module --test install_card_vectors filed_install_requests_ask_for_presence_except_with_vault_statements -- --exact
```

The test compares current-renderer requests with these files after removing
`flow_install.token_usage` (and `author.agent_id` on agent cards, which these
captures predate) and verifies all recorded checksums against the unchanged
files. `flow-secrets.json` is checksum-only and its text does not include the
structured built-in grant rows; it is checked only against `SHA256SUMS`. Its
current-renderer replacement is `secret.json` in
[`basal-flow-install-cards-v1.8`](../basal-flow-install-cards-v1.8/README.md).
