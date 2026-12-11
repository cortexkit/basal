# Basal flow install cards v1.1

These are the outbound requests from [v1](../basal-flow-install-cards-v1/README.md)
with a cached daemon catalog that advertises `card-presence/v1` for `cingulate`.
Each request gains `params.require_presence: true` except `flow-secrets.json`,
which is unchanged: the approval of its vault statements already requires the
person's check. The v1 corpus remains pinned for older catalogs.

Regenerate the current-renderer captures from the repository root with:

```sh
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --test install_card_vectors filed_install_requests_ask_for_presence_except_with_vault_statements -- --exact
```

Omit `BASAL_WRITE_VECTORS` to compare the current-renderer requests and all
checksums with this corpus. `flow-secrets.json` is checksum-only and its text
does not include the structured built-in grant rows. Regeneration leaves it
unchanged and checks it only against `SHA256SUMS`; the current renderer's
replacement is `secret.json` in
[`basal-flow-install-cards-v1.8`](../basal-flow-install-cards-v1.8/README.md).
