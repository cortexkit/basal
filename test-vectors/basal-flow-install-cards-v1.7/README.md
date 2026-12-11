# Basal flow install cards v1.7

These captures use the same outbound `consent.request` format as
[v1](../basal-flow-install-cards-v1/README.md) and
[v1.1](../basal-flow-install-cards-v1.1/README.md). Their manifests declare a
$0.05 per-run model cap and a separate $1.00 rolling daily cap. Only the
per-run cap appears in the `Model spend` fact. The `flow_install` object also
carries `model_cost_nanousd`, the per-run cap in nanodollars rounded up. `model-spend-with-presence.json`
also asks Cingulate to verify the person's presence when they approve the card,
for example with Face ID or a system password. `model-spend.json` uses a catalog
that does not advertise that capability.

Regenerate these captures and `SHA256SUMS` from the repository root:

```sh
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --test install_card_vectors filed_install_requests_show_declared_model_spend -- --exact
```

Omit `BASAL_WRITE_VECTORS=1` to check the captured bytes and hashes.
