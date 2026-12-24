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

These files are pinned under the `basal-flow-install-cards-v1.7` tag and are
never rewritten. Check them from the repository root with:

```sh
cargo test --locked -p basal-module --test install_card_vectors filed_install_requests_show_declared_model_spend -- --exact
```

Current cards omit `flow_install.token_usage`, so the test compares with that
member removed from these captures and checks `SHA256SUMS` against their
unchanged bytes. `model_cost_nanousd` and the `Model spend` fact stay unchanged.
