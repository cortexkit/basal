# Flow decision phone fixture vectors v1.1

These `consent.request` parameters use the same engine-generated decision
records as [v1](../flow-decision-phone-v1/README.md), but with the presence
requirement set on the records as when the selected Cingulate provider
advertises `card-presence/v1`. Each request gains only `require_presence: true`.
The v1 corpus remains pinned for older catalogs.

Regenerate from the repository root with:

```sh
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --test decisions the_phone_fixture_vectors_with_presence_use_the_same_engine_card_builders -- --exact
```

Omit `BASAL_WRITE_VECTORS` to compare the generated requests and SHA256SUMS with
this corpus.
