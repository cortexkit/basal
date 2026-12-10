# Flow decision phone fixture vectors v1.2

These `consent.request` parameters use the same engine-generated decision
records as [v1.1](../flow-decision-phone-v1.1/README.md), filed when Cingulate
advertises both `card-presence/v1` and `card-no-answer/v1`. Only the grant-loss
request gains `no_answer`: on expiry, Basal keeps checking rather than applying
the default option, “Keep disabled”. The reconcile and reenable requests are
byte-identical to v1.1 because their default options already describe what
happens when no one answers. The older corpora remain pinned.

Regenerate from the repository root with:

```sh
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --test decisions the_phone_fixture_vectors_with_no_answer_use_the_same_engine_card_builders -- --exact
```

Omit `BASAL_WRITE_VECTORS` to compare the generated requests and SHA256SUMS with
this corpus.
