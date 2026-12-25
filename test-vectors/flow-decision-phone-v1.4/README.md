# Flow decision phone fixture vectors v1.4

These `consent.request` parameters use the same engine-generated decision
records as [v1.3](../flow-decision-phone-v1.3/README.md), filed when Cingulate
advertises both `card-presence/v1` and `card-no-answer/v1`. The one difference
from v1.3 is that the reconcile request also carries a `no_answer` line. It
says that the run ends after a day without an answer, and that the interrupted
step isn't repeated. The re-enable and grant-loss requests are unchanged. The
older corpora remain pinned.

Regenerate from the repository root with:

```sh
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --test decisions the_phone_fixture_vectors_with_a_reconcile_no_answer_use_the_same_engine_card_builders -- --exact
```

Omit `BASAL_WRITE_VECTORS` to compare the generated requests and SHA256SUMS with
this corpus.
