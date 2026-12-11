# Flow decision phone fixture vectors v1.3

These `consent.request` parameters use the same engine-generated decision
records as [v1.2](../flow-decision-phone-v1.2/README.md), filed when Cingulate
advertises both `card-presence/v1` and `card-no-answer/v1`. The prompts are
short plain-language paragraphs. They name modules by the daemon catalog's
display name, keep the provider's tool name in parentheses for a reconcile
call, and describe the re-enable limit without internal window terminology.
The grant-loss `no_answer` line names Automations and remains separate from the
prompt. The older corpora remain pinned.

Regenerate from the repository root with:

```sh
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --test decisions the_phone_fixture_vectors_with_plain_language_use_the_same_engine_card_builders -- --exact
```

Omit `BASAL_WRITE_VECTORS` to compare the generated requests and SHA256SUMS with
this corpus.
