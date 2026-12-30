# The re-enable card says "automation"

`decision-reenable-request.json` is the request of the same name in
[v1.5](../flow-decision-phone-v1.5/README.md) with one label changed:

| Where | Before | Now |
| --- | --- | --- |
| Option `reenable` | `Re-enable the flow` | `Re-enable the automation` |

The option's id, the default, `flow_decision` and every other member are unchanged.
A card that Basal made before this change keeps the earlier label, also when it is
filed again. So a reader has to accept both.

This set supplements v1.5, whose other three requests stay valid, and
[v1.6](../flow-decision-phone-v1.6-pretag/README.md), whose cards have options of
their own.

`SHA256SUMS` covers this README and the request. The test compares both byte for
byte. With `BASAL_WRITE_VECTORS=1` in front, the same command writes the request
and `SHA256SUMS`:

```sh
cargo test --locked -p basal-module --test decisions the_phone_fixture_vectors_with_local_times_use_the_same_engine_card_builders -- --exact
```
