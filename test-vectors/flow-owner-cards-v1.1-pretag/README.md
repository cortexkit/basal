# Flow owner card sample: concise watch title

`waiting-after-move.json` is the canonical `flow_owner_cards` body for a
synthetic owner. The moved watch is named by its filename, not by its path or
condition. The rest of the message is unchanged. The earlier form remains in
the [v1 samples](../flow-owner-cards-v1-pretag/waiting-after-move.json).

`one_message_says_why_each_automation_still_waits_after_a_move` checks the
published body. To record the sample:

```sh
BASAL_RECORD_OWNER_TITLE_VECTORS="$PWD/test-vectors/flow-owner-cards-v1.1-pretag" \
  cargo test -p basal-core --lib one_message_says_why_each_automation_still_waits_after_a_move
```
