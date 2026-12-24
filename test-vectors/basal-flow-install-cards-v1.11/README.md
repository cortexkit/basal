# Basal install card of a removed flow v1.11

This set records the card for a flow that the person removed and that an agent
installs again. No install setting approves such a version, so Basal always
files a card. Since v1.11 that card says so in one fact, right after `Flow` and
`Version`:

```json
{"label":"Removed before","value":"You removed this automation. Approving it lets it run again."}
```

| File | Card |
| --- | --- |
| `removed.json` | Version 2 of a flow that the operator removed after approving version 1. |

Nothing else on the card differs from the card of any other new version. The
fact is missing when the flow was never removed, when its removal was already
undone by an approval, and on cards filed before the removal: Basal sends such a
card again unchanged. The fact only informs the person; approval binds to the
exact code and version as before.

The earlier sets remain unchanged, including
[v1.10](../basal-flow-install-cards-v1.10/README.md), which records the authors.

The file holds one outbound `cingulate` call as `provider`, `method` and
`params`, captured after a real `flow.install`. All ids and names are
synthetic. To regenerate the file and `SHA256SUMS` from the repository root:

```sh
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --test install_card_vectors filed_install_request_of_a_removed_flow_says_so -- --exact
```

Run the same command without `BASAL_WRITE_VECTORS` to check every file byte for
byte and verify `SHA256SUMS`.
