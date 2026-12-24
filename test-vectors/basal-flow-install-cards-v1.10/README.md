# Basal install card authors v1.10

This set records `flow_install.author` for each kind of author. Since v1.10 the
card of a verified agent also names the agent by its id, so that an app can
place the card in that agent's chat and show the agent's name and picture.

| File | Author on the card |
| --- | --- |
| `agent.json` | `{"scope":"<reference>","agent_id":"<agent id>"}`: an agent whose scope and id the daemon stamped on its route. |
| `operator.json` | `{"operator":true}`: the operator. |
| `local.json` | `{"local":true}`: a local caller that nobody verified. |

`agent_id` serves only to place and name the card. It decides nothing: approval
binds to the exact code and version. Treat it as an opaque string. It can be
missing beside `scope`: cards filed by earlier versions don't have it, and Basal
sends such a card again without it.

The earlier sets remain unchanged. The agent cards in
[v1](../basal-flow-install-cards-v1/README.md),
[v1.1](../basal-flow-install-cards-v1.1/README.md) and
[v1.8](../basal-flow-install-cards-v1.8/README.md) were captured without
`agent_id`; their tests check that nothing else on those cards changed. The
package cards in [v1.9](../basal-flow-install-cards-v1.9/README.md) have no author.

Each file holds one outbound `cingulate` call as `provider`, `method` and
`params`, captured after a real `flow.install`. All ids and names are
synthetic. To regenerate the files and `SHA256SUMS` from the repository root:

```sh
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --test install_card_vectors filed_install_requests_name_a_verified_agent_by_id -- --exact
```

Run the same command without `BASAL_WRITE_VECTORS` to check every file byte for
byte and verify `SHA256SUMS`.
