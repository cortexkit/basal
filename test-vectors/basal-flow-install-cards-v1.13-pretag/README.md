# Basal install card of a flow that came with a move, v1.13 pre-tag

When a Fonso moves to another computer, the flows that it wrote need an approval
there. Basal asks for it by itself. This set records that card. It differs from
the card of an install by the Fonso (`agent.json` in
[v1.10](../basal-flow-install-cards-v1.10/README.md)) in two places:

- `flow_install.author` is `{"agent_id":"<agent id>"}`, without `scope`. No
  request led to this card, so there is no route and no scope to name. As on the
  other cards, `agent_id` serves only to place the card and to show the Fonso's
  name and picture. It decides nothing: approval binds to the exact code and
  version.
- One fact, right after `Flow` and `Version`, says where the flow comes from:

  ```json
  {"label":"Came with a move","value":"This automation ran on another computer. Approving it lets it run here too."}
  ```

  The `Author` fact is the Fonso's name without `(verified)`. If the Fonso itself
  installs the version again before anybody was asked, the card has this fact
  too, with the author as in v1.10.

| File | Card |
| --- | --- |
| `moved.json` | Version 1 of a flow that was approved on another computer and came here with its Fonso. |

This is a pre-tag set: a tagged one may still change it. `moved.json` was derived
by a script from the v1.10 sample before the code could be built, and not yet
compared with a real card. The test below does that byte for byte.

The file holds one outbound `cingulate` call as `provider`, `method` and
`params`. All ids and names are synthetic. To check it from the repository root:

```sh
cargo test --locked -p basal-module --test install_card_vectors filed_install_request_of_a_moved_flow_names_its_agent_without_a_scope -- --exact
```

With `BASAL_WRITE_VECTORS=1` in front, the same command writes `moved.json` and
`SHA256SUMS` anew.
