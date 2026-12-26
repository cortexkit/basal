# Basal install cards that name Fonsos and say for whom a flow works, v1.14

These cards replace the older wording of an ordinary flow's install card,
whoever installed the flow. Only text for people changed. Ids, the manifest, the
code hash, the binding and the options are as in
[v1.10](../basal-flow-install-cards-v1.10/README.md) and
[v1.13](../basal-flow-install-cards-v1.13/README.md).

- A Fonso that the manifest lists by id is shown by its registered name. If two
  Fonsos could be mistaken for each other, the id follows the name, as in
  `Alba (ag_1)`. A Fonso without a registered name, or whose name can't be read,
  is shown by its id.
- The fact `Audience` is now `Works for`. Its value is the Fonso, `Every Fonso in
  the workspace <name>` or `Every Fonso in every workspace`. A workspace whose
  name can't be read is shown by its id, and the fact `Workspace name` then says
  `couldn't be read`.
- `Acts for at most` is left out if the flow works for a single Fonso.
- `Can act as each Fonso in the audience for` is now `Can act for each of these
  Fonsos with`.

The cards of catalog copies, packages and templates, and catalog reviews, keep
their wording. A card that was filed before keeps the text it was filed with.

| File | Card |
| --- | --- |
| `works-for-agent.json` | A flow that a Fonso wrote and that works for that Fonso. It may mention another Fonso in a room. |
| `works-for-workspace.json` | A flow that a Fonso wrote and that works for a workspace. |
| `works-for-everyone.json` | A flow that a Fonso wrote and that works for every Fonso. |
| `operator-recipient.json` | A flow that the operator installed and that sends its digests to a Fonso. |
| `moved.json` | The flow of `works-for-agent.json` under another id, after its Fonso moved here from another computer. |

Each file holds one outbound `cingulate` call as `provider`, `method` and
`params`, captured after a real `flow.install`, or after a real move for
`moved.json`. All ids and names are synthetic. To check them from the
repository root:

```sh
cargo test --locked -p basal-module --test install_card_vectors filed_install_requests_say_for_whom_a_flow_works_and_name_its_recipients -- --exact
```

With `BASAL_WRITE_VECTORS=1` in front, the same command writes the files and
`SHA256SUMS` anew.
