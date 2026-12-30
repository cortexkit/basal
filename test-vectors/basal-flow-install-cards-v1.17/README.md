# Approval cards that show their reasons openly

These are the [six v1.16 cases](../basal-flow-install-cards-v1.16/README.md). Three
of them changed: `removed.json`, `moved.json` and `works-for-workspace.json` have
their reason in the card's top-level `warnings`, which the apps show openly below the question, and no longer
in `facts`, which an app may fold.

`warnings` holds at most four lines of plain text of at most 300 bytes each. These
come first, in this order, followed by the warnings about the automation itself:

- `Why you're asked: …` names what the approval settings didn't allow.
- `You removed this automation. Approving it lets it run again.`
- `This automation ran on another computer. Approving it lets it run here too.`
- A line that private text could leave the computer, and one about a folder that
  the operating system of this computer protects.

`flow_install.warnings` is another list and unchanged. Cards that were filed
before this change keep their facts, and Basal sends such a card again as it was,
so a reader has to accept both.

`SHA256SUMS` covers the six JSON files. The test compares all of them byte for
byte. With `BASAL_WRITE_VECTORS=1` in front, the same command writes them and
`SHA256SUMS`:

```sh
cargo test --locked -p basal-module --test install_card_vectors filed_install_requests_say_for_whom_a_flow_works_and_name_its_recipients -- --exact
```
