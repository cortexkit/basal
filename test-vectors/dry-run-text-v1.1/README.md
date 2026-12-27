# Trial runs in plain words, v1.1

Real `dry_run_text` values of two approval cards. They supersede the files of the
same names in `dry-run-text`. The text now says "automation":

| File | Before | Now |
| --- | --- | --- |
| `board-hygiene.json` | `… because a flow that isn't approved yet doesn't read live data.` | `… because an automation that isn't approved yet doesn't read live data.` |
| `remind-at.json` | `End this flow instance, so it doesn't run again` | `End this automation instance, so it doesn't run again` |

`SHA256SUMS` covers this README and the JSON files. To check it:

```sh
(cd test-vectors/dry-run-text-v1.1 && shasum -a 256 -c SHA256SUMS)
```

Two tests compare fresh texts with these files byte for byte. With
`BASAL_WRITE_VECTORS=1` in front, the same commands write the files; write
`SHA256SUMS` anew after that:

```sh
cargo test --locked -p basal-module --test board_hygiene install_card_dry_run_text_matches_its_committed_fixture -- --exact
cargo test --locked -p basal-module --test flow_templates reminder_dry_run_text_matches_its_committed_fixture -- --exact
```
