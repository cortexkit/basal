# Flow decision phone fixture vectors v1.6 (pretag)

These are the `consent.request` parameters that a consent provider gets when
Basal asks whether an agent may start an automation like one that the person removed.
The provider advertises `card-presence/v1` and `card-no-answer/v1`, and the
computer's time zone is `Europe/Madrid`. All names, paths and hashes are
synthetic, and each `dedup_key` is a placeholder. Basal can build and read these
cards but doesn't send them yet, and an approval doesn't start anything yet.
"Pretag" means that the samples aren't published under a release tag and can still
change.

The card is a `reenable` decision, like the card about an automation that ran too
often. Its `flow_decision.disabled_reason` is `removed_by_person`, and besides
`flow_id`, `version` and `decision` the body has exactly these fields:

| Field | Value |
| --- | --- |
| `disabled_reason` | `removed_by_person` |
| `disabled_at_ms` | When the new copy was held back, not when the person removed the earlier one |
| `agent_id` | The agent that the automation works for; the apps call it a Fonso |
| `template` | The template that the automation is a copy of; from the Catalog its name begins with `cortexkit--flow-` |
| `incarnation` | A number that tells the new copy from earlier ones that had the same flow id |
| `params` | All its settings, as an object of texts and whole numbers |
| `expires_at` | When it ends, in milliseconds since the Unix epoch, or `null` if it runs until someone stops it |
| `code_hash` | The hash of the approved code, in lowercase hex |

It has none of the fields `limit`, `window_ms` and `saturated_windows`. The option
ids are `reenable` and `keep`, as on the other card; the labels are "Resume" and
"Keep it off". `keep` is the default. Without an answer the automation stays off.

`facts` holds the kind of automation, every setting, the end and, last, the note
for the Fonso. The labels are the titles in the template's manifest. For a template
that Basal doesn't know, the first fact is `Template` with its id, and each label is
the setting's type and name, such as `Text setting: repo`. Basal limits a value to
24,576 bytes of UTF-8 and a card to 24 facts; the provider has no such limit. Nothing is cut: Basal doesn't send a card with a value that doesn't fit.
Characters that can't be seen, or that change the direction of the text, are
written as `\u{…}` with their code point.

| File | Card |
| --- | --- |
| `decision-resume-file-request.json` | A file watch that has an end |
| `decision-resume-file-changed-condition-request.json` | The same file watch with another condition and text |
| `decision-resume-git-long-note-request.json` | A Git watch without an end and with a note of 4,096 bytes |
| `decision-resume-github-request.json` | A watch on a pull request |

To check them from the repository root:

```sh
cargo test --locked -p basal-core --lib decisions::resume_tests::the_phone_fixture_vectors
```

With `BASAL_WRITE_VECTORS=1` in front, the same command writes the files and
SHA256SUMS anew. The cards about too many runs, lost permissions and unfinished
runs are unchanged from [v1.5](../flow-decision-phone-v1.5/README.md).
