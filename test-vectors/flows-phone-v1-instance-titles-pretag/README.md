# Flows read samples: Reminder and watch titles

These are bare replies to the Flows handlers for synthetic instances. Two
reminders with the same due time have different titles. A GitHub issue watch
names its repository and number, not its note. A watch with an unusable
repository name keeps its manifest title.

- `overview-instance-titles.json`: all four instances.
- `details-reminder.json`: one reminder with its structured name, original
  parameters, and schedule. The schedule time does not appear in the name parts.
- `display-reminder.json`: the title-only reply for that reminder.

`installed_instance_titles_agree_across_flow_readers` compares these files and
`SHA256SUMS` with the live handler replies. To record them:

```sh
BASAL_RECORD_INSTANCE_TITLE_VECTORS="$PWD/test-vectors/flows-phone-v1-instance-titles-pretag" \
  cargo test -p basal-module --test instance_titles installed_instance_titles_agree_across_flow_readers
```
