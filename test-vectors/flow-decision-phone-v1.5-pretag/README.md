# Flow decision phone fixture vectors v1.5 pre-tag

These `consent.request` parameters use the same engine-generated decision
records as [v1.4](../flow-decision-phone-v1.4/README.md), filed when Cingulate
advertises both `card-presence/v1` and `card-no-answer/v1`. They differ from
v1.4 in two ways:

- The texts show times in the time zone of the computer that runs Automations,
  here `Europe/Madrid`, with the zone's short name, or its offset if it has none:
  `2026-05-01 02:00 CEST`. Without a known zone they stay in UTC and say `UTC`.
  This applies to `prompt`, to `facts` and to a time in the automation's name. The
  times in `flow_decision` are still milliseconds since the Unix epoch.
- The `no_answer` line of a reconcile request says that the next run may do the
  same step again. For something that comes only once, such as a reminder, it
  says only that the run ends. The line also holds when the person chooses
  "Leave it unresolved".

| File | Card |
| --- | --- |
| `decision-reconcile-request.json` | A run that the automation's next run follows |
| `decision-reconcile-once-request.json` | A run of something that comes only once |
| `decision-reenable-request.json` | An automation that was stopped because it ran too often |
| `decision-grant-lost-request.json` | An automation that lost a permission |

This is a pre-tag set: a tagged one may still change it. The files were derived
by a script from the v1.4 samples before the code could be built, and not yet
compared with real cards. The test below does that byte for byte. The older
corpora remain pinned.

To check them from the repository root:

```sh
cargo test --locked -p basal-module --test decisions the_phone_fixture_vectors_with_local_times_use_the_same_engine_card_builders -- --exact
```

With `BASAL_WRITE_VECTORS=1` in front, the same command writes the files and
SHA256SUMS anew.
