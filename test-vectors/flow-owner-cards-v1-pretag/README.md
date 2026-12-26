# Messages to a Fonso about its automations, v1 pre-tag

After a Fonso moves to another computer, some of its automations can't run there
yet. Automations does what it can by itself and then tells the Fonso once which
ones still wait. A Fonso also hears what became of the approval card of an automation
that it wrote and installed itself. These messages go over the bus:

- subject `ck.account.event.basal.flow_owner_cards.v1`, called `flow.owner_cards`;
- header `Nats-Msg-Id`: the `notice_id` of the body.

They are sent only if Agent Coordination provides the capability
`flow-owner-cards/v1`.

| File | What it shows |
| --- | --- |
| `waiting-after-move.json` | Three automations that wait for different reasons: a file watch from the Catalog whose package isn't installed here, a card that the person hasn't answered, something missing on this computer. |
| `waiting-after-move-more.json` | 22 automations. The message names 20, and `more` counts the other two. They have no title of their own, so `title` is the id. |
| `approved.json` | The person approved the card, and the version runs now. |
| `declined.json` | The person declined the card. |
| `card-ended.json` | The card ended without an answer, and Automations doesn't ask again by itself. |
| `failing-repeats.json` | The existing notice `failing` on `flow_owner_notice.v1`, with the new member `repeats`. The automation runs again by itself. |
| `failing-used-up.json` | The same for an automation that doesn't run again by itself, such as a reminder. |
| `failing-refused-call.json` | A `failing` whose run ended because Service Connections refused one of its calls and the script didn't catch that. |

What a reader has to know:

- `notice_id` is `<agent id>:<id of the move>:<kind>`, and for `approved`, `declined`
  and `card_ended` `<agent id>:<install id of the card>:<kind>`. The part in the middle
  has no meaning of its own. An id that was seen before is the same message again.
  Nothing more follows about the same move or the same card.
- Whether a message wakes the Fonso is decided by its reader, by `kind`. `approved`,
  `declined` and `card_ended` don't wake: they ride along the next time the Fonso is
  awake, and end after a week.
- `approved`, `declined` and `card_ended` name exactly one automation, and `more` is 0.
  `approved` has the `reason` `paused` if the automation is switched off at that
  moment. `declined` has the `reason` `key_missing` if the person approved but the
  key wasn't granted. Otherwise these three have no `reason`.
- The body is canonical JSON (sorted members) of at most 4,096 bytes.
- `flows` has at most 20 automations, and fewer if they would make the body too large.
  `more` counts all that aren't named. A `title` has at most 80 characters.
- `reason` is one of `waits_for_card`, `waits_for_key`, `key_missing`, `declined`,
  `card_ended`, `not_ready`, `cant_run_here`, `settings_dont_fit`, `other_code`,
  `package_missing` and `paused`. More can be added.
- `package` is only in an automation with `package_missing` or `other_code`: the name
  in the Catalog of the package that has to be installed or updated on this
  computer. It is left out if the package isn't from the Catalog.
- `repeats` is only in `failing`, and only if the capability above is there. It is
  left out when Automations can't tell: if an automation that would run again is
  paused, removed or past its end, or if it starts on events only and isn't a
  template instance. `recovered`, `auto_disabled` and `undecided` stay as they are.
- `error_kind` can be `script:<module>.<code>`: a call to that module was refused with
  that code, and the script passed the refusal on. It doesn't depend on the
  capability and fits what `error_kind` always allowed.

The files hold the exact bytes of the bodies, without a newline at the end. All ids
and names are made up.

`pretag` in the name says that no release has this message yet, so the files may
still change. A script derived them from the description of the message before the
code could be built. **They have not yet been compared with a real run.** The tests
below do that byte for byte. To check the files from the repository root:

```sh
cargo test --locked -p basal-core --lib -- after_a_move twenty_automations became_of_its_card whether_the_flow_runs_again name_every_sample
```

With `BASAL_WRITE_VECTORS=1` in front, the same command writes these files anew.
Then write the checksums:

```sh
cd test-vectors/flow-owner-cards-v1-pretag && shasum -a 256 *.json > SHA256SUMS
```
