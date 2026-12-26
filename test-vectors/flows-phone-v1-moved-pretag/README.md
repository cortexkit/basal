# Flows read samples: moved flows and copies whose time is up

Each file holds the bare result of one `flow.overview`. The rows of
`flow.overview_watch` and `flow.details` have the same members. No member is new;
only these values are.

| File | Request | What it shows |
| --- | --- | --- |
| `overview-moved.json` | `{}` | Three flows that came with their Fonso from another computer and don't run here yet. |
| `overview-expired.json` | `{"include_removed":true}` | A copy of a template that ended because its time was up. |

What a reader has to know:

- `disabled.by` is `move` for a flow that a move of its Fonso stopped. Releases
  after `flows-phone-v1.13` and before this one said `owner` there.
- `disabled.reason` is the code `moved_pending_approval` while such a flow waits for
  the person's answer to its card, or for a key after it. For any other reason it is
  a sentence that says why the flow doesn't run and what helps. `flow.list` has the
  sentence in every case.
- A copy whose time is up has the state `removed`, like one that ended by itself.
  It isn't among the live rows. `removed_count` counts it, and the removed pages
  show it, ordered by the time of its end. While a run of it is under way or waits
  for an answer, it stays among the live rows. If it is started again, it is live
  again.

`pretag` in the name says that no release has these values yet, so the files may
still change. A script derived them from the existing samples and the description
above before the code could be built. **They have not yet been compared with a real
run.** The test does that byte for byte:

```sh
cargo test --locked -p basal-module --test phone_flows phone_moved_and_expired_vectors_match_real_dispatch
```

With `BASAL_WRITE_VECTORS=1` in front, the same command writes the files and their
checksums anew.
