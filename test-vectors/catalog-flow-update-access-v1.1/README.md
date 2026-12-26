# Catalog flow update access v1.1

These are complete replies from the real `catalog_consumer.check` handler with
`"review": "compact/v2"`. The recorder installs version `1.0.0` of each
synthetic `@example/…` flow through the catalog-generation fixture and asks
the handler to review version `2.0.0`. No flow runs, and the fixtures use no
real agent, credential value, web service or filesystem data.

Compared with v1 (tag `catalog-flow-update-access-v1`), the shipment reminder
uses the same event wording in its Runs row and compact review. The exact v1
files from before their removal are in commit
`74759ba8860ad6a45f8046a81f86c3b00791dca5`.

Read `card_facts[package].update` for `wider`, `growth` and `clears_values`.
The separate `flows[].flow.update` value is the compact view's rendered diff,
not the structured grant comparison.

| Reply | What changed | Growth kinds |
| --- | --- | --- |
| `ops.json` | Ticket triage adds a tool and delegation, widens its audience and enables spending. A retained tool is advertised as a query for v1 and a model-backed mutation for v2. | `op_added`, `op_mutate`, `op_model_spend` (tool and `model_cost_usd` items), `delegate_added`, `audience_wider` |
| `sinks.json` | Queue alerts can wake a recipient, break through quiet hours and post to a room with a mention. | `sink_added`, `digest_louder`, `break_through`, `room_mentions_added` |
| `facts-claims.json` | Case board adds a status target, raises its target limit, reads case facts and text, claims cases and permits a provider to see private content. | `target_added`, `max_targets_higher`, `facts_added`, `facts_target_added`, `facts_text`, `claims_added`, `private_provider_added` |
| `roots.json` | Export index reads a new folder, widens a read root to its parent and gains write access to the previously readable daily folder. | `root_added`, `root_wider`, `root_write` |
| `web-keys.json` | Inventory sync adds an archive host and provider grant; it also adds `POST` to the existing host and its provider grant. | `web_host_added`, `web_method_added`, `secret_added`, `secret_changed` |
| `spend-events-templates.json` | Ticket summaries raises its spending ceiling (`per_run`, `usd`, `window`); shipment reminder adds an event publisher and changes both `params` and `template`. | `spend_cap_higher`, `event_trigger_added`, `template_changed` |
| `clearing.json` | Stock counter only changes its `state_epoch` to discard saved values. | None: `wider: false`, `growth: []`, `clears_values: true` |

The 26 reachable kinds are all recorded. The other two, `notice_sink_added`
and `notice_louder`, cannot occur in a catalog reply: catalog intake refuses
any notice sink with the manifest error code `notice_grant_invalid`. The
catalog handler returns its message as a `manifest` refusal without a separate
code field. `notice-refused.json` records that reply for a proposed v2;
requests with either `info` or `attention` produce the same reply. Regular
per-instance flow installs can use notice sinks, but do not return
`card_facts.update`.

## Provenance and verification

Recorder: `catalog_flow_update_access_recordings` in
`crates/basal-module/src/catalog_flow_update_access_tests.rs`. The test
compares fresh replies byte-for-byte, verifies checksums, and checks that
every kind emitted by `grant_growth.rs` is recorded or refused as stated above.
On Windows it verifies the committed roots sample without creating folders in
the Windows profile. Regenerate on Linux with the catalog flow view recorder:

```sh
cargo test --locked -p basal-module --lib catalog_flow_update_access_recordings
BASAL_RECORD_CATALOG_FLOW_VIEW_VECTORS=target/scratch/catalog-flow-update-access-v1.1 \
  cargo test --locked -p basal-module --lib catalog_flow_update_access_recordings
```

After reviewing and copying the recorded JSON files here, regenerate and
check the manifest:

```sh
cd test-vectors/catalog-flow-update-access-v1.1
shasum -a 256 README.md *.json > SHA256SUMS
shasum -a 256 -c SHA256SUMS
```
