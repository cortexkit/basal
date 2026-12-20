# Flow phone reads: fleet key confirmation

These are real `flow.overview` and `flow.details` replies. The catalog overview
samples use `agent_id` to show flows for one agent.
A first-use catalog copy has no stored flow: overview marks the row `projected`
after approval while waiting for keys, and after a key decline. Its `flow.details`
still returns `not_found`. An update keeps the prior version serving; the waiting
marker is inside `update_pending` and a decline reason appears on the serving row.
A revoked legacy module-managed copy still has `managed_by` and
`state: "pending_approval"` but has no `projected` marker.

Regenerate from the catalog phone integration test on Linux:

```sh
export BASAL_RECORD_KEY_WAIT_PHONE_VECTORS="$PWD/test-vectors/flows-phone-v1-key-wait-pretag"
cargo test -p basal-module --test phone_flows --locked managed_by_revoked_legacy_copies_are_stored_not_projected
cargo test -p basal-module --lib --locked catalog_fleet_key_wait_phone_vectors
```
