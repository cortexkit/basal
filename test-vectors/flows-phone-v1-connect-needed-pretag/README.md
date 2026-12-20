# Flows read samples: Add key targets

These exchanges use synthetic IDs and vault replies. The overview samples use
`agent_id` to show flows for one agent; the unfiltered read and overview watch
use the same row fields. A projected first install carries `connect_needed` on
the row; a serving flow carries it inside `update_pending` and continues to show
its serving version. `flow.details` still returns `not_found` for a projected
first install.

- `overview-first-waiting.json`: one approved but unbound connection on a first install.
- `overview-update-waiting.json` and `details-update-waiting.json`: a serving
  flow's update waits on a connection and a saved-key grant. Only the connection
  appears in `connect_needed`.
- `overview-two-connections-one-granted.json`: two named connections share a
  provider; after one becomes granted, only the other is listed.
- `overview-bound-unavailable.json`: the connection is still pending, but is
  already bound and cannot accept a new key through this request.
- `overview-granted-mid-wait.json`: the connection becomes granted; the pending
  saved-key grant keeps the update waiting, without an Add button.
- `overview-deadline.json`: the wait ended at the deadline, so the serving row
  has `install_decline_reason` and no Add button.
- `overview-replacement-attempt.json`: only the new attempt's connection appears.

A request still awaiting device approval has a vault `request_id` and is not
listed. An absent or empty `connect_needed` means there is no Add button. The
action is local to the computer that filed the request.

The `catalog_fleet_connect_needed_phone_vectors` test checks the exact install
IDs before substituting stable synthetic IDs in the recorded exchanges. It also
checks the exchange files and `SHA256SUMS` byte for byte. To record them:

```sh
BASAL_RECORD_CONNECT_NEEDED_PHONE_VECTORS="$PWD/test-vectors/flows-phone-v1-connect-needed-pretag" \
  cargo test --locked -p basal-module --lib catalog_fleet_connect_needed_phone_vectors
```
