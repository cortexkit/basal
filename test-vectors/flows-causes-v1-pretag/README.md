# Operator Flows causes

These are synthetic Basal dispatcher and watch replies. The flow, package,
module and run IDs are fixtures, not a person's data. Each cause is checked
against `crates/basal-module/causes-basal.json` using the published causes crate.

| File | Replies |
| --- | --- |
| `phone.json` | Cause-bearing replies for the original [phone reads and actions](../flows-phone-v1/), keyed by their original file names. |
| `phone-moved.json` | Cause-bearing replies for the [moved-flow overview](../flows-phone-v1-moved/); ordinary expiry is unchanged. |
| `phone-card.json` | Details for a first approval after its card was filed. |
| `phone-extra.json` | The 12 changed cases: additional run and disable states, move and archive refusals, unavailable reads, and errors before or after a change. Keys identify the fixture scenarios. |
| `phone-extra-legacy.json` | The original replies for those 12 cases plus `details-success`, the 13th case and unchanged control. |
| `phone-undo-reminder.json`, `phone-undo-automation.json` | Overview of removed flows and details for a one-time copy that Undo of a restore ended instead of running it again. `over_reason` is the English sentence for the cause. |
| `phone-residence.json` | Overview, details, and the flow list after a return without data. Includes holds for another computer or an archive, and a copy that was already paused by a person. A computer ID is never displayed. |
| `catalog-keys.json`, `catalog-connect.json` | Full exchanges from the [key-wait](../flows-phone-v1-key-wait-pretag/) and [connect-needed](../flows-phone-v1-connect-needed-pretag/) fixtures; only first installs add causes. |
| `watch.json` | A failed-run changes frame, its resulting snapshot, and a terminal read error. Apply the frame to the [starting snapshot](../flows-overview-watch-v2/snapshot.json). |

For compatibility checks, remove only `causes` on each flow row and on its
`disabled` and `last_run` objects, on each `runs[]` row in details, or inside
an error's `detail`. An otherwise empty detail introduced solely for causes
is absent in the old reply. No other fields are normalized for these checks.
Watch digests describe the full new overview, including causes. The tagged
samples and their checksums have not changed.
