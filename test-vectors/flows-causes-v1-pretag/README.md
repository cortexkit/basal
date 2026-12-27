# Operator Flows causes (pretag)

These are synthetic Basal dispatcher and watch replies. The flow, package,
module and run IDs are fixtures, not a person's data. Each cause is checked
against `crates/basal-module/causes-basal.json` using the published causes crate.

| File | Replies |
| --- | --- |
| `phone.json` | Cause-bearing replies for the original [phone reads and actions](../flows-phone-v1/), keyed by their original file names. |
| `phone-moved.json` | Cause-bearing replies for the [moved-flow overview](../flows-phone-v1-moved/); ordinary expiry is unchanged. |
| `phone-card.json` | Details for a first approval after its card was filed. |
| `phone-extra.json` | Additional run and disable states, move and archive refusals, unavailable reads, and errors before or after a change. Keys identify the fixture scenarios. |
| `phone-extra-legacy.json` | The same additional scenarios captured before causes were added, for whole-answer comparison. |
| `catalog-keys.json`, `catalog-connect.json` | Full exchanges from the [key-wait](../flows-phone-v1-key-wait-pretag/) and [connect-needed](../flows-phone-v1-connect-needed-pretag/) fixtures; only first installs add causes. |
| `watch.json` | A snapshot, a changes frame for a failed run, and the watch's terminal error when the read fails. |

For compatibility checks, remove only `causes` on each flow row and on its
`disabled` and `last_run` objects, on each `runs[]` row in details, or inside
an error's `detail`. An otherwise empty detail introduced solely for causes
is absent in the old reply. No other fields are normalized for these checks.
Watch digests describe the full new overview, including causes. The tagged
samples and their checksums have not changed.
