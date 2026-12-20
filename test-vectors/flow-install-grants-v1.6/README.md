# Automation install cards with signed grant rows

These samples pin `flow-install-grants/v1`: an automation install
(`flow_install`) card whose `secrets[]` entries carry the vault's prepared,
unsigned `fleet-grant/v1` record and its one-row `grant-payload/v2` payload as
`grant: {record_b64url, payload_b64url}`, approved by one device signature per
grant. Every file is recorded from the real Cingulate handler.

The grant records are **synthetic**. The vault's `secret.request_flow_approval`
replies don't carry grants yet, so the generator builds each record and payload
with `cingulate-grant`'s encoder in the shape the vault will send: issuer
`claustrum` on record and payload, decision `use`, one row held by the
automation `daily-fetch` (install `install-A`, version 7) on this computer
(`1000…0000`), issued at `1799999999000` and deliverable until `1800000600000`.
A later set will record the vault's real replies instead; v1.2 adds them, see
below.

The handler runs with its clock at `1800000000000`. The filer is a
`reserved:basal` route. Connected Devices (`callosum.computers_read`) is
answered by a stub that names this computer "Study computer" as `self` and a
paired computer "Travel computer". The signatures are real P-256 signatures by
fixed test keys over `signing_input(record, device signer)`; their public keys
are in `signer_public_keys_sec1_b64url`. They are not live grants.

| File | Contents |
|---|---|
| `one-key.json` | One API key. |
| `two-keys.json` | An API key and a site login. |
| `saved-key-and-connection.json` | A saved key (`credential` subject, sent only to `api.appstoreconnect.apple.com/v1`) and a connection. |
| `requester-reads.json` | `consent.get`, `consent.await` and `consent.answers` after an approval, each with `grant_containers`. |
| `approve-refusals.json` | Approvals with one signature missing, one extra and one malformed, each refused `elicitation_invalid_answer` while the card stays pending. |
| `old-reader.json` | A paired phone declaring `secret-use-approval` and `flow-install-entry-statements` but not `flow-install-grants`. |
| `filing-refusals.json` | A holder that isn't the card's `flow_identity`, another computer's `machine_id`, both `statement_b64url` and `grant` in one entry, duplicate grant ids, and Connected Devices unable to name this computer (`consent_unavailable`). |

The first three files hold one case each under `routes`, for the paired phone
(`paired-phone`), the paired desktop (`paired-desktop`) and the local Alfonso
desktop (`local-desktop`). Each route records the filing, `consent.get`,
`consent.list_pending` and `consent.watch_pending` with
`clientFeatures: ["secret-use-approval", "flow-install-grants"]`; the approval
with every signature in `grantSignatures`; the requester's `consent.get` with
one `grant_containers` entry per grant; and, on a fresh store, a decline that
carries no signature and reads no containers.

`old-reader.json` shows that list and watch omit the card, including its
removal after pruning (the replay from version 0 emits only the later plain
install card's removal), that get returns `elicitation_not_found`, and that even
a decline refuses `elicitation_flow_install_grants_required`.

## Changes since the `flow-install-grants-v1` tag

- In `saved-key-and-connection.json`, the saved key's grant row signs the
  `destination` that `cingulate-grant` 0.4.0 requires on an automation's
  credential (`agent_api_key`: `api.appstoreconnect.apple.com`, path prefix
  `/v1`, location `authorization_bearer`), and its card renders
  `subject.destination` and `subject.destination_line`. Its grant ID, row key
  and methods are unchanged; its payload digest and signatures are new.
- `SHA256SUMS` records the new vector and README digests.

## Changes since the `flow-install-grants-v1.1` tag

This is v1.2. It adds two files whose grant entries are the Credential Vault's
own bytes, not records built here. Both come from `flow-requests.json`,
recorded under provider tag `secret-fleet-readers-v1` and kept in
[`secret-fleet-readers-v1`](../secret-fleet-readers-v1/):

| File | Source case |
|---|---|
| `vault-declared.json` | `declared`: a fleet vault, asked by a reader that declares `flow-install-grants`, answers one saved key's request (`release-key` for `daily-fetch`, install `install-A`) with a prepared grant. |
| `vault-mixed-flow-and-connection-batch.json` | `mixed-flow-and-connection-batch`: one install (`weekly-report`, install `install-B`) asks for a saved key (`credential` `apikey:openai`), answered with a prepared grant, and for a new `anthropic` connection, answered with a connect statement. |

Each grant entry is the reply's `request_id` with its `grant.record_b64url` and
`grant.payload_b64url`, unchanged. The connection entry is that reply's
`request_id` and `statement_b64url`, unchanged. The replies' `binding` and
`deliver_until_ms` are not filed: a grant entry carries only `request_id` and
`grant`, and the record already carries its delivery deadline
(`1800086400000`), which the card serves as `expiresAtMs`.

The rest of each filing follows Automations' served flow install sample,
[`flow-secrets-request.json`](../basal-flow-install-cards-served-v1.2/flow-secrets-request.json),
with the automation's identity, binding, dedup key, facts, prompt, target
label, explanation and `manifest_json` rewritten for the automation the vault
requests name. The manifest's secrets are those requests' members other than
`flow` and `client_features`. The card's options are `approve` and `decline`.
Each file's `source` names the provider tag, file and case it was built from.

The vault's grant rows are held on computer
`deadbeef100000000000000000000000`, so for these two files Connected Devices
names that machine "Study computer" as `self`. Each file records the same
calls on the same three routes as the first three files, and the approval signs
each vault record with the same fixed test keys.
`vault-mixed-flow-and-connection-batch.json` also declares
`flow-install-entry-statements`, which a card with a statement entry next to a
grant entry requires. On the paired phone and paired desktop its approval adds
an `envelope_b64url` over the connect statement, made by the paired computer
`2000…0000`; the local desktop approves without one. The vault's own
`secret.approve` of that statement is a call to the vault, not to Approvals,
and is not replayed here.

- `SHA256SUMS` adds the two new files and the new README digest. Every other
  file is byte-identical to the `flow-install-grants-v1.1` tag.

## Changes since the `flow-install-grants-v1.2` tag

This is v1.3. It corrects the two vault-derived filings to match Automations'
real `flow.install` requests:

- `vault-declared.json` adds `Reaches the web: api.example.test (GET)` and
  `Uses secrets: release-key for api.example.test` between `Can change` and
  `Notifies`. Its prompt is `Install daily fetch?`: without a manifest title,
  Automations replaces the flow id's hyphens with spaces.
- In `vault-mixed-flow-and-connection-batch.json`, the Anthropic manifest
  secret has only `methods`, `provider` and `target`. The catalog's
  `connect_ref` and the provider connection's vault-request `name` are not
  Automations manifest members. The vault's grant and connect statement entries
  remain byte-identical.
- `SHA256SUMS` records the corrected vector and README digests. Every other
  file is byte-identical to the `flow-install-grants-v1.2` tag.

## Changes since the `flow-install-grants-v1.3` tag

This is v1.4. It corrects the mixed vault-derived filing's remaining differences
from Automations' real `flow.install` request:

- `vault-mixed-flow-and-connection-batch.json` adds `Reaches the web` with
  `api.anthropic.com (GET)` and `api.openai.com (GET)`, then `Uses secrets` with
  `anthropic provider for api.anthropic.com` and
  `fetch-key (credential apikey:openai) for api.openai.com`, between `Can change`
  and `Notifies`.
- Its prompt is `Install weekly report?`: without a manifest title, Automations
  replaces the flow id's hyphens with spaces.
- Both vault-derived filings now use the same manifest-derived capability and
  prompt rules. The vault's grant and connect statement entries remain
  byte-identical.
- `SHA256SUMS` records the corrected vector and README digests. Every other file
  is byte-identical to the `flow-install-grants-v1.3` tag.

## Changes since the flow-install-grants-v1.4 tag

Version `flow-install-grants-v1.5` added the fleet cards. The generator now
uses the vault's tagged `connect-flow-v2.1` `cases.json` for these cases:

| File | Vault source case |
|---|---|
| `fleet-connect-only.json` | `connection-item`: a new connection. |
| `fleet-bound-credential.json` | `fleet-bound-credential-v2-granted`: an already-bound credential. |
| `fleet-mixed-flow-and-connection-batch.json` | `mixed-flow-and-connection-batch`: a saved-key grant row alongside a new connection. |
| `vault-declared.json` | The saved-key grant from `mixed-flow-and-connection-batch`, filed without the connection statement. |
| `fleet-refusals.json` | The connection-only and mixed cases above, plus `home-v1-registered-key-granted` for the rejected home/fleet mix. |

The saved-key grant's subject is `kind: "credential"`, `id: "credential:<id>"`,
as the vault writes it. `secret` is for a flow's own named secret or for an
agent secret. `fleet-mixed-flow-and-connection-batch.json` supersedes
`vault-mixed-flow-and-connection-batch.json`: a grant row beside a v1 home
statement is not a shape the vault files. The old file remains in the v1.4 tag.

The three fleet cards record filing, operator list, get and watch, Allow and
Decline, and the requester's read for the local Desktop, paired Desktop and
paired phone. Readers opt in with `flow-install-fleet-statements` alongside
their existing features. There is no envelope on any card answer, but Allow
still signs each grant row. The device grants a connection or bound credential
by calling `secret.approve` directly on the vault before allowing the card. A
paired phone or Desktop signs that vault call with its consent key; the trusted
local Desktop uses the vault's unsigned confirmation path (see the vault's
`trusted-desktop-unsigned-granted` case). The vault decides whether to grant;
the calls to it are not replayed here.

`fleet-refusals.json` shows that an envelope on any route is refused with
`invalid_params`, missing grant signatures with `elicitation_invalid_answer`,
and a filing that mixes home statements with fleet statements or grant rows
with `elicitation_invalid_request`. An older
reader's list and watch omit the card, get returns `elicitation_not_found`, and
answer refuses `elicitation_flow_install_fleet_statements_required`.
`SHA256SUMS` records the four additions, the re-recorded `vault-declared.json`,
the removal and the new README digest. All other vectors are byte-identical.

## Changes since the flow-install-grants-v1.5 tag

To be tagged `flow-install-grants-v1.6`. The generator reads the vault's
tagged `connect-flow-v2.1` inputs. A statement's `member_id`
(`fed-computer:0000000000000000000000000000000a`) and a grant row's
`holder.machine_id` (`0000000000000000000000000000000b`) are distinct by
design: one is the federation member and the other is the Connected Devices
machine ID for the same computer.

- `vault-declared.json` and `fleet-mixed-flow-and-connection-batch.json`
  carry the new grant record and payload bytes, rendered holder machine ID,
  signatures and requester containers. The mixed card's connection statement
  is unchanged.
- `fleet-connect-only.json` and `fleet-bound-credential.json` only change
  `source.provider_snapshot`. `fleet-refusals.json` carries the new grant
  bytes in the rejected filings; the refusal codes and messages are unchanged.

Regenerate with:

```sh
cargo run -p cingulate-vectors --example generate_flow_install_grants_vectors --locked
```

Pass `-- --check` to compare the handler's output, the file list and
`SHA256SUMS` without rewriting any files.
