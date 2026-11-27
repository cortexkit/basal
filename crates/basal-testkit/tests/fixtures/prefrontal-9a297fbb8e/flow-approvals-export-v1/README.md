# Flow approvals export v1

`flow.approvals_export` is the read-only, Basal-only management operation used
for the one-time import of prefrontal's flow approval authority. These samples
are produced by `ManagerRuntime::flow_op`, the operation's real handler, in
`crates/prefrontal-core-module/src/flow_approvals_export_tests.rs`
(`flow_approvals_export_samples_match_real_handler`). They contain synthetic
SQLite records only, not a live-store capture.

## Request and reply

Params are `{after?: string, limit?: integer}`. The default limit is 200; a
limit must be from 1 through 200. Only the daemon-attested principal
`reserved:basal` is admitted. The reply is `{records: [...], next}`.

Records have a stable `kind`, id, version order. `next` is an opaque keyset
cursor, not an offset. Inserting a record before that cursor cannot shift a
record from a later page back onto an earlier one. Each page is read on SQLite
reader connections, including the install-status lookups, without acquiring
the store writer.

Record shapes are:

- `flow`: `{kind, flow_id, version, code_hash, install_id, state, approval,
  author, audience, revoked_at_ms?, revoke_reason?}`. Approved and revoked
  versions come from `flow_install` and `flow_install_identity`. The latest
  intent supplies a pending or declined version when no install exists.
- `template` and `package`: `{kind, package_id, version, code_hash, state,
  approval}` from `flow_package`. A nonempty `params` manifest member makes the
  version a template, matching `FlowPackageRow::is_template`.
- `template_instance`: `{kind, instance_id, template, version, agent_id}` from
  `flow_template_instance`.

Flow states and approval methods are answered by the same install-status path
as `flow.install_status`. Package and template versions map approved to
`active`, and also use the catalog status path, so a stale approved catalog
pin is `held`. Sink grants, including `flow_install_grant`, are intentionally
absent: Basal enforces those grants itself.

`approval.answered_at_ms` is the stored approval time and is omitted when no
such time exists. In particular, prefrontal does not store a separate answer
time for a declined intent. `revoke_reason` is the stored `revoked_by` value
verbatim (an operator session or system reason code); prefrontal has no
separate free-text revocation reason to export.

For a legacy global install whose request and installer bytes are both absent,
prefrontal cannot distinguish `operator` from `local`; `author` is null rather
than a guessed value. A legacy pending, declined, or rejected intent with no
install id is omitted because it grants no authority. Each such intent is
logged at info level once in the page range that covers it, with its flow id,
version, and stored state; the reply adds no skip metadata. An installed flow
without its install identity is instead an inconsistency and refuses the read
with its state, flow id, and version (including active flows that could be
held by catalog status).

## Fixture and files

The first fixture exercises paging. `page-1.json` returns `flow-active`
(active), `package-held` (held), and `template-approved` (active), plus `next`.
`page-2.json` passes that cursor and returns `instance-sample`, a template
instance, with `next: null`.

The second fixture uses the store's card and revocation paths.
`states-page-1.json` returns all six records with `next: null`:

| Record | State and example fields |
| --- | --- |
| `flow-declined` | Declined card: `approval: null`, with no `answered_at_ms`. |
| `flow-legacy` | Active global flow: `author: null` because neither request nor installer bytes are present. |
| `flow-pending` | Pending flow: its card was sent and is still waiting for an answer. |
| `flow-revoked` | Revoked flow: `revoked_at_ms: 500` and `revoke_reason: "operator-session"`. |
| `package-revoked` | Revoked package: `approval: null`. |
| `template-revoked` | Revoked template: `approval: null`. |

`damaged-refusal.json` records the `elicitation_store_error` reply after an
approved flow's install identity is removed. No partial page is returned.
Every JSON file contains the management request, the Basal route label, and the
handler reply (the management error body for the refusal).

Regenerate and verify from the repository root:

```sh
PREFRONTAL_WRITE_VECTORS=1 cargo nextest run -p prefrontal-core-module --lib -E 'test(/flow_approvals_export_samples_match_real_handler/)'
cargo nextest run -p prefrontal-core-module --lib -E 'test(/flow_approvals_export_samples_match_real_handler/)'
(cd test-vectors/flow-approvals-export-v1 && sha256sum -c SHA256SUMS)
```

The JSON files are compact JSON plus one LF. `SHA256SUMS` pins their bytes;
paths are relative to this folder.
