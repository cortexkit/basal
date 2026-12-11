# Catalog card vectors (v1)

Each JSON file is a `{request, reply}` exchange with Basal's real management
op dispatch as the core caller `reserved:prefrontal`. `request` is the JSON
body (`method` and `params`). Successful replies show the management response
body (`result`); refusals record the protocol error as `reply.error`, not as a
successful response body. The exchange files are pretty-printed JSON; they do
not include transport framing. All package, card, and agent IDs are synthetic.

| File | Exchange |
| --- | --- |
| `preview-single.json` | Preview a plain catalog flow; facts are a single object. |
| `preview-multi.json` | Preview two flows and a template in request order. The template entry has `requires_basal_approval: true`. |
| `preview-mixed-agent-ids.json` | Reject a batch that names two different agents. |
| `preview-duplicate-flow.json` | Reject a batch that repeats a package and version. |
| `preview-card-facts-too-large.json` | Reject serialized facts larger than 16,384 bytes. The long synthetic agent ID keeps the manifest small. |
| `preview-secrets.json` | Reject an empty `secrets` array at catalog intake. |
| `register-single-approved.json` | Approve a package using the single-flow facts. |
| `register-multi-approved.json` | Approve the second flow using the batch facts. |
| `register-mismatch.json` | Refuse catalog approval when the approved proof's code hash differs. Registration still succeeds with `outcome: "card_raised"`: Basal files its own card. |
| `preview-alfonso.json` | Preview for a synthetic Alfonso agent; `agent_id` is in the request and facts. |
| `register-alfonso-approved.json` | Approve only that agent's copy using the scoped facts and `agent_id`. |
| `register-catalog.json` | Approve a single-flow package that also carries Prefrontal's `catalog` member. |
| `preview-provider-secret.json` | Checksum-only successful provider-secret preview; its text does not include the structured built-in grant rows. |
| `preview-provider-secret-missing-connect-ref.json` | Refuse that provider preview without `connect_ref`. |
| `preview-provider-batch.json` | Checksum-only successful two-provider preview; its text does not include the structured built-in grant rows. |
| `preview-provider-batch-missing-install-id.json` | Refuse the batch and name the provider flow missing its `install_id`. |
| `register-provider-secret.json` | Register the named copy's provider package from its catalog card, with no Basal card. |

For registration, a stand-in returns the approved Entorhinal status shape from
`crates/basal-module/tests/vectors/ck-catalog-v1/card-proof.json`. Its
`facts.prefrontal` comes from the matching preview (with the code hash changed
for the mismatch). For that one fallback, the harness pins the install ID in
the test store before Basal files the card. The handler replies are not edited
after dispatch. Provider previews use synthetic vault statement replies that
Basal passes through without interpreting them. In the successful batch, each
`statement_b64url` decodes to a synthetic JSON object containing the provider
and the derived `flow_install_id` sent to the vault for that flow.

`SHA256SUMS` covers the seventeen exchange files. The two successful provider
previews are checked only against these checksums and are not compared with the
current renderer. Their
current-renderer replacements are `catalog-preview-provider-secret.json` and
`catalog-preview-provider-batch.json` in
[`basal-flow-install-cards-v1.8`](../basal-flow-install-cards-v1.8/README.md).

Regenerate the current-renderer captures with:

```sh
BASAL_WRITE_VECTORS=1 RUST_TEST_THREADS=1 cargo test --locked -p basal-module --test packages catalog_card::vectors::catalog_card_vectors_match_real_dispatch_and_sha256sums -- --exact
```

Run the same command without `BASAL_WRITE_VECTORS=1` to check for drift.
