# Catalog flow Connect

- `check-needs.json` records an install review check for a provider-form flow.
  The top-level `needs` binds the `openai` provider to its flow package and
  version.
- `ensure-provider.json` records the resulting copy reservation, the vault
  request for that attempt, and the card that carries the vault's statement.
  The vault double returns the `connect-flow-v1` provider statement shape.
  Generated install and statement request IDs are replaced with placeholders
  after checking that the vault request, statement, and filed card agree.
- `ensure-missing-reference.json` records a newer version refusing first use
  because its generation entry had no `connect_ref`.

To regenerate these samples and their checksums from the repository root:

```sh
BASAL_RECORD_CATALOG_CONNECT_VECTORS="$PWD/test-vectors/catalog-connect-v1" \
  cargo test -p basal-module --lib catalog_provider_connection_files_version_scoped_statements
```
