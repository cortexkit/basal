# Basal template registration cards v1.12

This set records the two package registration cards with clearer approval-card
words, one without and one with `require_presence`. It supersedes the two
template registration captures in
[v1.9](../basal-flow-install-cards-v1.9/README.md) (and `package-register.json`
in [v1](../basal-flow-install-cards-v1/README.md) and
[v1.1](../basal-flow-install-cards-v1.1/README.md), which remain unchanged and
checksum-only). The [v1.8 built-in grant cards](../basal-flow-install-cards-v1.8/README.md)
are unaffected and do not change.

The changes since v1.9 are all in `params.facts`:

| Before | After |
| --- | --- |
| `Parameter interval: A duration from 30 minutes to 1 day` | `Setting: interval: A duration from 30 minutes to 1 day` |
| `Instance lifetime: Up to 30 days` | `How long a copy lives: Up to 30 days` |
| `Set per instance: interval sets how often it runs` | omitted; the card's `Runs` row already says each Fonso sets the interval |
| `Runs as`: `This flow runs as each Fonso whose persona lists it. Fonso-scoped grants apply to this Fonso's own data only.` | `Runs as`: `Each Fonso whose persona lists it, with that Fonso's own data only.` |

The fixtures capture real Basal `package.register` calls at the outbound consent
transport. To regenerate from the repository root:

```sh
mkdir -p test-vectors/basal-flow-install-cards-v1.12
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --test install_card_vectors filed_install_requests_match_tagged_vectors -- --exact
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --test install_card_vectors filed_install_requests_ask_for_presence_except_with_vault_statements -- --exact
(cd test-vectors/basal-flow-install-cards-v1.12 && sha256sum package-register.json package-register-with-presence.json > SHA256SUMS)
```

Run the same commands without `BASAL_WRITE_VECTORS` to compare both captures
byte for byte and verify their `SHA256SUMS` entries.
