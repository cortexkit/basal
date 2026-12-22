# Basal template registration cards v1.9

This set records the two package registration cards with the updated wording,
one without and one with `require_presence`. It supersedes only
`package-register.json` in [v1](../basal-flow-install-cards-v1/README.md) and
[v1.1](../basal-flow-install-cards-v1.1/README.md). Those captures remain
unchanged. The [v1.8 built-in grant cards](../basal-flow-install-cards-v1.8/README.md)
are unaffected.

The display changes since v1.8, relative to the earlier registration captures:

| Before | After |
| --- | --- |
| on an interval each agent sets | on an interval each Fonso sets |
| Instances per agent | Copies per Fonso |
| This flow runs as each agent whose persona lists it. Agent-scoped grants apply to this agent's own data only. | This flow runs as each Fonso whose persona lists it. Fonso-scoped grants apply to this Fonso's own data only. |

The fixtures capture real Basal `package.register` calls at the outbound consent
transport. To regenerate from the repository root:

```sh
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --test install_card_vectors filed_install_requests_match_tagged_vectors -- --exact
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --test install_card_vectors filed_install_requests_ask_for_presence_except_with_vault_statements -- --exact
(cd test-vectors/basal-flow-install-cards-v1.9 && sha256sum package-register.json package-register-with-presence.json > SHA256SUMS)
```

Run the same command without `BASAL_WRITE_VECTORS` to compare both captures
byte for byte and verify their `SHA256SUMS` entries.
