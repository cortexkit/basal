# Basal flow install cards v1

Each JSON file wraps one outbound management call as `provider`, `method`, and
`params`. The provider is `cingulate` and the method is `consent.request`.
`params` is the unmodified JSON value captured from basal's production filing
code at `Transport::management`. The files use pretty-printed JSON with a final
newline; `SHA256SUMS` covers those complete files.

| File | Capture |
| --- | --- |
| `agent-new.json` | An agent's first `flow.install`, with an explanation and no changes. The author is a synthetic reference to the agent scope that the daemon stamps on a calling route. |
| `agent-update-v2.json` | The same agent updates the approved flow to version 2, with a `changes` note and a comparison against version 1. |
| `flow-secrets.json` | A flow declares two secrets. The stand-in vault returns deterministic approval statements in the `ck-secret-flow-statement/v3` format, bound to the install identity. The card carries their original base64url strings and request IDs. |
| `package-register.json` | Prefrontal registers a reusable template with `package.register`; basal files a `package` card. |
| `switch-refile-agent.json` | Basal imports a pending flow and the switch re-file worker files attempt 5. With no live install scope, the card identifies the author by the agent ID and display name from the registry. |
| `operator-install.json` | An operator calls `flow.install`; the card identifies the operator as its author. |
| `max-explanation.json` | An agent submits 1,500 four-byte Unicode scalar values, totaling 6,000 UTF-8 bytes. The manifest limit is 1,500 scalar values, so an 8,192-byte explanation cannot be filed. |

The integration test uses a fixed clock, synthetic identities and fixed install
IDs. Its transport stand-in advertises `consent/v1`, `consent-card-explanations/v1`,
`consent-card-text/v1` and `consent-no-expiry/v1` for Cingulate. It does not call
live modules or execute the scripts' scheduled fires.

Regenerate from the repository root:

```sh
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --test install_card_vectors
```

Run the same command without `BASAL_WRITE_VECTORS` to check the files byte for
byte and verify `SHA256SUMS`.
