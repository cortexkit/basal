# Catalog flow replies

`ensure-*.json` records the real `flow.instance.ensure` handler. The test
delivers card decisions before recording the `declined` and `ensured` replies.
`ensure-refused-vault.json` follows an answered statement refusal from a
simulated vault: a newer ensure creates no card and makes no new vault request.
The test seeds a bound secret in the catalog store to reach the vault path;
today's catalog intake would refuse that declaration. Published manifests
cannot name vault entries, and provider secrets still need a reference to the
vault connection chosen during install review.

`first-use-card-request.json` records the outbound `consent.request` from the
catalog copy filer. The ordinary `flow_install` card names the copy as its
subject and preserves the installed catalog manifest and code hash.

`flow-copy-changed-*.json` records the inline `flow_copy_changed.v1` bus
payloads from a single copy. The test reserves a first-use card, declines it,
reserves a second card, approves it, then applies an install generation that
drops the package. The `ensured` sample has sequence 4 because reserving the
second card produces another `pending` event at sequence 3. Replaying a
generation or retrying a card send does not create another event.

`check-reply.json` is checksum-only for the current renderer; its card section
does not include the structured built-in grant rows. The current-renderer
capture is [`catalog-flows-v1.1/check-reply.json`](../catalog-flows-v1.1/check-reply.json).
The other samples in this directory retain their existing handler comparisons.
