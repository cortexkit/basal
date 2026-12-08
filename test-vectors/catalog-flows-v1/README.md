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
