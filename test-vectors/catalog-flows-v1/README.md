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

`ensure-catalog-install.json` records a board-tidy package ensured for the
fixture Alfonso: its manifest keeps its own board and a digest grant addressed
to `$self` (the Alfonso the copy runs as), so the copy stays within the
install-approval bound and the reply carries
`approval.kind == "catalog_install"` with no card.
`flow-copy-changed-catalog-install.json` carries the `ensured` event it
publishes. `ensure-catalog-install-replaced-pending.json` records the same
shape after a pending card: the copy is re-ensured at a newer generation, the
old card is superseded, and
`flow-copy-changed-catalog-install-replaced-pending.json` carries the `ensured`
event. `ensure-out-of-bound-pending.json` records the same package with one
network fetch host added to the manifest, which pushes the copy outside the
install-approval bound: it stays on the card path and replies `pending` with a
`card_id`. The `catalog_install_approval_records_real_handler_replies` test
regenerates these exchanges, event payloads, and checksums and compares them
with these files.

`ensure-require-covered.json` records a covered copy ensured with
`require_covered: true`. `ensure-require-covered-repeat.json` replays the
identical request and response. The `ensure-require-covered-refused-*.json`
samples show the six refusal reasons. None records intent or reserves a card.
The `catalog_require_covered` tests record these exchanges through the real
handler and check the sample files and their checksums.

`ensure-template-defaults.json` records a cron template ensured without
supplying settings. The catalog install approval covers the copy without a
separate card. Its reply carries the resolved cron and IANA time zone.
The `ensured` event in `flow-copy-changed-template-defaults.json`
retains the ordinary event shape; it carries no settings. The
`catalog_ensure_template_defaults_records_copy_and_runs_at_bound_cron` test
records both samples from the real handler and checks them against this directory.

`check-reply.json` is checksum-only for the current renderer; its card section
does not include the structured built-in grant rows. See the `catalog-flows-v1.1`
tag for the next capture, or commit `74759ba8860ad6a45f8046a81f86c3b00791dca5`
for the exact later `test-vectors/catalog-flows-v1.1/check-reply.json`.
The other samples in this directory retain their existing handler comparisons.
