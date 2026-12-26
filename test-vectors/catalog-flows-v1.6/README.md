# Catalog flow replies v1.6

The number skips to v1.6 because the tags up to v1.5 were given to earlier states of
this repository, before each set had a folder of its own.

`check-reply.json` supersedes v1.1's `check-reply.json` for the current renderer
only. See tag `catalog-flows-v1.1` for the original v1.1 capture, or commit
`74759ba8860ad6a45f8046a81f86c3b00791dca5` for the exact later
`test-vectors/catalog-flows-v1.1/` files. Like v1.1, this capture records the real
`catalog_consumer.check` and `catalog_consumer.prefetch` handlers for a flow
update that adds `net.fetch` access to `example.com` and changes `state_epoch`,
including the structured web-grant comparison row and the compact `flows`
entries.

Compared with v1.1, only one line of `card_section` changes: the reset line
`Upgrade warning: Upgrading clears stored values for every instance whose epoch
differs.` is now `Before you update: This update clears what copies of the old
version have stored.`

`SHA256SUMS` covers `check-reply.json`, which is pretty-printed JSON with a final
newline. The normal `catalog_consumer_records_real_handler_replies_and_generation_read`
test compares the current handlers with this file and verifies both this checksum
and the superseded v1 capture's checksum. The other samples in `catalog-flows-v1`
are unchanged and stay checked there.
