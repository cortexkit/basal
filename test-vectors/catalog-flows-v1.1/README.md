# Catalog flow replies v1.1

`check-reply.json` supersedes v1's `check-reply.json` for the current renderer
only. The v1 capture remains unchanged and checksum-only. This capture records
the real `catalog_consumer.check` and `catalog_consumer.prefetch` handlers for a
flow update that adds `net.fetch` access to `example.com`, including the current
structured web-grant comparison row. The additive `flows` entries record the
compact typed view while the captured `card_section` bytes remain unchanged.

`SHA256SUMS` covers `check-reply.json`, which is pretty-printed JSON with a final
newline. The normal `catalog_consumer_records_real_handler_replies_and_generation_read`
test compares the current handlers with this file and verifies both this checksum
and the superseded v1 capture's checksum.
