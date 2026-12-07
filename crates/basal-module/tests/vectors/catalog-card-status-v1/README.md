# Catalog card status replies, v1

Byte-for-byte copy of Entorhinal's published `catalog.card_status` handler
replies at tag `catalog-card-status-v1` (commit `2a648b8b`).

- `records.json`:
  `63bf3a0e545a4a0f2bfd01acf77e83f36997a338f54767c3e2ce9816db336419`

Each record carries the request envelope in `request_bytes` and the handler's
untouched reply envelope in `reply_bytes`. The transport unwraps the `result`
member before basal's status decoder sees it. The four cases are
`approved_with_facts`, `declined`, `pending` and `unknown`.
`catalog_card.rs` checks this file's SHA-256 and drives the real decoder with
every record's unwrapped `result`.
