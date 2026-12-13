# Catalog acknowledgement recovery

`ensure-recovered.json` records the real `flow.instance.ensure` handler after
startup recovers from a stale acknowledgement. Basal starts with a commitment
for a generation that included only memory-profile packages, not flows. A
stand-in Entorhinal refuses the acknowledgement with `caller_forbidden`, then
serves a newer ready generation with a flow. The test verifies that Basal
reads, installs, and acknowledges the newer generation without another wake.
All identities and generation IDs are synthetic.

The test compares the handler output byte-for-byte and verifies `SHA256SUMS`:

```sh
cargo test -p basal-module --lib catalog_consumer_startup_recovers_from_a_pending_ack_for_a_non_consumer
```

To regenerate, set `BASAL_RECORD_CATALOG_VECTORS` to a scratch directory when
running that test. Generate `SHA256SUMS` there with
`sha256sum ensure-recovered.json > SHA256SUMS`.
