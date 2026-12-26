# Catalog copy changes (`flow_copy_changed.v1`), capture v1.1

See [`flow-copy-changed-v1`](../flow-copy-changed-v1/) for the sequence rules,
event subjects and replay scenarios. These captures supersede its samples:
event and ensure `seq` values start at the fixture clock (20,000 ms), advancing
by one per change while the clock stands still. The remove reply is unchanged.
The wire version remains `v1`.

To record the inline bodies, exchanges and `SHA256SUMS`, point
`BASAL_RECORD_FLOW_COPY_VECTORS` at the output directory and run
`catalog_copy_changed_records_event_and_ensure_vectors`.
