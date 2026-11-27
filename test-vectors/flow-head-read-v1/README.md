# Flow install: head-scoped file read

`request.json` contains the two JSON request bodies basal sends for the script read of a head-scoped `flow install`: the daemon's `route.open` and the `file.read_exact` request sent on that route to AFT's tool provider. The wrapper names the bodies; the JSON inside each value is copied byte for byte from the frames, without frame headers.

The stand-in uses the synthetic head `head/fixture` at epoch `37`, owned by `reserved:prefrontal` and stamped as owner-authorized for `fixture-agent`. Basal sends the owner, reference, epoch and invoking bind identity, not the scope's attributes. The manifest read opens the same selector and changes only the file path in `file.read_exact`.

`SHA256SUMS` pins the complete sample. The test captures both bodies from the real basal transport against a stand-in daemon, then compares the sample and its checksum. To regenerate:

```sh
BASAL_WRITE_VECTORS=1 cargo test -p basal-host --lib flow_file_reads_pin_head_scope_request_bytes --locked
```
