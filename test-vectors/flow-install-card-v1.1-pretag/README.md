# Package update card, version 1.1 (not yet tagged)

`package-v2.json` is the current Basal package-card renderer's output for the
version 2 input in `package_requests_match_handler_captures_with_template_titles`.
It supersedes only the renderer comparison against the published
[v1 recording](../flow-install-card-v1/README.md), which remains unchanged.
The renderer now includes the due-date permission and current Fonso and template
wording. This is a renderer output, not a new capture of a consent request
made through the prefrontal handler.

To record it in a scratch directory:

```sh
BASAL_RECORD_PACKAGE_UPDATE_CARD=target/scratch/flow-install-card-v1.1-pretag \
  cargo test --locked -p basal-core --lib package_requests_match_handler_captures_with_template_titles
```

`SHA256SUMS` covers the card and this README.
