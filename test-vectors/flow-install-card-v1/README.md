# Install approval card request vectors

These files contain complete `params` objects from real prefrontal handler `consent.request` calls at source revision `8901277e`. The original package captures came from prefrontal's `test-vectors/flow-card-explanations-v1/` corpus, using `ensure_package_card` with a synthetic Basal registry and consent provider. Only the outer `method`/`params` envelope was removed. The JSON parameter bytes themselves were not reformatted or edited.

- `package-v1.json`: first package version, with capabilities and an explanation.
- `package-v2.json`: package update, with changes and a comparison against approved v1.
- `legacy-package.json`: first package version without an explanation; display text falls back to its purpose.

The original three captures advertise card text and explanations. The following are also real prefrontal handler captures, all with explanations enabled:

- `flow-new.with-card-text.json`: new flow, with card text.
- `flow-new.without-card-text.json`: new flow, without card text.
- `flow-update.with-card-text.json`: approved flow update, with card text.
- `flow-update.without-card-text.json`: approved flow update, without card text.
- `flow-secrets.with-card-text.json`: checksum-only flow capture with a synthetic secret statement, with card text; its text does not include the structured built-in grant rows.
- `flow-secrets.without-card-text.json`: the same checksum-only capture, without card text.
- `package-v1.without-card-text.json`: first package version, without card text.

These are neither requests from Basal to prefrontal nor the projections returned by Cingulate to the apps. The `card_render` tests reconstruct the inputs and compare the entire serialized parameters against these captures, changing only the expected display text: operator authors read `You`, the dry-run token fact is absent, and templates are titled `New template` or `Template update`. The captures have no global audience or parameterized schedule; separate renderer tests cover those lines. Fixed schedules still match the captures byte for byte.

The capture files are unchanged. `shasum -a 256 -c SHA256SUMS` checks the
recorded bytes. The two `flow-secrets` captures are checked only against those
checksums, not against the current renderer. Current
secret and network rows are covered in
[`basal-flow-install-cards-v1.8`](../basal-flow-install-cards-v1.8/README.md).
The other captures are still compared with the current renderer as described
above.
