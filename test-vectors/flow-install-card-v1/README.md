# Install approval card request vectors

These files contain the complete `params` objects from real `consent.request` calls recorded in prefrontal's `test-vectors/flow-card-explanations-v1/` corpus at source revision `8901277e`. The test transport exercised `ensure_package_card` with a synthetic Basal registry and consent provider. Only the outer `method`/`params` envelope was removed. The JSON parameter bytes themselves were not reformatted or edited.

- `package-v1.json`: first package version, with capabilities and an explanation.
- `package-v2.json`: package update, with changes and a comparison against approved v1.
- `legacy-package.json`: first package version without an explanation; display text falls back to its purpose.

All three captures advertise card text and explanations. They are neither requests from Basal to prefrontal nor the projections returned by Cingulate to the apps. The `card_render` test reconstructs the inputs and compares the entire serialized parameters. `shasum -a 256 -c SHA256SUMS` checks the recorded bytes.
