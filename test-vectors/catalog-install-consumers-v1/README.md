# Catalog install generation consumers

`consumers.json` is a byte-for-byte copy of Entorhinal's
`test-vectors/catalog-install-target-v1/consumers.json` from commit `5eb3650d`,
tagged `catalog-install-consumers-v1`. `SHA256SUMS` pins the upstream bytes.

The vectors record a legacy generation without consumer metadata, a ready
generation with recorded consumers, and the same generation after activation.
Basal decodes the recorded replies through its `catalog.install_generation`
reply types. To update the fixture, copy a newly published upstream sample
and update the source reference and checksum instead of editing the JSON here.

Check: `(cd test-vectors/catalog-install-consumers-v1 && shasum -a 256 -c SHA256SUMS)`
