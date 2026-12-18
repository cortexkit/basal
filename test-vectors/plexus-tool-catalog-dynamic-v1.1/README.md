# Service Connections `tool-catalog-dynamic/v1` samples

Byte-for-byte copies of the JSON files and `SHA256SUMS` from Service Connections
tag `tool-catalog-dynamic-v1.1` (tag object
`f58766ea1349415c9d98939b39ef1ed140e0ca63`, commit
`57057b958a287c83d2c0cdaebe240d48e79696fe`), folder
`crates/plexus-module/tests/fixtures/tool-catalog-dynamic-v1/`.

`SHA256SUMS` covers the three JSON files. Its own SHA-256 is
`5ed8e901d493ff8f88a7e048bd3b9c76e8e48ec68bd35dcac4352a516ebe9c14`.

`discovery-granted.json` and `discovery-ungranted.json` are preset-less
`tool.catalog` replies (`{"params":{}}`) on a codemode run scope. The granted
reply lists `web_search`, `github_code_search`, and six `zeta_*` tools tagged
`plugin:zeta/v1` with `modes: ["codemode"]`. The ungranted reply lists only the
two search tools. `catalog.json` is a separate preset `head` read, not the
admission-time catalog read.

Check: `(cd test-vectors/plexus-tool-catalog-dynamic-v1.1 && shasum -a 256 -c SHA256SUMS)`
