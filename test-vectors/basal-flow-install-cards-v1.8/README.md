# Basal built-in grant cards v1.8

These samples pin the structured install-card rows for the file, git, network
and secret built-ins. The first five files wrap outbound `cingulate` calls as
`provider`, `method`, and `params`, captured at `Transport::management`. The two
`catalog-preview` files are `{request, reply}` exchanges captured through the
real `flow.card_preview` handler. All IDs, hosts and statements are synthetic;
the scripts are not executed. A `~` file or git root is expanded only for the
install-time existence check.

| File | Capture |
| --- | --- |
| `net.json` | A new flow that fetches from `github.com` with the default methods. |
| `net-update-v2.json` | An approved flow changes its host to `api.github.com` and limits it to GET; the comparison removes and adds web hosts. |
| `fs-read-write.json` | Separate file read and write roots under the structured reading and data-changing rows. |
| `git-read.json` | A git read root under the structured reading row. |
| `secret.json` | Two named secrets, their target host, and the matching network grant. |
| `catalog-preview-provider-secret.json` | A catalog preview with a provider secret and network grant. |
| `catalog-preview-provider-batch.json` | A batch catalog preview with two provider secrets and distinct hosts. |

Built-in-bearing captures superseded by v1.8 in `basal-flow-install-cards-v1`,
`basal-flow-install-cards-v1.1`, `flow-install-card-v1`, and `catalog-card-v1`
are checksum-only and remain unchanged.

Regenerate from the repository root in this order, because the direct-install
test writes the shared checksum file after reading the two catalog captures:

```sh
BASAL_WRITE_VECTORS=1 RUST_TEST_THREADS=1 cargo test --locked -p basal-module --test packages catalog_card::vectors::catalog_card_vectors_match_real_dispatch_and_sha256sums -- --exact
BASAL_WRITE_VECTORS=1 cargo test --locked -p basal-module --test install_card_vectors filed_install_requests_show_built_in_grants -- --exact
```

Run the same commands without `BASAL_WRITE_VECTORS` to check every JSON file
byte for byte and verify `SHA256SUMS`. The checksum file covers all seven JSON
files, each pretty-printed with a final newline.
