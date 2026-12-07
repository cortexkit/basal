# Prefrontal card-picks binding request (pinned)

`pack-binding-request.json` holds only the `package.pack_binding` request
from Prefrontal's `ck-catalog-v1/card-picks` sample (case
`pack_binding_request`), the request Prefrontal sends basal after the
operator approves card picks. Prefrontal's repository is private and basal's
is public, so basal pins only this request rather than carrying
Prefrontal's whole sample file.

- Source: Prefrontal repository, `ck-catalog-v1/card-picks` sample
  (as staged for this pin at
  `.cortexkit/internal-docs/contract-ref/prefrontal-card-picks/card-picks.json`)
- Prefrontal commit: `5e45385acc`
- Prefrontal tag: `ck-catalog-v1-key-provider-format`
- SHA-256 (source file): `5322ba6cd336207675f11b9354c817e1cc53675fc105a44aab341f57c4b4c3cf`
- Extraction: the case's `request` is a JSON value in the source, so this
  file stores its compact serialization (plus a trailing newline).
- SHA-256 (`pack-binding-request.json`): `014b501b41a639b6c2d7aff8bfce36ba5a1805866bf5655167d9faf552898202`

Do not edit the copy. The `pack_binding_accepts_prefrontal_card_picks_request`
test in `../../packages/catalog_card.rs` checks the hash before reading it.
