# Mail to one address v1 vectors

What a Basal automation running the `mail-address` template sees from the tool
`mail_address_new` of `@cortexkit/ability-mail-address` (`cerebellum`). The
seventeen JSON files are byte-for-byte copies of the check recordings and tool
row from Cerebellum's `mail-address-v1` recording, made from Cerebellum's real
handlers with isolated stores and a stand-in for Mail. All addresses and Fonsos
(the person's named agents) are made up.

Tool `mail_address_new` is version `1.0.0`, schema digest
`cfffbefb79ed97dd5ca4b6ed67a4fc6b418a1c9fa48d102697ace0984535c7dc`. The
recording's own `README.md` has SHA-256
`065430485a07958d672048733d9fddc7219f5750766bcbeab6bb53d1d472e8ec` and its
`SHA256SUMS` has SHA-256
`5ea077d05721956d210f941122cee9c480890649ff34cae9e669c0b9cbf140d1`, which pin
the exact capture these files were copied from.

## Bare object, not `tool-result/v1`

The recording's route, like an automation's route in Basal, does not declare
that it reads `tool-result/v1`. Each `.reply.json` is therefore already the
bare result object the script receives from
`ops.call('cerebellum', 'mail_address_new', arguments)`, with nothing to unwrap.
For `mail_unavailable` and `mail_address_off` that object carries `outcome`
(even though the provider's tool result had `isError` and `errorCode` for them):
they are expected answers, not failures, and the script decides on `outcome`.
A route that does declare `tool-result/v1` would get the same object in
`structuredContent` instead.

Each `.request.json` holds `{"name": "mail_address_new", "arguments": ...}`.
Its `arguments` are exactly what the script passes to `ops.call`; the tests
assert that every request the script makes equals the recorded `arguments`
and hand it the matching `.reply.json` object as the reply.

## Files and sequence

| File | What it shows |
| --- | --- |
| `catalog-row.json` | The tool's row in `tool.catalog`. `input_schema` allows `{}` or `{"cursor": string}` with `cursor` at most 16,384 bytes (`maxLength: 16384`). |
| `check.first` | No cursor yet. Mail already in the inbox is not counted; reply cursor is `C1` (71 bytes), `count` 0, `more` false, address `invoices@example.com`. |
| `check.nothing-new` | Asks with `C1`, still `C1` and count 0. |
| `check.two-new` | Asks with `C1`, counts 2 new emails and moves to cursor `C2` (103 bytes). |
| `check.more` | Asks with `C2`, counts 50 of 51 new emails and moves to cursor `C3` (978 bytes) with `more: true`. |
| `check.rest` | Asks with `C3`, counts the last 1 new email and finishes at cursor `C4` (919 bytes) with `more: false`. |
| `check.reset` | Asks with `C4` after the person chose another address. Replies `reset: true`, address `orders@example.com`, count 0, cursor `C5` (71 bytes), `more: false`. |
| `check.mail-unavailable` | Asks with `C5`. Reply is `{"message": ..., "outcome": "mail_unavailable", "reason": "not_running"}` (`reason` can also be `not_permitted` or `timeout`). |
| `check.mail-address-off` | Asks with `C5`. Reply is `{"outcome": "mail_address_off"}`. |

The cursor chain is `first` -> `nothing-new` -> `two-new` -> `more` -> `rest`
-> `reset`: each request's cursor is the previous reply's cursor, except
`nothing-new` and `two-new` both ask with `C1` because `nothing-new` did not
move it. Both `mail-unavailable` and `mail-address-off` also ask with `C5`,
the cursor `reset` produced.

Through the 5-minute schedule of the `mail-address` template, `more` and `rest`
belong to the same run (the script pages while `more` is true, up to 5 calls per
run). `first`, `nothing-new`, `two-new`, `more` + `rest` and `reset` are five
runs, after which the saved cursor is `C5`, where `mail-unavailable` and
`mail-address-off` take it.

## Checksums

`SHA256SUMS` holds the recording's `SHA256SUMS` lines for `catalog-row.json` and
the sixteen `check.*` files, byte for byte and in the same order, so every JSON
file's hash matches the capture unchanged. This `README.md` is Basal's own note
and is not listed in `SHA256SUMS`. The tests in
`crates/basal-module/tests/mail_address_template.rs` check every listed hash,
`SHA256SUMS`'s own digest and the exact folder contents.
