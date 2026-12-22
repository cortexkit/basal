# Basal tool display fixtures, with result reads

These are synthetic captures from the `tool_display_` tests in Basal's
`tool_provider_conformance` integration test, the same tests and layout as
`../basal-tool-views-v1.1`. They use cortexkit-role-tool-provider 0.15.41 and
cortexkit-role-tool-display 0.1.19.

What changed from v1.1:

- `codemode` can read on in the result of an earlier program with `run_id` and
  `offset`. Its input schema changed, so its current pin is new. The previous
  pin is still served, as one of the five historical pins.
- The `codemode` record schema has revision 2 and one more optional field,
  `action`, of kind `code`. It is `read_result` for a call that read on in a
  result, and absent for a call that ran a program. All `codemode` pins carry
  it.
- The `codemode` summary words have one new first case, for `read_result`, so
  a read is not counted as another program. All `codemode` views have
  `template_revision: 2`.
- `flow` is unchanged, with `template_revision: 1`.
- `display-writes-inline.json` ends with three new records:
  - `program-large` is a program whose result was too large for one reply. It
    has the record of any completed program: `outcome: "success"` and
    `basal_outcome: "ok"`. The same holds when it finishes after a held reply.
  - `result-read` is a call that read on.
  - `result-missing` is a read that was refused with `run_not_found`.
- A read has no `tools_called` or `held`, because it ran no program.
- `display-writes-held.json` differs only in the pin.

## Words and kinds

| Tool | Case (`when`) | `verb` / `now` | `one` / `many` | `same`, `what` | `kind` |
| --- | --- | --- | --- | --- | --- |
| `codemode` | `action` is `read_result` | Read / Reading | result part / result parts | none | `read` |
| `codemode` | every other call | Ran / Running | program / programs | none | `command` |

The `flow` words are those of v1.1.

## Regenerating

On Linux, from the repository root:

```sh
BASAL_TOOL_DISPLAY_SAMPLES="$PWD/test-vectors/basal-tool-views-v1.2" \
  cargo test --locked -p basal-module --test tool_provider_conformance tool_display_
cd test-vectors/basal-tool-views-v1.2
sha256sum tool-views.json display-writes-inline.json display-writes-held.json > SHA256SUMS
```

The fixtures are formatted for reading, so their whitespace is not the wire
format. Measured durations can differ between runs.
