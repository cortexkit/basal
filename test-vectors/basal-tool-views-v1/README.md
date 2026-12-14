# Basal tool display fixtures

These are synthetic captures from the `tool_display_` tests in Basal's
`tool_provider_conformance` integration test. The tests drive Basal's bound
tool-provider route and capture the requests sent to a fake Chat Views peer.

- `tool-views.json`: the bare `tool.views` answer for both current catalog
  pins, all four historical pins, and one unknown pin. A pin identifies a tool
  by its name, input schema digest, and numeric `semantics` version.
  `template: {}` keeps the plain chip; no row or page source is published.
- `display-writes-inline.json`: named `display.write` requests for a successful
  `flow list`, a refused `flow enable`, a failed `codemode` program, and a
  successful `codemode` program that calls one tool and returns its result.
  The fake peer refuses the `flow list` record after the tool reply,
  demonstrating that the write does not gate it.
- `display-writes-held.json`: the record for a person-held program and the
  separate completion when withdrawal stops the program. Basal does not send
  an empty detail or send completions for calls that finish inline.

`outcome` and `durationMs` are standard tool-display fields. `basal_outcome`
carries Basal's own outcome codes; the program text and full reply stay in the
runner's transcript, not in these records. The fixtures are formatted for
reading, so whitespace is not the wire format or the store's canonical form.

To regenerate on Linux from the repository root:

```sh
BASAL_TOOL_DISPLAY_SAMPLES="$PWD/test-vectors/basal-tool-views-v1" \
  cargo test --locked -p basal-module --test tool_provider_conformance tool_display_
cd test-vectors/basal-tool-views-v1
sha256sum tool-views.json display-writes-inline.json display-writes-held.json > SHA256SUMS
```

Measured durations can differ between runs.
