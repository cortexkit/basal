# Codemode run-scope open request

`open-request.json` contains the params Basal passed to the Prefrontal
management operation `codemode.run_scope.open` in the admission test
`run_scope_open_uses_the_invocations_outer_call_key_not_program_arguments`.
It was captured at the transport boundary using a synthetic head, scope, run
ID, and provider call key.

`outer_call_key` is the provider's key for the `codemode` call that started the
program. Prefrontal uses it to resolve user-message tags relative to that call.
If the invocation has no provider call key, Basal omits the member. Program
arguments cannot set it.

Prefrontal must accept the optional member before this Basal sender is
deployed: older Prefrontal readers that reject unknown fields refuse the
request when the key is present.

Verify the fixture with `sha256sum -c SHA256SUMS` from this directory.
