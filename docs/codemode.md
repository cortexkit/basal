# Codemode

Basal provides one agent-facing tool, `codemode({code, description?, limits?})`, on its tool route, where the daemon verifies the caller's principal and stamps its agent and scope identities. A short JavaScript program can await the agent's own tools, capture console output and return one JSON result. prefrontal, which manages agents and their tool grants, grants access to codemode and opens the run scope; basal owns the description, run records, budgets and rendered result. Tool schemas come from the daemon catalog, and each provider decides allow, ask and deny using the daemon-recorded agent identity and run scope, just as for a direct call. Model calls use Broca’s catalog tools `tools.llm_complete`, `tools.llm_classify` and `tools.llm_extract`.

## Model dollar budget

Tools tagged `llm.classify/v1`, `llm.complete/v1`, or `llm.extract/v1` share
**$0.50 per program run**.
`limits: {model_cost_usd: 0.30}` may lower that budget (including to zero), never raise it.
For a tagged tool such as `tools.llm_classify`, `tools.llm_complete`, or
`tools.llm_extract`, Basal supplies an omitted `max_cost_usd` from the remaining
budget, or clamps a supplied ceiling to that remainder before sending it to Broca.
Concurrent calls reserve their whole ceilings, so they cannot spend the same remainder.
Basal's record of the money holds only amounts, never the request itself.
With nothing left, the promise rejects before sending with `budget_exhausted` and
`budget: "model_cost_usd"` in its structured error.

A successful tagged tool call charges the reported `cost_usd`, including zero.
If Broca omits a field from `usage`, Basal leaves it absent in the result.
A refusal marked `no_spend` is free, and a measured refusal charges its
`cost_usd`. `cost_unknown`, `cost_unmeasured` and malformed spend markers charge
the reserved ceiling. Without a marker, known pre-model refusals are still free.
Unknown outcomes retain their reservation and are never automatically retried. When
a program is cancelled or ends while a provider still holds one of its calls, the
provider's last word decides: a call that never ran is free, a completed one charges
its reported cost, and one nobody can account for keeps the reserved ceiling. Broca's
ceiling bounds its estimate, **not its actual bill**: reported cost can exceed the
ceiling and run budget, and Basal records that overrun rather than clipping it.
Result text lists dollars spent and remaining; structured results carry
`budgets.model_cost_usd: {limit, spent, remaining}` (remaining may be negative).

Identification uses the contract tags only, never a provider or tool-name guess.
A program tool without a recognized tag remains an ordinary call **without
Basal's dollar accounting or ceiling injection**; Broca still requires and
enforces the caller's `max_cost_usd` on each such model call.
Flows instead refuse installation of untagged tools whose schema requires that
ceiling; see [manifest dollar caps](manifest.md#model-dollar-caps).

Call Broca’s completion tool as
`await tools.llm_complete({demand, prompt, max_output_tokens, max_cost_usd})`.
`demand` is `{iq, eq?}` on routing’s 0–100 scale. Broca uses the stamped run
scope to select the routing profile for program completions, `broca.complete.basal.run`.

A keyed call derives its run ID from the stamped agent and call key; retries attach without replay. A keyless call executes once under an OS-random ID and warns that its reply cannot be recovered. Basal's parent process (outside the confined worker) caps wall time at 30 minutes plus a separate cumulative 10 minutes waiting only on people: the worker must be blocked and every in-flight tool call waiting for a person's approval or decision. When those 10 minutes are used up, only the calls still waiting for a person end (see [When nobody answers](#when-nobody-answers)); the program goes on. It closes the scope before cancellation kills its worker, and interrupts leftover runs at startup. Long keyed calls can return before the program finishes; `late_results` lets the caller retrieve the finished result later, and `tool.withdraw` cancels the run. Codemode runs on macOS, Linux and Windows under each OS's full worker confinement. See [the tool and role operations](ops.md#codemode).

## Worker runs

A head (an agent with its own session scope) runs programs as itself: its route's
scope carries its `agent_id`, basal opens the run with
`{agent_id, invoking_scope, run_id, expires_at_ms}`, and the run scope core opens
carries that `agent_id` and the `run_id`.

A worker session, such as a mason or a sidekick session, works for a head without
that head's authority. Its route's scope is core-owned, vouched for by the daemon
(`owner_authorized`), of kind `worker`, and carries no `agent_id`, `run_id`,
`flow_id` or `delegates`; it may name the head in `on_behalf_of_agent`, which
basal never reads from it. Basal accepts a codemode call from such a scope and
runs its program as a *worker run*:

- Basal opens the run with `{invoking_scope, run_id, expires_at_ms}`, with the
  worker's own scope as `invoking_scope` and no `agent_id` member at all. Core
  decides whether this worker may run a program and which head the run works
  for. Its refusals, such as `not_granted` or `worker_runs_unsupported`, reach
  the caller with core's code, as for a head.
- The run scope must carry the `run_id`, name the head in `on_behalf_of_agent`,
  carry no `agent_id`, `delegates` or `flow_id`, and have the worker's scope at
  the epoch it called from as its parent. Anything else fails the run with
  `scope_mismatch`. A head's run scope must carry its `agent_id` and must not
  name an `on_behalf_of_agent`.
- The per-caller limit of 2 running programs counts each worker by its own
  scope, never by the head it works for, so two workers for one head each get
  2. The limit of 16 running programs across basal counts every run.
- The head is recorded on the run (`on_behalf_of_agent`) for display and audit
  only. Basal never uses it as an agent identity: not in model routing, not in
  Broca calls, and not as the actor of any card or record. The run's own
  `agent_id` is empty.
- Tool calls go over the run's scope as for a head. The daemon binds a worker
  run only to providers declaring `worker-runs/v1`; any other provider is
  refused with `target_agent_run_unsupported`, which the program sees on each
  call to that provider's tools (see [errors and refusals](#errors-and-refusals)).
   Broca’s model tools follow the same rule.
- A keyed call's run ID comes from the worker's scope ref and the call key, in
  a hash domain separate from agents' run IDs.

A codemode call from any run scope, a head's or a worker's, is refused with
`scope_mismatch`: programs do not start programs. Basal declares
`scope-on-behalf-of/v1` so that the daemon includes `on_behalf_of_agent` when
it describes a worker run's scope to basal.

## Checks on tool calls

A session can have plugins that check its tool calls, for example one that refuses
a command or one that hides keys in results. They check the calls of a program just
as they check a direct call. Prefrontal says at the program's start which plugins
there are and which tools they cover. That stays fixed for the whole program, and a
session without such plugins runs as if there were none.

For each call of a covered tool, Basal asks in this order:

1. After the arguments fit the tool's schema, and before anything is sent or
   recorded as started, the plugins that may change the input, each with the input
   as the one before left it, and then those that may only refuse. A changed input
   has to fit the schema again, and it can't raise the call's `max_cost_usd`.
2. After the answer, also one that comes late because a person had to approve the
   call: the plugins that check results, with the text and, if a plugin reads it,
   the data. They see a tool's errors, too. A call that got no answer has nothing to
   check.

Each plugin has at most the time its subscription gives it, and never more than 30
seconds. Checks count toward the program's 30 minutes, not toward its computing time
or the time for people. Calls that run side by side are checked side by side.

A program can catch these errors:

| `error.code` | Meaning | Was the call sent? |
| --- | --- | --- |
| `pre_tool_denied` | A plugin refused the call. `error.message` is the plugin's text. | No |
| `pre_tool_unavailable` | A plugin that must agree gave no usable answer. | No |
| `invalid_input` | A plugin changed the input into one that the tool doesn't take. `error.message` names the plugin and says that the call was not sent. The program's own input was fine. | No |
| `post_tool_unavailable` | The call was carried out, but a plugin that must see the result gave no usable answer, so the result is withheld. `error.detail` is `{"call": "completed"}`. Calling again would repeat the call. | Yes |
| `step_hook_approval` | A plugin wants a person to approve this tool's calls, which a program can't wait for. | No |

Some plugins may be missing without stopping the call. Then the call goes on, and
the program's report says so.

**What no plugin has seen, the program doesn't get either:**

- If a plugin reads only the text of a tool's results, or didn't answer, the program
  gets the text as one string instead of the data. An ability called by its own name,
  such as `tools.contacts.contacts_list()`, then returns that string in place of its
  usual value. An error then has no `error.detail`. `error.code` always stays.
- A plugin can be sent 1 MiB of text and data. Longer text is cut there, and data
  that doesn't fit beside the text is left out.
- What a plugin replaced or removed is in no result, report, log or stored record.
- A tool that answers with plain JSON instead of a `tool-result/v1` result is
  checked as one text. If no plugin changed it, the program gets the JSON as usual,
  otherwise the changed text as a string.

The report lists, once per tool and cause and at most 20 lines, which tools (an
ability by the name the program called it by) gave
their text only, which text was cut, which plugins didn't answer, and what plugins
added to results (up to 1 KiB of each).

Prefrontal leaves out tools whose calls a person has to approve. A call to one ends
with the code and sentence that Prefrontal gave for it. A program doesn't start at all if
Basal can't read one of the checks: the call fails with `step_hooks_unsupported`,
and the message names the part. Basal declares `program-step-hooks/v1` for all of
this. Automations that a person installed have no session, so these checks don't
cover them.

## Pauses

The worker has no timers. A program pauses with two globals, defined before
program code runs and not on `tools`, so no provider's tool name can clash
with them:

- `await sleep(ms)` waits `ms` milliseconds, an integer from 0 to 10,000;
  anything else throws a `RangeError` naming the limit. The worker sends the
  request to basal's parent, which completes it when the time has passed on
  the run's clock. A sleep counts against the run's 30-minute wall time, never
  against the 10 s JavaScript CPU budget or the 200-call budget, and has no
  row in the call summary. If the wall deadline comes first, the run ends at
  the deadline as `budget_exhausted:wall`; cancelling the run ends a sleep at
  once. Time while a program is sleeping is never person-wait time, even when
  its tool calls are all held on a person. A run may ask for at most 10,000
  sleeps, counted by basal's parent; the 10,001st ends the run as `failed`
  with `profile_violation`. `waitFor` sleeps between its attempts, so its
  attempts count toward this limit too.
- `await waitFor(condition, {timeout, interval})` calls `condition()` (which
  may be async) and returns its first truthy value; an error `condition`
  throws propagates unchanged. Between attempts it sleeps `interval` ms
  (default 500; lower values are raised to 250), with the last sleep cut short
  to end at the timeout. When an attempt returns a falsy value once `timeout`
  ms have passed (default 30,000, at most 30,000; a larger value throws a
  `RangeError`), it throws an `Error` whose `code` is `wait_timeout` and whose
  message names the timeout and the number of attempts. Elapsed time is the larger of the time the
  worker's clock shows has passed and the total time slept. Tool calls made inside `condition` count against
  the call budget as usual.

```js
const view = await waitFor(async () => {
  const snapshot = await tools.browser_use({action: "snapshot"});
  return snapshot.title === "Done" && snapshot;
}, {timeout: 20000, interval: 1000});
```

Flows have neither helper: a flow activation is journaled and replayed, and a
pause has no outcome to replay. A flow worker that asks for a sleep is stopped
with `profile_violation`.

## Stop a chat's programs

Use the desktop app's **Stop everything this agent started** to cancel running
codemode programs from that chat, including programs that already replied
`running`. A held program's late result reports `cancelled`; a tool call that
may already have been sent can still have an `outcome_unknown`. Stopping another
chat or a worker session does not stop the head's programs. Scheduled and
event-driven flows are unaffected.

## Results

`codemode` opts into the fleet tool-provider `tool-result/v1` contract through its
catalog entry's `result_format: "tool-result/v1"`. Basal validates every result with
`cortexkit_role_tool_provider::result::validate` before exposing it. Direct
responses, completed withdrawal replies and retained late results use the same
result body:

```json
{
  "content": [{"type": "text", "text": "completed · 10 ms · 1 calls · person wait 0 ms\n\nReturn value:\n{\n  \"answer\": 42\n}\n\nTool | Outcome | Waited on person | Duration (ms)\n--- | --- | --- | ---\necho | completed | false | 8\n"}],
  "structuredContent": {
    "run_id": "codemode:...",
    "status": "completed",
    "termination_reason": "completed",
    "duration_ms": 10,
    "person_wait_ms": 0,
    "call_count": 1,
    "calls": [{"tool": "echo", "outcome": "completed", "waited_on_person": false, "duration_ms": 8}],
    "value": {"answer": 42},
    "output": "",
    "warnings": [],
    "keyless": false,
    "catalog_digest": "..."
  }
}
```

## Model text and program data

Consumers build model input from ordered `content` parts only, never from
`structuredContent`. Codemode emits one text part. For a run that fits in
[one reply](#large-results) it holds, in order: the status/duration/call-count/person-wait line,
the model dollar budget line,
the error if present (`Error (<code>): <message>`, plus an `Error detail:` line
with the provider detail as JSON when there is one), the return value if
present, console output verbatim under `Output:` when there is any, the
call-summary table (a header, a `--- | --- | --- | ---` separator and one row per call) when
the program made calls, then warnings.

The return value is rendered for reading: a string verbatim, without quotes and
with real line breaks; an object or array as JSON pretty-printed with a 2-space
indent (strings inside it are still JSON-escaped); a number or boolean as JSON;
and null, which is also what returning `undefined` gives, as `Return value:
none`. `structuredContent.value` holds the raw JSON value, unchanged, even when
the text shows only its start. Console output is capped at 64 KiB. No text is
synthesized from the machine fields by the consumer.

`structuredContent` carries the machine-readable fields: status, return value,
console output, call summaries, warnings, optional error and provider detail,
the run id, and `termination_reason` (the terminal status, including any budget
suffix). Duration, call count and person-wait time are the run's budget
accounting fields, not a separate CPU or token measurement.

A keyed call that exceeds the 25-second foreground wait returns an interim content
result with `structuredContent: {"status": "running", "run_id": "codemode:..."}`.
The 25 seconds count from the receipt of the call, so waiting for a free slot and
setting the program up are part of them. The reply never comes before the program
is stored.
On a route that declared both `tool-result/v1` and `held-reply/v1`, it also carries
`held: {"reason": "running"}` so the custodian retrieves the final answer through
`late_results`. When person-held calls have provider reasons, basal instead mirrors
the first available reason in call order, including open provider reasons such
as `consent`, `login_handoff` and `login_capture`; if none has a reason, it uses `running`. `running` means work continues
without asking the person or agent to act. Without both route declarations,
basal keeps the unmarked running reply (and the legacy shape without `tool-result/v1`).
Keyless calls wait for the final answer and never receive a held reply. The interim
text names each call held on a person, for example `Waiting on the person:
browser_use (call 2) needs their consent. The program resumes when they answer;
a run waits on people for at most 10 minutes in total. When the program
finishes, basal retains its final result for this call.` Without held calls it
reads `Still running: the program had not finished when this reply was due.`
followed by the same last sentence. Call numbers count from 1 in the order the
program made its tool calls; sleeps are not counted. The final result is retrieved through `late_results`. Role-operation envelopes are not
themselves content results; their nested completed results are.

Each new `codemode_late_results` row also enqueues a bus wake in the same
transaction. For a module custodian such as `reserved:broca`, basal publishes
`ck.<account>.event.basal.late_result_ready.v1.broca` with payload `{seq}` (the
feed row's sequence) and `Nats-Msg-Id` `broca:<seq>`. This is only a wake: the
custodian still reads `late_results` and acknowledges it after its own commit.
Direct callers without a module reader keep pulling the feed. Wake publication
shares the owner-notice outbox publisher, with durable 250 ms–30 s retry state;
a restart before publication cannot lose the wake, and pruning or acknowledging
the feed does not remove an unpublished wake.

As a custodian, basal consumes providers' `late_result_ready.v1.basal` notices
on its existing `m_basal` durable. It immediately notifies that provider's live
intake stream, then acknowledges the notice; absent streams are ignored without
creating one. Polling remains a backstop: its 25 ms initial backoff caps at 2 s
until that provider sends its first wake in this process, and at 30 s afterward,
or at 5 s while one of its calls waits for a person. Each new wait starts short
again.
Wakes from one provider never raise another provider's cap.

## Errors and refusals

Programs and automation scripts see the provider's error without
`detail.causes`, which apps use to translate messages. If `causes` was the
only field, the script sees no `detail`. Use the error code to decide what to
do. This rule does not change successful replies or a program's own output.

Protocol errors remain protocol Error frames: unserved call modes
(`call_mode_unsupported`), malformed requests, schema/semantics pin failures and
admission refusals preserve their existing codes, messages and optional detail.
They do not acquire a ToolResult in the Error frame's detail.

Admission reads each provider's tool catalog without a preset first. If that
answer lists no tools but offers the run's preset, admission reads the named
preset. A nonempty first answer is used even if the provider offers the preset.

Basal's own [`tool.catalog`](ops.md#codemode) supports `params.tools` and
`params.direct` to choose which tools the model can call directly. Omit
`params.capabilities`: Basal refuses it with `invalid_request`. Prefrontal finds
the head codemode provider through `role.describe`'s `tool_capabilities` index,
not through `params.capabilities`.

A provider that does not serve a tool in codemode, or whose tool catalog can't be
read or is invalid, does not refuse the run. Admission drops the affected tools
(one tool for `provider_not_opted_in` or `call_mode_unsupported`, every tool from
that provider for `catalog_unreadable` or `invalid_answer`) and records a
`tools_unavailable` warning naming the provider, the dropped tools and the reason.
A program call to a dropped tool rejects with `tool_unavailable` and
`detail: {"reason": "<reason>", "module": "<provider>"}`; nothing is sent.
One exception: when the daemon refuses to bind a provider on the run's scope with
`target_agent_run_unsupported` (in a [worker run](#worker-runs), a provider that
doesn't declare `worker-runs/v1`), the warning's reason is that code, and a call
to any of that provider's tools rejects with outcome `refused`, the daemon's own
code and message, and `detail: {"module": "<provider>"}`.

Prefrontal can send providers' tool catalogs along with the opened run scope.
Admission doesn't ask those providers itself, so one that refuses the program as
such (`target_agent_run_unsupported`, `run_parent_unavailable`) does so at the
first call instead. That call was not sent. It rejects with outcome
`tool_unavailable`, the refusal's own code and message, and a second line naming
the provider.

An invalid individual catalog entry also does not refuse the run. Admission
drops entries with malformed fields, invalid names or uncompileable input
schemas and records a `tool_entry_invalid` warning for each, with the readable
module, tool name (or zero-based entry index), reason and a plain-language
message. Duplicate names drop every claim to that name and produce one warning
per name; basal never picks an arbitrary provider. A dropped entry with a safe
identifier remains callable only to reject with `tool_unavailable`, naming the
reason. This also applies when a provider claims `model`: the
provider entry and basal's built-in entry are both dropped, and that name only
rejects as unavailable. Invalid identifiers and reserved names (`__proto__`, `constructor`,
`prototype`, `tools`, `console`) are never exposed, even as unavailable tools.
Unavailable-provider names receive the same checks. These warnings appear in
both result text and `structuredContent.warnings`; the catalog digest covers
only retained usable entries. A catalog that is not an array still refuses the
whole run with `invalid_catalog`.

A terminal program failure, uncaught tool refusal, budget stop or cancellation
is a content result with `isError: true` and a stable `errorCode`. Its model text
keeps partial output and known call outcomes.

When a program fails because it left a tool call's rejection uncaught, the run
error carries that call's code (the provider's own, such as `no_session`, or
basal's, such as `tool_unavailable`) and a one-line plain-text message naming
the tool and call: `browser_use (call 1) failed: No session. Call
browser.launch, then retry the browser action. Reason: no browser session is
open.` Any other thrown error is code `script` with the JavaScript `Name:
message`; codemode hides stack traces, so no line is given. Engine failures keep
their codes with a plain-text message.

A program that reads a name `tools` does not have, such as `tools.work`, gets a
`TypeError` starting with `tools.work is not available in this codemode run.`
Catalogs of up to 20 tools list them all if the list fits within 1,000 characters,
for example `Available tools: bash, echo (2).` Larger lists show up to five
similar callable names, if any, followed by where to find all names, for example
`Similar: linear_CreateIssue, linear_UpdateIssue. Object.keys(tools) lists all 351.`
Ability actions appear as `calendar.events_get` in suggestions. A compact error
for a missing `tools.calendar` action points to `Object.keys(tools.calendar)`.
The error for a missing tool also advises to call it directly, outside the program.
In a [worker run](#worker-runs) it leaves that out and ends with `Workers have no
tools from plugins. If you need one, tell your Fonso what you need.`

`Object.keys(tools)`, `name in tools`, own-property checks, and suggestions use
only the tools available to the program. If admission dropped a tool but kept
its name for diagnostics, or if a check requires a person's approval for every
call, the name is absent from those listings. A call by its exact program name
still returns the parent's typed refusal without sending the call to the
provider. The same applies to ability namespaces and actions whose admitted
backing tool requires approval.

`typeof tools.<listed name>` works as usual. Unknown `then`, `toJSON`, and
symbol keys read as undefined, so `await tools` and `JSON.stringify(tools)`
don't throw on a missing tool. A caught tool refusal does not turn a successfully
completed program into a failure; the call summary still records the refusal.
Persisted terminal run-scope failures also retain their codes and details in the
tool result.

When a provider reports why it removed a tool, an uncaught missing-tool error
includes a quoted provider note after the first sentence. If the program uses
the exact provider spelling of a tool exposed under a different name, the
error instead says `Use tools.<program name> instead.` Removed names are not
callable and don't appear in `Object.keys(tools)`. If the program catches the
error, it sees the usual `TypeError` without the provider hint.

Budget stops map the existing `budget_exhausted:<budget>` code to
`errorCode: "budget_exhausted"`, since tool-result/v1 requires a snake_case code.
The original code remains in `structuredContent.error.code`, the status stays
unchanged, and `structuredContent.budget` identifies the specific limit (for
example `"js_cpu"` or `"tool_calls"`) without requiring string parsing. A
provider's code that isn't snake_case maps to `errorCode: "provider_error"`, and
`structuredContent.error.code` keeps the provider's own. Other terminal error
codes are unchanged. A success has neither `isError` nor
`errorCode`.

## Large results

The text of every reply stays within the tool-provider contract's
model-visible limits: 51,200 bytes and 2,000 lines, console output included.
Size alone never makes a program fail. A run whose text needs more is
`completed`, its first reply shows part of it, and the rest of a value of up to
1 MB can be read afterwards:

```text
completed · 812 ms · 3 calls · person wait 0 ms
Large result: 93,411 bytes, the first 50,960 are shown. Read on from any byte for 24 hours: codemode({"run_id":"…","offset":50960})

Return value, cut:
…
```

- The second line gives the size of the whole text and the offset where the
  shown value ends. It comes first because some harnesses shorten a reply
  further; any other offset can be read too.
- The model dollar budget line, the start of the value, the console, the calls
  and the warnings follow. The console takes at most 8 KiB and 200 lines (its
  end, with a mark that the start is missing), and calls and warnings together
  at most 4 KiB and 80 lines. The value gets the rest.
- `structuredContent` keeps the complete `value` and `output`, and has
  `partial: true`.

`codemode({run_id, offset})` reads on. `offset` defaults to 0 and counts UTF-8
bytes in the run's readable text: the returned value (a string verbatim,
anything else as indented JSON up to 40,000 bytes and 1,500 lines and as compact
JSON above that), then a blank line, `Output:` and the console output. An
offset inside a character moves back to its start. Each reply is one line and
the next piece of the text:

```text
Bytes 50,960 to 93,411 of 93,411 (end)
…
```

While more follows, the line ends with `Read on: codemode({…})` instead. An
offset at or past the end gets a normal reply that says so. A failed run's
console output can be read in the same way.

Reading starts no program, opens no run scope, needs no concurrency slot and
stores nothing. It works for 24 hours after the run ended, and only for the
caller that ran the program: the same agent, or the same worker scope. Any
other caller, an unknown ID and an expired run all get `run_not_found`. A
program that is still running gets `run_not_finished`. A call has either `code`
or `run_id`, and `limits` and `description` go only with `code`; anything else
is refused with `invalid_request`.

A call pinned to an earlier definition of the tool still runs, but its caller
may not know `run_id`. Its line ends with `Return less to see it whole.`

The limit is 1 MB, exactly 1 MiB (1,048,576 bytes): a return value over 1 MiB of JSON is not kept. The run is `completed` all the
same, and the line under the status says `The program finished and its tool
calls ran. Its result has 2,955,615 bytes; results over 1 MiB are not kept, so
return less to see it.` Reading on gives the same sentence and the console
output. `structuredContent.value` is then `{"omitted": true, "original_bytes": n}`,
beside `partial: true` and a `result_not_kept` warning.

## Size bound

The entire serialized result, including machine data and JSON escaping, is
strictly **under 3 MiB**. A page of `late_results` ends early, with
`more: true`, before its entries would pass that size together.

If the machine data doesn't fit beside the text, the largest reducible machine
fields (such as call summaries, provider detail or output) are replaced one at
a time with `{"omitted": true, "original_bytes": n}`. `original_bytes` counts
the field's original serialized JSON bytes. An oversized error message may be
replaced, but its code is preserved. The model text gains one line:
`Structured fields were omitted for size.` Run id, status, termination reason,
error code, specific budget and existing budget accounting are never omitted.
Size reduction never changes a successful run into an error: the program may
already have made writes, and reporting a failure could encourage unsafe
retries.

See [operations](ops.md#results-and-long-calls) for late-result custody,
retention, withdrawal and scope closure.

## Call outcomes

Per-call outcomes include `ok`, `denied`, `consent_unavailable`, `tool_unavailable`,
`error`, `refused`, `outcome_unknown`, `cancelled` and `withdrawn`. `cancelled` means the
call was never sent. `withdrawn` means it was sent and held, but the provider proved
its action never started (by `tool.withdraw` or a late `not_started` entry). Dispatch
and entry timestamps remain recorded. A started action or an uncertain withdrawal
stays `outcome_unknown`; basal never resends it. Held replies are interim, not values:
the program resumes only on a final late result. Onward content results return
`structuredContent` when present, otherwise their joined text parts; `isError: true`
rejects the promise.

## When nobody answers

When the runner reports that a person stopped the program, basal passes the
reason to the providers it is still waiting for so they can close their approval
cards if they support it.
A timeout or a lost connection alone does not tell providers that a person stopped.

A run waits for people for 10 minutes altogether. After that basal takes back the
calls that still wait for one (`tool.withdraw`), and the provider's word decides
what the program reads:

| The provider says | What the program gets |
| --- | --- |
| The call never ran | An error with `code: "person_not_answered"` and outcome `withdrawn`; its message says that the 10 minutes are used up |
| The call was done after all | Its result |
| It can't say | An error with `code: "outcome_unknown"`: look before calling again |

A model call that never ran costs nothing; one the provider can't speak for keeps
its reserved cost. A program can catch the error and go on with the rest. A later call that needs a
person ends the same way at once. The provider may leave the question open for the
person; a yes then counts for the next call, if the provider keeps it. Runs before
this rule ended with the status `budget_exhausted:person_wait`.

## Consent, then a fresh call

Basal decodes held replies with tool-provider 0.13.0 only when that specific tool
opts into `result_format: "tool-result/v1"`. A route capability is not a format guess:
legacy tools retain their original JSON bodies. If a provider catalog is unreadable,
admission drops that provider's tools with a retry-may-succeed warning and the run
starts with its other tools; there is no guessed raw fallback. `consent`, `login_handoff`,
`login_capture` and unknown well-formed held reasons all keep the await pending.
Transient transport failures retry custody reads, not tool actions; a reconnect
reopens only the same run-scoped custody route. Definitive scope end still ends
the unanswered call as unknown.

Cerebellum does not execute an approval-gated action after the person wait: the
page, coordinates or other state may have changed. Approval instead arrives as
`not_started` with provider detail `{consent: "approved"}` (Cerebellum's other values are `denied`, `withdrawn` and `expired`). Basal records
`withdrawn` and rejects the promise with `error.code === "not_started"` and that
object in `error.detail`. The grant is now active, so the program can choose a new
call without a second approval card. Denial is a terminal refusal; do not treat it
as approval. Login handoff and capture settle with their actual result.

For example, if `browser_use` is in the admitted catalog, take a fresh snapshot
rather than replaying old coordinates:

```js
let view;
try {
  view = await tools.browser_use({action: "snapshot"});
} catch (error) {
  if (error.code !== "not_started" || error.detail?.consent !== "approved") {
    throw error;
  }
  // This new call observes the current page under the newly approved grant.
  view = await tools.browser_use({action: "snapshot"});
}
return view;
```

Every explicit call has a new journal position and call key. Basal never retries
the original action automatically. One provider intake worker serves every run
holding calls there; final results and their acknowledgements are coordinated
across runs, so one run ending cannot interrupt another.
