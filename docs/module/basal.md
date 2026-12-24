# Automations

## Intro

Automations runs small scripts for your Fonsos, the AI partners you work with in CortexKit. An automation wakes on a schedule, at a set time, or when something happens in another module, does a bounded piece of work, and sends what it found to a Fonso. Automations also runs code programs: short JavaScript programs a Fonso or one of its workers writes to call several of its own tools in one step. Every script runs in a locked-down worker process and can only do what you approved.

## What it does

**Automations.** An automation is a script plus a manifest. The manifest says when the script runs and what it may touch. A script can run:

- on a schedule: a five-field cron expression, or an interval of at least 60 seconds;
- once at a set time, through the reminder template;
- when another module publishes an event, such as a pull request changing on GitHub.

The script sends its output to Fonsos as short messages. The manifest caps how intrusive a message may be: it can wake the Fonso, or wait until the Fonso picks it up later. If a scheduled run is missed while the computer is off, one catch-up run happens by default.

**Code programs.** A Fonso passes a short JavaScript program to the `codemode` tool. The program calls the Fonso's own tools with `await tools.<name>(...)` and returns one result, which saves many round trips. Each tool still allows, asks or denies each call as it would a direct call. A program gets 30 minutes of wall time, 10 seconds of CPU time, 200 tool calls and a $0.50 model budget. A result over 50 KB is cut, and the Fonso can read the rest in further calls.

Automations works with these modules:

- **Agent Coordination** confirms which Fonso is calling, opens the scope a code program runs in, and passes owner notices to Fonsos.
- **Approvals** shows approval and decision cards.
- **Credential Vault** releases keys for authenticated web requests.
- **Service Connections** publishes the GitHub events many automations listen to.
- **Agents and Projects** confirms which project and workspace a Fonso leads, and knows the folders of your projects.
- **Message Bus** carries events and notices.
- **Model Runner** serves the model tools a code program can call.

## How to use it

### Create an automation

A Fonso writes a script file and a manifest file, then calls the `flow` tool:

```json
{ "action": "install", "script_path": "flows/digest.js", "manifest_path": "flows/digest.json" }
```

Automations reads the exact bytes of both files, runs a dry run with captured calls, and asks for approval. The `flow` tool's actions are:

| Action | What it does |
| --- | --- |
| `install` | Submit a script and manifest for approval. |
| `dry_run` | Preview an automation over a window, such as `6h`, or with a sample trigger. Nothing live happens. |
| `disable` | Pause one of the Fonso's automations. |
| `enable` | Resume an automation the Fonso paused itself. |
| `list` | Show the Fonso's automations, and the templates with their settings. |
| `instantiate` | Create or extend a watch from an approved template. |
| `end` | End one of the Fonso's template watches. |
| `events` | Discover the events you can name in a flow trigger, optionally filtered by exact `module` ID. |

Call `{"action":"events"}` to list event names, versions, summaries when provided, and filter headers from the modules on this computer. For events with a declared body schema, the text lists required top-level members with their types and enum values; `structuredContent.modules[].events[]` includes the full JSON Schema as `body_schema`. In your [manifest trigger](../manifest.md#trigger), add an entry to `trigger.events` with `module`, `name`, and `version`; use the listed headers as keys in the optional `match` object. Body schemas help you write [dry-run samples](../script.md#module-event-triggers). This lists declarations only: access to event bodies is still checked by the publisher at fetch time (`events_get`).

### Approve an automation

A new automation, or a new version of one, needs approval before it runs. Automations sends an approval card to Approvals, and you answer it on your phone or desktop. The card says what the automation does, when it runs, what it may read and send, and what the dry run did. Approval covers those exact bytes. A changed script or manifest is a new version, and its card says what changed. If you decline, the Fonso can only ask again with a new version.

No card is needed when your settings allow it. With the default settings, a Fonso can install an automation for itself without a card when:

- it sends only to that Fonso;
- it declares no secrets;
- every web host it fetches from is on your allowed list, which starts empty.

An automation for a workspace needs a card unless you change `/flow_install/workspace`. An automation for everyone, one with fixed recipients, or one that uses a secret always needs a card.

### Use a ready-made template

You approve each template version once. After that, any Fonso creates its own watches from it without a card. A watch sends only to the Fonso that created it and expires after at most 365 days.

| Template | What it does |
| --- | --- |
| `cortexkit--flow-remind-at` | Wakes the Fonso once at a set time. |
| `cortexkit--flow-watch-file` | Checks a file in one of your projects on this computer for existing, containing some text, or lacking it. |
| `cortexkit--flow-watch-git` | Checks a git repository in one of your projects on this computer for a branch or tag, or a new commit whose subject matches some text. |
| `cortexkit--flow-watch-github` | Wakes the Fonso when a GitHub pull request or issue is merged, closed or changed, or a release is published. |
| `cortexkit--flow-github-repo-events` | Keeps a running digest of one GitHub repository's activity. |
| `cortexkit--flow-review-findings` | Wakes the Fonso for review comments on one repository's pull requests. |
| `cortexkit--flow-github-ci-watch` | Reports failed CI jobs and finished runs. |

Older names without `cortexkit--flow-`, such as `remind-at`, still work; the
reply names the current one. For example, a Fonso sets a reminder like this:

```json
{
  "action": "instantiate",
  "template": "cortexkit--flow-remind-at",
  "params": { "note": "Check the release rollout", "at": "2027-01-01T09:00:00Z" },
  "expires_in": "30d"
}
```

The GitHub templates need a GitHub key under Sign-ins & keys. The repository must belong to one of the Fonso's projects, or to its GitHub bot. A Fonso with a GitHub bot is better off: without one it writes on GitHub under your name, and its own comments wake it, too.

### See, pause, resume and remove automations

Open the Automations screen in the app. It lists your automations. Open one to see its manifest, approvals and recent runs. You can:

- **Pause** an automation. It does not run until you resume it.
- **Resume** a paused automation.
- **Remove** an automation. Its history is kept. To bring it back, the Fonso installs a new version.

A Fonso can pause its own automations, but it can only resume one it paused itself.

## Features

Every script runs in a separate worker process. The worker can only exchange messages with Automations; every effect on the outside world is a request that Automations checks and carries out. Before a worker sees any code, Automations checks that it reports the confinement your system requires, and stops it if not.

| System | Worker confinement |
| --- | --- |
| Linux | A seccomp allowlist of system calls, plus a Landlock ruleset that grants nothing. A call outside the allowlist ends the worker. |
| macOS | A deny-by-default Seatbelt profile that blocks files, network and process launch. The worker is signed with the hardened runtime. A refused call fails, and the worker keeps running. |
| Windows | An AppContainer token with no capabilities, lowered to untrusted integrity before any code runs, inside a single-process job. File opens, network access and child processes are denied. |

Each run also has a deadline, 10 minutes by default, and CPU and memory budgets.

## Security

**What scripts can reach.** A script has no files, network or other modules of its own. Every call goes through the parent process and is checked against the manifest you approved. File reads, git reads and web requests work only for the paths, repositories and hosts the manifest names. Web requests use HTTPS, and private or local network addresses are refused. Calls to other modules work only for the operations the manifest names.

**What it stores.** Automations keeps a store (a SQLite database) and a run log in its data folder, `<data_home>/cortexkit/basal/`. The store holds automations, their approvals and run summaries. The run log records each call a run makes, so a run can recover after a crash without repeating its calls. Run summaries are kept for 90 days, and code program runs for 24 hours.

**What needs approval.** New automations and new versions need a card unless your settings allow them. Each template version needs its own card. Anything that uses a secret always needs a card.

**Secrets.** A manifest can name a secret for authenticated web requests. When the request is sent, Automations fetches the key from the Credential Vault, adds it to the request header, and clears its own copy afterwards. The key is never stored or shown to the script. The run log keeps a placeholder, and a key echoed back in a response is replaced before the script sees it.

**Known limits.** When Automations cannot confirm whether a call took effect, it never resends it on its own. The run waits until you settle the call. On macOS and Windows, a subverted script engine could start extra threads inside its worker; they end when the worker ends.

## Settings

These settings decide when a new automation can skip the approval card. Changes apply at once. Stored together, the defaults look like this:

```json
{ "flow_install": { "self": "allow", "workspace": "ask", "persona": "allow", "net_hosts": [] } }
```

### `/flow_install/self`

**Own automations.** Whether a Fonso asks you (with a card) before it installs an automation that sends only to itself. Values: `allow` (Don't ask) or `ask` (Ask me first). Default: `allow`. Set it to `ask` to review every automation a Fonso makes for itself.

### `/flow_install/workspace`

**Workspace automations.** Whether a Fonso that leads a project asks you (with a card) before it installs an automation for that project's workspace. Values: `allow` (Don't ask) or `ask` (Ask me first). Default: `ask`. Set it to `allow` if you trust your project leads with shared automations. If Automations cannot confirm the Fonso leads a project there, it still asks.

### `/flow_install/persona`

**Persona automations.** Whether you're asked before automations named by the persona of a Fonso start. Values: `allow` (Don't ask) or `ask` (Ask me first). Default: `allow`, which skips the card only for versions within the [persona approval limit](../packages.md#persona-approval). Set it to `ask` to review new versions instead. Previously approved versions stay approved.

### `/flow_install/net_hosts`

**Websites reachable without approval.** Exact host names, such as `api.example.com`. An automation that fetches only from listed hosts can still skip the card under the `self` or `workspace` setting. Default: empty, so any automation that fetches from the web needs a card. `example.com` does not cover `sub.example.com`. Add hosts your Fonsos use often and you trust.

## Commands

Automations has no `ck` commands of its own.

## Troubleshooting

`ck doctor` looks for four problems of Automations: a store that a newer build has upgraded, a missing worker program, a damaged record of unfinished runs, and, with a full check, a damaged store. For each it says what to do. When Automations is unhealthy, its health shows one of these summaries:

| Summary | Meaning |
| --- | --- |
| Starting up: opening its store | It just started. This clears by itself. |
| Could not open its store; restarting | The store failed to open, so the module restarts. |
| Shutting down | The module is stopping. |
| Store error; restarting to recover | A storage error occurred, so the module restarts to recover. |
| Cannot start automation workers, so automations may not run | No worker process could start, so no script runs. |
| This computer's service refuses the permissions of 2 automations, so they cannot act | The CortexKit service doesn't give Automations its rights. Run `ck upgrade` to install the newest one. |
| Event reader stopped and is retrying; event-triggered automations may be delayed | Events are not arriving for now. It retries by itself. |
| Message bus unreachable for 5 minutes | Automations cannot reach the Message Bus. The time grows until it is back. |

**The record of unfinished runs is damaged.** Automations keeps every unfinished run in the folder `run-log` in its data folder, and does not start when a file in it is damaged. `ck doctor` names the folder. Run `ck module stop basal`, move the folder somewhere else, and run `ck module start basal`. Keep the moved folder: it is the only record of what those runs had done. Automations starts with a new folder. An automation that had an unfinished run does not run again until that run is cancelled or started anew, as described in [Resolving history_lost](../ops.md#resolving-history_lost). Before you start one anew, check what it had already changed.

**An automation is waiting for approval.** Look for its card in Approvals. If the card expired or Approvals was unavailable, the Fonso installs again to raise a new card.

**An automation keeps failing.** After three failed runs in a row, the Fonso that owns it gets a notice, and another when a run succeeds again. The automation stays on. Open it in the Automations screen to see the failed runs.

**An automation was paused on its own.** An automation that keeps hitting its rate limits is paused. Its owner gets a notice, and you get a card to turn it back on. Find out why it runs so often before you resume it.

**A call's outcome is unknown.** If a call that changes something loses its reply, Automations does not know whether it took effect. The run stops and you get a card with four choices:

- leave it unresolved for now;
- it was not applied: send it again;
- it was applied: continue, telling the script the result is lost;
- cancel the run.

Check the other system first. Choose "not applied" only if you are sure the call did not happen.

**An automation does not trigger on events.** Check that:

- the automation is not paused or removed;
- the health summary does not report a stopped event reader or an unreachable Message Bus;
- the event came after the automation was first approved, because earlier events never trigger it;
- the event matches the automation's filters, such as the repository name;
- for GitHub events, there is a GitHub key under Sign-ins & keys, and the repository belongs to one of the Fonso's projects or to its GitHub bot.
