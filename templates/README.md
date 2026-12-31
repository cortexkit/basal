# Watches and reminders

Except for the packages `board-tidy` and `mail-address`, each directory is a flow template:
register its exact `manifest.json`
and `flow.js` bytes with `package.register`, approve that version once, then
create watches with `flow.instantiate`. Each instance writes only to the agent
that created it. The four one-shot watches/reminders use `wake` and best-effort
resolve waits naming their flow as `met` when the condition is satisfied, or
`failed` when a terminal condition makes success impossible. Resolution is
awaited after the digest and before end, so a stuck resolution cannot lose the
notification. `github-ci-watch` and `github-repo-events` are standing watches,
described below. `remind-every` is a standing reminder. There are no model
calls or script-side network fetches. Template versions have their own approval
card; instances do not go through ordinary flow-install approval.

Once `remind-at` has moved to the catalog, `flow.instantiate` accepts both
`remind-at` and `cortexkit--flow-remind-at`. An instance started with the old
name reports the catalog id and the original name in `moved_from`.

## `board-tidy`

A persona pins this package for one instance per agent, not an agent-created
watch. It checks that agent's board and deliveries every five minutes and
sends reminders only to that agent. Unlike global `board-hygiene`, it has no
global board-owner lookup: peers hear about overdue waits only through
`board.waits_on_me`. It changes nothing on any board. See the
[package documentation](../docs/packages.md#board-tidy).

## `mail-address`

This package runs as one instance per agent, for agents whose person chose an
email address in Browser and Computer Use. Every five minutes it asks that
module's `mail_address_new` tool how many emails are new since a stored cursor
and wakes only its own agent. Strangers decide when mail arrives, so notices are
limited to one per 30 minutes and 20 per 24 hours; mail in between is counted
into the next one. A notice is sent before the cursor is saved, so a failed run
can repeat one but never lose mail. The script stores no address. The catalog
package requires the capability `cap/mail.address@1`, so computers without the
tool skip it.

## Optional end dates

New copies of `daily-check-in` (from version 5), `github-repo-events` (9),
`github-ci-watch` (6), `review-findings` (6) and `remind-every` (1) can run
until stopped.
Omit `expires_in` for that behavior or specify a duration to set an end date.
This needs Automations 0.1.3 and an Agent Coordination version that supports
copies without end dates. Existing copies keep their dates.

## One-shot watches and reminders

The four one-shot templates require `note`: a string of at most **4096 UTF-8 bytes**, without
control characters. The digest body is exactly that note, including for a
stopped watch. The short title explains what happened or why the watch stopped.
`data.params` contains the other parameters; `data.observed` records the result.
The note is not duplicated in metadata. Metadata strings are shortened if
needed to keep canonical `data` within 8192 bytes and the whole item within
16384 bytes. `data.truncated` names each shortened field and its original UTF-8
byte length. Oversized links are omitted rather than shortened and marked too.

Every declared parameter is required, even if a particular condition ignores
it. Each template allows at most 100 live instances per agent and an
`expires_in` of at most `365d`; watches expire even when they never fire.
For the one-shot watches, transient check errors leave the watch live for its
next trigger. Permanent configuration or access failures produce a stopped
item and end the watch.
Capture-mode `flow.dry_run` accepts sample parameters and makes no live calls;
captured reads cannot prove that a condition is met.

## `watch-file`

Checks one canonical `path` in a [registered project](../docs/templates.md#project-folders)
on this computer, using only `fs.stat` and `fs.read`. Symlink escapes are refused.

| Parameter | Meaning |
| --- | --- |
| `path` | File or future file path in a project folder. |
| `condition` | `exists`, `contains`, or `lacks`. |
| `text` | Case-sensitive literal substring, at most 1024 UTF-8 bytes. Ignored for `exists` (pass `""`). Empty text for `contains` or `lacks` stops as misconfigured. |
| `every` | Check interval, from `5m` through `1d`. |

A missing file never satisfies `lacks`: the file must exist and be readable.
`exists` requires only a successful stat, so it also detects directories.
Content checks stop for a non-file target. Oversized files (the read cap is
106 KiB), non-UTF-8 contents, and temporary read errors retry: the contents may
change. A denied path, including one whose folder no longer belongs to a
project, or a malformed built-in argument stops the watch.

Example values:
`{"note":"Review the generated report","path":"~/projects/site/report.txt","condition":"contains","text":"READY","every":"5m"}`.

## `watch-git`

Checks one canonical Git `repo` in a [registered project](../docs/templates.md#project-folders)
on this computer, using only Git read built-ins.

| Parameter | Meaning |
| --- | --- |
| `repo` | An existing Git repository in a project folder, or the project folder itself. |
| `condition` | `ref_exists` or `commit_matching`. |
| `ref` | Branch, tag, or commit ref, such as `main`, `refs/tags/v1`, or `HEAD~1`. Required; `""` selects the current `HEAD`. Only ASCII letters, digits and `._/-~^@{}+` are accepted, and a nonempty ref cannot start with `-`. See [Git built-ins](../docs/builtins.md#git). |
| `pattern` | Case-sensitive literal substring, at most 256 UTF-8 bytes, matched against **commit subjects**, not bodies. Ignored for `ref_exists` (pass `""`); an empty pattern for `commit_matching` matches any new commit. |
| `every` | Check interval, from `5m` through `1d`. |

The watch checks once as soon as it starts, in its
[creation run](../docs/templates.md#creation-runs), and then at every interval.
A ref that exists already wakes the Fonso at once. For `commit_matching`, the
creation run stores the starting commit in the instance's `kv`, also when an
ended watch is set again, and does not notify for pre-existing matching commits.
If Git or the ref can't be read at that moment, the first successful check
stores it. Later checks scan commits reachable from the current head but not the stored
baseline. A complete scan with no match advances the baseline to that head.
This uses commit ancestry, not author dates. Rewritten history or a lost
baseline stops rather than counting older history again. If exactly 500 new
commits are returned without a match, the scan may be incomplete: the watch
stops with a history-limit item rather than silently dropping a possible match.
A match among those 500 still fires normally. Missing refs retry; missing or
no-longer-authorized repositories stop. Other Git failures retry.

The digest identifies the commit SHA and repository. There is no commit URL:
the read built-ins do not expose remote hosting information, so the template
does not guess a GitHub address for a local repository.

Example values:
`{"note":"Start the release review","repo":"~/projects/site","condition":"commit_matching","ref":"main","pattern":"Release","every":"5m"}`.

## `watch-github`

Template version **10** asks Plexus to watch the GitHub item when the instance is
created. If Plexus already watches the repository for that kind of item, no new
poll is needed. Otherwise Plexus can poll a public repository for up to 30 days.
A successful setup is silent. If setup fails, the template wakes the creating
agent, resolves the wait as failed, and ends the instance.

The template accepts Plexus **v1** and **v2** `github_pr_changed`,
`github_issue_changed`, and `github_release_published` events. All subscriptions
bind a `repo` admission filter to the instance's `repo` parameter, so unrelated
notices create no run or body lookup. Basal fetches and verifies the body before
running the script. The script checks the notice's `repo` header case-insensitively
and also checks the repository and item kind in v2 bodies. V1 bodies are raw
GitHub items and cannot prove repository identity from the body alone. Access to
bodies remains scoped to the receiving flow.

| Parameter | Meaning |
| --- | --- |
| `repo` | `owner/name`, at most 200 UTF-8 bytes. |
| `kind` | `pr`, `issue`, or `release`. |
| `number` | PR or issue number, from 1 to 10000000. Ignored for releases (pass `1`). |
| `state` | `merged`, `closed`, or `any_change`. Ignored for releases (pass `any_change`). |

PRs count as merged when `merged` is true or `merged_at` is non-null; closed
means `state` is `closed` (including merged PRs). An issue cannot merge, so
`kind: "issue"` with `state: "merged"` stops as misconfigured on the creation run.
`any_change` wakes on the first event for the selected number; a release watch
wakes on its first matching repository release event. Basal does not admit
events published before the instance was first created, so it does not notify
for older releases. A valid `html_url` (v1) or `url` (v2) becomes a link to the
PR, issue, or release. After its message, a matching event asks Plexus to end
any outside watch, and then the instance ends. Without events the instance expires. A run has 12
hours, because its event doesn't come again: while Agent Coordination can't take
the message, the run waits and sends it later.

Example values:
`{"note":"The fix can ship now","repo":"owner/project","kind":"pr","number":42,"state":"merged"}`.

## `github-repo-events`

A standing digest for one GitHub repository, using Plexus **v2**
`github_issue_changed`, `github_pr_changed`, and `github_release_published`.
New issues, new pull requests, and comments by people wake the creating agent.
Pushes, bot comments, and releases appear in the digest without waking it.
Comment lines name the author and show GitHub's comment time in UTC, using the
edit time for edited comments. If the flow saw the comment more than ten minutes
later, it also shows when it saw it, and the comment's date if that was on
another day (UTC). If GitHub's comment time is unavailable,
it shows only when the flow saw the comment. A first-line excerpt is included
when available, except for excerpts containing only a hidden marker.

| Parameter | Meaning |
| --- | --- |
| `repo` | Exact `owner/name`, at most 200 UTF-8 bytes, matched case-insensitively. |

The repository must belong to one of the creating agent's projects, or be bound
to its GitHub bot. Otherwise Plexus refuses event body fetches with
`event_not_visible`.
When the instance is created, it asks Plexus through `github_read` whether
notices for the repository reach the agent, and wakes the agent with the reason
if they won't, or with the repository's present name if it was renamed on GitHub.
A refused question is ignored. After that the watch reads only
event bodies. It does not write to GitHub. It runs until stopped or until its
end date, if set.

Example values: `{"repo":"owner/project"}`.

## `remind-at`

Requires `at`: an RFC 3339 UTC timestamp, at most three fractional digits,
no more than `365d` ahead. Past timestamps are refused at creation. The reminder
can't be delivered any more once its lifetime is over, so basal lets it end no
earlier than 7 days after the requested time, or as late as `365d` allows. A
shorter `expires_in` is raised to that, and `expires_at` in the reply is the real
end. Any `expires_in` up to `365d` will do. The one-shot scheduler runs once when
due, or once after downtime (`missed: "once"`). The script writes the
note and requests its own end; basal also ends one-shot instances after the run
regardless of outcome. Unlike interval watches, a failed one-shot run has no
next scheduled check. So it has 12 hours: while Agent Coordination can't take the
message, the run waits and sends it later. If it fails all the same, or its
lifetime ends while a run waits to start, basal tells the owner at once. If the
computer was off for all of that time, there was no run, and only the event
`flow_instance_expired` says that the lifetime is over.

Example values:
`{"note":"Check the release rollout","at":"2027-01-01T09:00:00Z"}`.

## `remind-every`

Wakes only the Fonso that created it with the note at each scheduled time.
It catches up once after downtime and replaces its previous undelivered
notification. It does not read anything, change a board or repository, or resolve a
board wait. Each Fonso can have up to 20 live reminders, with an optional end
date for each.

| Parameter | Meaning |
| --- | --- |
| `note` | The message, at most **4096 UTF-8 bytes**, without control characters. |
| `at` | A five-field cron expression that selects a single minute and at most 24 runs a day. |
| `zone` | `local` (the default) or an IANA time zone such as `America/New_York`. |

Example values for every four hours: `{"note":"Check the release rollout","at":"0 */4 * * *"}`.

## `github-ci-watch`

A standing watch with no instance-approval card replaces `gh run list` pollers. It consumes Plexus
**v2** `github_ci_job_failed` and `github_ci_run_completed` events. Both use
`repo` and `branch` header admission filters; nonmatching notices create no run
or body fetch. Basal checks the fetched body bytes against the event's digest;
Plexus v2 supplies the same CI fields for webhook and polling sources. The script
independently checks the body's repository and branch using the same patterns. Headers are hints,
not authority. Unknown body branches match only an all-branches `*` watch.

| Parameter | Meaning |
| --- | --- |
| `note` | A short label, at most **1024 UTF-8 bytes**, preserved in full beside CI details in the body. |
| `repo` | Repository pattern, at most 200 UTF-8 bytes, ASCII-case-insensitive. Only `*` is a wildcard, including across `/`, e.g. `cortexkit/*`. |
| `branch` | Branch pattern, at most 256 UTF-8 bytes, case-sensitive; `*` watches all branches. |
| `main_branch` | Exact branch whose failures wake the owner, at most 256 UTF-8 bytes, e.g. `main`. Other branches use `piggyback`. |

Every failed/timed-out job reports immediately, without waiting for a roughly
45-minute workflow to end. Job IDs are deduplicated in instance `kv`, and each
attempt uses `ci:<repo>:<run_id>:<run_attempt>` as its `replace_key`. Further
failed jobs update the same undelivered digest item. A rerun gets a separate
item. The summary lists failed jobs; the body includes a short head SHA, the
note, and **test names unavailable**. V2 has neither step/test names nor a
workflow name on job events. Links include failed jobs and the run URL when
known, up to eight total (the run link takes the final slot if needed).

A `failure`, `cancelled`, or `startup_failure` run completion updates the item
to say the run finished red. Without reported jobs, it creates a “run failed
with no failed job reported” item. A `success` completion updates an already
reported attempt to “now green” with `silent`; an unreported green is ignored.
Notices can arrive out of order: a failed job that arrives after its attempt's
completion is added to the item, which keeps its conclusion and never wakes for
it.
Null conclusions and branches are displayed as `unknown`, never green. An
unknown conclusion on a run completion reports uncertainty rather than success.

State expires after about 14 days relative to the newest event `completed_at`;
older late deliveries are ignored. A 48,000-byte state cap also evicts oldest
attempts during bursts or when timestamps are unknown. If the run identity is
unknown, events are deduplicated by event key and use a plain digest rather than
merging unrelated attempts. Keys too large for core's 200-byte replacement
limit also use a plain digest. Unsupported replacement falls back to an
explicit plain write; it may therefore append instead of updating. The watch
never ends itself. It runs until stopped or until its end date, if set.

Example values:
`{"note":"Watch CI for the release","repo":"cortexkit/*","branch":"*","main_branch":"main"}`.
Capture-mode `flow.dry_run` can supply a synthetic v2 event with headers and the
normalized body; no live lookup or sink delivery occurs.
