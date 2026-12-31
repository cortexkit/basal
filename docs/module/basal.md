# Automations

## Intro

With Automations, your Fonsos can keep an eye on things and remember dates while you do something else. A Fonso is an AI partner that you work with in CortexKit. You tell it in the chat what you want, for example "Remind me on Friday at nine to check the release" or "Tell me when this pull request is merged". The Fonso sets up an automation for it, and you see all of them under **Automations** in the Alfonso app.

## What it does

An automation is a small script that runs by itself on your computer. It does one bounded piece of work and sends what it found to a Fonso. It can run:

- regularly, for example every weekday at nine or every five minutes;
- once at a set time, as a reminder;
- when something happens, such as a new comment on GitHub.

Each automation states when it runs, what it may read and change, and whom it may write to. It can't do anything beyond that. If your computer was off when a regular run was due, the automation runs once after the computer is back on, however many times it missed.

Your Fonsos also use Automations to do many steps of a task in one go. You don't need to set anything up for that. A Fonso may do no more this way than otherwise, and it asks you in the same cases.

## How to use it

### Ask for a reminder or a watch

Say it in the chat with your Fonso. These come ready-made. Name the project or the repository if the Fonso can't know which one you mean.

| What you want | What to say, for example |
| --- | --- |
| A reminder at a set time | "Remind me on Friday at nine to check the release." |
| Word when a file in one of your projects exists or contains some text | "Tell me when `report.csv` shows up in the project Garden." |
| Word when a branch, tag or commit appears in a project's Git repository | "Tell me when the tag for version 2 is there in the project Garden." |
| Word when a pull request or issue on GitHub changes, or a release comes out | "Tell me when this pull request is merged." |
| Regular news from one GitHub repository | "Keep me up to date on what happens in this repository." |
| Review comments on a repository's pull requests | "Look at new review comments as they come in." |
| Failed checks on GitHub | "Tell me when a check on this repository fails." |

You approve a ready-made automation once. Then each Fonso can use it for itself. If you remove a watch or reminder, [bringing it back](#see-pause-and-remove-automations) can require your approval again.

A watch ends when its job is done or its time is up. A template can also allow a watch to run until you stop it. Both the template and Agent Coordination on the same computer must support this. Updating doesn't remove an existing end date.

The regular news, the review comments and the failed checks need a repository that belongs to one of the Fonso's projects, or to its GitHub bot. For these, CortexKit's GitHub app is enough, and so is a GitHub key under **Sign-ins & keys**. The same goes for one pull request or issue in such a repository. You need a key to wait for a release, or for anything in a repository that isn't one of the Fonso's projects. A repository outside its projects must be public, and the Fonso can wait there for at most 30 days. The regular news checks its repository when it starts, and the Fonso hears at once if nothing will come. All of them work better with a GitHub bot: without one, the Fonso writes on GitHub under your name, and is told of its own comments, too.

### Ask for something of your own

Describe what should happen and when: "Every Monday morning, look for open pull requests without a review and send me a list." The Fonso writes the automation and tries it out without changing anything. If it needs your approval, you get a card.

A Fonso that manages others can have a daily check-in, which comes on weekdays at nine unless you want another time. Tell the Fonso another time or other days, and it changes its check-in.

### Approve an automation

The request arrives as a card in the Alfonso app, and on your phone if you paired one. While something waits for you, a colored **Approvals** button stands at the top right of the window. Click it, or press ⇧⌘P on macOS and Ctrl+Shift+P on Windows and Linux. On the iPhone, tap the notification, or the bell at the top right.

The card says what the automation does, when it runs, what it may read and send, and what the trial did. Your approval covers exactly that version. When the Fonso changes the automation, you get a new card that says what's different. If you decline, that version never runs. The Fonso hears your answer the next time it's active.

If you decline an update, the automation goes on as before, and you aren't asked about that update again; the next question comes with a newer version. If you want the update after all, and the automation belongs to a persona or an ability, turn that off where you turned it on, and on again: then you get a new card.

By default, an automation that only reads from CortexKit and reports back to the Fonso that made it can start without a card. You can require approval for these automations or allow specific websites in [Settings](#settings).

An automation that uses files on your computer, changes something through another part of CortexKit, uses a saved key, spends money on AI models or works for all Fonsos always needs approval. If you chose **Don't ask** but a card still appears, look under **Why you're asked**. For example, the automation may need a website that isn't on your list.

### See, pause and remove automations

In the sidebar of the Alfonso app, open **Automations**. On the iPhone, tap the menu button at the top left, then **Automations**. A reminder shows the first words of its note. A watch shows the file, repository or GitHub item it watches. Pick an automation to see what it may do and how its last runs went.

- **Pause:** press **Pause**. It stops at once, even in the middle of a run, and stays off until you press **Resume**. Its Fonso can't turn it on again. You can also ask the Fonso that owns it, "Pause the automation that watches my releases." Then the Fonso can turn it on again too.
- **Resume:** if a reminder fell due while paused and hasn't expired, **Resume** sends it right away. A repeating automation starts again at its next scheduled time. It skips runs it missed while paused.
- **Remove:** press **Uninstall** in its details, and once more to confirm. The automation stops. Its history stays for a while. An automation that belongs to a Fonso's persona or to an ability has no **Uninstall** there. It goes when you turn that off.

If the same Fonso sets up the same kind of watch again for that file, repository or GitHub item, it stays paused until you approve it. Changing the note, interval or condition doesn't change this rule. For a reminder, both the time and the text must match. Check the settings on the card before you press **Resume**. If the Fonso brings back an automation it wrote itself, you get a new approval card.

## Features

- **It runs while you're away.** An automation needs neither an open chat nor the Alfonso app, only your computer.
- **It wakes a Fonso only when there's something to say.** Each automation states whether its messages may wake the Fonso or wait until it's active again.
- **It survives a restart.** After a crash or a restart, an interrupted run goes on where it stopped, and it doesn't make a change twice.
- **It has limits.** Each run has a time limit, 10 minutes unless the automation states another, and limits for processor time and memory. An automation that uses AI models also has a spending limit for each run, and the card shows it.

## Security

**What an automation can reach.** Only what it states, and what its card shows when it needs your approval: certain folders, websites and actions. Automations checks each step. The script itself has no way to your files, the network or other programs, and your operating system enforces that. Websites are read over encrypted connections only, and addresses in your home or office network are refused. If this computer's network settings name a proxy, as in many company networks, websites are read through it. The proxy then looks up the website's address, and Automations can't always check it. It still sends nothing before the website has proved its name.

**Your keys.** An automation never sees a key. When it reads a website with one of your keys, Automations adds the key to that one request and forgets it. If the website sends the key back, Automations takes it out before the automation sees the answer.

**After undoing an update.** If undo restores an older copy of your automations, the vault can still list a key permission for an automation that disappeared. A new installation cannot use that permission, even with the same name and version. Restoring the original installation from a backup could make the permission usable again.

**What stays on your computer.** Your automations, your approvals and short records of the runs. Records of runs are deleted after 90 days, and those of a Fonso's own programs after 24 hours.

**When it isn't clear whether something happened.** If the connection breaks while an automation changes something, Automations doesn't simply try again, because it could happen twice. You get a card and decide.

## Settings

These settings decide which automations need no card from you. In the Alfonso app, open **Settings**, then **Automations**. They stand under **Automation approvals**, with the names in bold below. The headings are their names in the settings file. Changes apply at once. For an automation you removed, see [Remove](#see-pause-and-remove-automations).

### `/flow_install/self`

**Own automations.** Whether a Fonso asks you before it installs an automation that only reads from CortexKit and reports to that Fonso. For one that can do more, such as using files or spending money on AI models, you're asked in any case. Values: `allow` (Don't ask) or `ask` (Ask me first). Default: `allow`. Choose "Ask me first" to look at every automation yourself.

### `/flow_install/workspace`

**Workspace automations.** Whether a Fonso that leads a project asks you before it installs an automation for the project's whole workspace. Values: `allow` (Don't ask) or `ask` (Ask me first). Default: `allow`, as in Balanced. If Automations can't confirm that the Fonso leads a project there, it still asks.

### `/flow_install/persona`

**Persona automations.** A persona sets a Fonso's instructions and tools, and it can bring automations along. This setting decides whether you're asked before they start. Values: `allow` (Don't ask) or `ask` (Ask me first). Default: `allow`. Even then you're asked about one that may do more than the [limit for personas](https://github.com/cortexkit/basal/blob/main/docs/packages.md#persona-approval) allows. What you approved before stays approved. An automation that a persona from the Catalog brings is approved with the persona's installation, whatever you choose here. You're asked separately for each Fonso only if it uses a key, reads a website or files, uses AI models, reaches other Fonsos, or changes something outside Agent Coordination, for example on GitHub.

### `/flow_install/net_hosts`

**Websites reachable without approval.** Exact names of websites, such as `api.example.com`. An automation that reads only these websites can do without a card, if the settings above allow it. Default: none, so every automation that reads a website needs a card. `example.com` doesn't include `sub.example.com`. Add only websites that you trust.

## Commands

Automations has no commands of its own. To check it, run `ck doctor` in a terminal on the computer where CortexKit runs.

## Troubleshooting

**An automation is waiting for approval.** Press **Approvals** at the top right of the Alfonso app and look for its card. The card of an automation that uses a key expires after a day. If you haven't answered it by then, a new one appears by itself, unless you have uninstalled the automation or the Fonso has changed it since. While its Fonso is archived, the new card appears when you bring the Fonso back. If you find no card, for example because the key has been deleted, tell the Fonso: "Please set up that automation again." If you removed that automation before, there may be no card: it can come back paused under **Automations**. Press **Resume** there to start it.

**A Fonso moved to another computer, and an automation doesn't run there.** Update Automations on both computers before a move. A Fonso's automations move with it, with their settings, what they stored and any pause of yours. Give them a few minutes. What happens then depends on the automation:

- **One from the Catalog,** such as a reminder or a file watch, goes on by itself, also if this computer has a newer version of it. A run that fell due during the move is made up for. If the Catalog package isn't installed on this computer, install it there.
- **One that the Fonso wrote** has to be allowed on the new computer too. If your settings allow it, it starts without a word. Otherwise you get a card. If you decline it, you aren't asked again.

Its Fonso gets a message about the ones that still wait after a few minutes. You can also open one under **Automations**: it says why. If you update Automations before Agent Coordination, this message comes after the update of Agent Coordination, if that is within a week of the move. Often something is missing on the new computer, such as a folder, a project or a CortexKit module. Put it there, and Automations tries again by itself within an hour. A file or Git watch also needs its project: until you have added that on the new computer, the watch waits. A file watch keeps the full path of its file, with every folder in it. If the file is somewhere else on the new computer, tell the Fonso: "Please set up that file watch again for the new place."

If an automation has waited for more than a week when it can start again, it doesn't make up for the runs it missed. A reminder whose time is more than a week past doesn't come any more, and its Fonso is told that it has expired.

**A Fonso can't be moved or archived because of an automation.** If an automation is waiting for approval, open **Approvals**, answer its card and try again. Or open the automation under **Automations** and press **Uninstall**. If the Fonso has a watch without an end date, update Agent Coordination on the receiving computer before moving the Fonso or restoring its archive.

**An automation keeps failing.** Its Fonso normally gets a message after three failed runs in a row and another when it works again. For an automation that runs about once a day, the first message comes after the second failure. For a one-time event, such as a reminder or a merged pull request, it comes after the first failure. The Fonso also hears about the first failure if the vault says a saved key is unavailable for this request (`not_found`) or has been replaced (`credential_replaced`). Open the automation under **Automations** to see what went wrong, or ask the Fonso to look into it.

**An automation could not use a saved key.** If the failure says `not_found`, ask the Fonso to check what the automation requested and whether it has permission for that request. The code doesn't say that the key was deleted or replaced. `credential_replaced` means the saved key was replaced. If you want to restore access for an automation that your Fonso wrote, ask it to submit a higher version for approval, not the same version again. If the automation comes from the Catalog, its version is set by the Catalog.

**The computer was off or asleep when a reminder was due.** The reminder comes once the computer runs again, if that is within a week. A reminder that you set almost a year ahead can have less time. After that, it doesn't come any more.

**An automation was paused without you.** That happens to one that runs far too often. Its Fonso gets a message, and you get a card to turn it on again. You can also press **Resume** under **Automations**. Find out first why it ran so often.

**A card asks whether something happened.** The connection broke while the automation changed something. Look at the place in question first, for example on GitHub. Then choose:

- **Send the call again,** only when you're sure that it didn't happen;
- **Continue as applied,** when it did happen;
- **Cancel the run,** to end this one run;
- **Leave it unresolved,** if you don't want to decide. This has the same effect as no answer.

If nobody decides within a day, this run ends, its Fonso gets a message, and the automation goes on. Its next run may do the same step again. Something that comes only once, such as a reminder, just ends.

**An automation doesn't react to GitHub.** Check that:

- it isn't paused;
- GitHub is connected, with CortexKit's GitHub app or with a GitHub key under **Sign-ins & keys**. Waiting for a release, or for anything in a repository that isn't one of the Fonso's projects, needs the key;
- the repository belongs to one of the Fonso's projects or to its GitHub bot, unless the Fonso waits for one pull request, issue or release;
- the repository still has the name that it had. If you renamed it on GitHub, ask the Fonso to set up its GitHub automations again with the new name;
- what you're waiting for happened after you set up the automation. Earlier events don't count.

**You installed CortexKit again.** If its data was kept, your automations come back with it, and one that was due in the meantime runs once then.

**You restored this computer from a backup.** Automations may then repeat what they did after the backup was made, for example send a message or change a file once more.

**`ck doctor` says that the record of unfinished runs is damaged.** Automations stays on, but doesn't run automations, because that record is the only proof of what an interrupted automation had already changed. `ck doctor` names the folder. In a terminal:

1. Run `ck module stop basal`.
2. Move the folder `run-log` to another place, and keep it.
3. Run `ck module start basal`.

An automation that was in the middle of a run doesn't run again by itself. Check what it had already changed. Then uninstall it under **Automations** and ask the Fonso to set it up again. Approve it, or press **Resume** if it comes back paused. If it has no **Uninstall**, turn it off where you turned it on, and on again.

**`ck doctor` says that Automations' database is damaged.** Automations stays on but doesn't run automations. It does not repair or delete the damaged database. To get going again:

1. Run `ck module stop basal`.
2. Move the folder `~/.local/share/cortexkit/basal` (on Windows `%LOCALAPPDATA%\cortexkit\basal`) to another place, and keep it.
3. If you have a known-good database backup, restore it using the backup's restore procedure. Don't restore the `run-log` folder.
4. Run `ck module start basal`.

Without a backup, Automations starts empty. Tell your Fonsos to set up again what they still need. An automation you turned on with a persona or from the Catalog comes back by itself; if it doesn't, turn it off where you turned it on, and on again.

**Automations itself has a problem.** `ck doctor` and the list of modules in the Alfonso app show one of these lines:

| What it says | What it means |
| --- | --- |
| Starting up: opening its store | It has just started. This passes by itself. |
| The database of Automations is damaged | Automations waits for you to restore a good database. Run `ck doctor`. |
| The database of Automations comes from a newer version | Update CortexKit so it can read the database. |
| The disk is full | Free some space. Automations tries again by itself. |
| Another copy of Automations has its database open | Wait for that copy to stop. This one tries again by itself. |
| Automations can't open its database | Automations tries again every 30 seconds. If this stays, run `ck doctor`. |
| Shutting down | It's stopping. |
| Store error; restarting to recover | It couldn't read or write its database, and it starts again. Check that the disk isn't full. |
| Cannot start automation workers, so automations may not run | The part that runs the scripts doesn't start. Run `ck doctor`. |
| This computer's service refuses the permissions of 2 automations, so they cannot act | CortexKit itself is too old for this version. Run `ck upgrade`. |
| Event reader stopped and is retrying; event-triggered automations may be delayed | Automations that wait for an event may run late. It retries by itself. |
| Message bus unreachable for 5 minutes | Automations can't reach the part of CortexKit that carries events. If this stays, run `ck doctor`. |

## For developers

**Writing an automation.** An automation is a JavaScript file and a manifest in JSON, which states when it runs and what it may use. [The manifest](https://github.com/cortexkit/basal/blob/main/docs/manifest.md) and [what a script can call](https://github.com/cortexkit/basal/blob/main/docs/script.md) are described in the repository. A schedule is an interval of at least 60 seconds or a five-field cron expression.

**The `flow` tool.** Fonsos manage automations with it:

| Action | What it does |
| --- | --- |
| `install` | Submits a script and its manifest. |
| `dry_run` | Tries an automation over a time window, such as `6h`, or with a sample event. Nothing is changed. |
| `disable` | Pauses one of the Fonso's automations. |
| `enable` | Resumes one that the Fonso paused itself. |
| `list` | Lists the Fonso's automations and the ready-made ones, in short. With ids in `flow_ids`, it tells everything about those. |
| `instantiate` | Starts or extends a ready-made one. |
| `end` | Ends one that the Fonso started. |
| `events` | Lists the events of this computer's modules that an automation can wait for, with their filters and, where declared, the form of their content. |

**Ready-made automations.** Their names begin with `cortexkit--flow-`, which a Fonso may leave out: `remind-at`, `remind-every`, `watch-file`, `watch-git`, `watch-github`, `github-repo-events`, `review-findings` and `github-ci-watch`. A one-time reminder is started like this:

```json
{
  "action": "instantiate",
  "template": "cortexkit--flow-remind-at",
  "params": { "note": "Check the release rollout", "at": "2027-01-01T09:00:00Z" },
  "expires_in": "30d"
}
```

For a repeating reminder, use `cortexkit--flow-remind-every` and pass a five-field cron expression as `at`, such as `0 */4 * * *` for every four hours. Omit `expires_in` to keep it running until stopped.

**The `codemode` tool.** A Fonso sends a short JavaScript program that calls the Fonso's own tools with `await tools.<name>(...)` and returns one result. A program has 30 minutes, of which 10 seconds may be processor time, 200 tool calls and $0.50 for model calls. If it asks you something, it waits for your answers, for 10 minutes altogether. After that, it goes on without the steps that you haven't approved. The first 50 KB of a result are shown at once, and the rest can be read afterwards, up to 1 MB. Of a larger result, nothing is kept.

**Settings in the file.** These are the defaults:

```json
{ "flow_install": { "self": "allow", "workspace": "allow", "persona": "allow", "net_hosts": [] } }
```

**How scripts are kept apart.** Each script runs in a separate process without files, network or child processes: under seccomp and Landlock on Linux, a Seatbelt profile on macOS, and an AppContainer with an untrusted token on Windows. [The sandbox](https://github.com/cortexkit/basal/blob/main/docs/sandbox.md) describes each system, with its known limits.

**Data.** The database and the log of running automations are in `<data_home>/cortexkit/basal/`.
