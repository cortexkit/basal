# File, git and network built-ins

A flow's script runs in a sandboxed QuickJS worker with no file or socket access, and that does not change. When a flow needs to read a file, look at a git repository or fetch a page, it asks basal through a built-in. The built-ins run in basal's parent process, outside the sandbox. Each one is granted by a line in the manifest and shown on the install card. basal checks every call against the approved manifest before it is sent, and journals it like any other host call, so a replay returns the recorded answer and never reads or fetches again.

The code is `crates/basal-host/src/builtins/` (the built-ins themselves), `crates/basal-core/src/manifest.rs` and `install.rs` (the manifest lines and install checks) and `crates/basal-core/src/authorize.rs` (the check before dispatch).

## Manifest lines

All three lines are optional. A line that is absent grants nothing, and every call of that kind is refused.

```json
"fs":  { "read": ["/abs/root", "~/notes"], "write": ["/abs/out"] },
"git": { "read": ["/abs/repo"] },
"net": { "fetch": [ { "host": "api.github.com" },
                    { "host": "hooks.example.com", "methods": ["POST"] } ] }
```

| Line | Grants |
|---|---|
| `fs.read` | `fs.read`, `fs.list` and `fs.stat` on paths under these roots. |
| `fs.write` | `fs.write` on paths under these roots. A write root grants no reads; list it under `fs.read` too if the flow reads what it writes. |
| `git.read` | Every git built-in, on exactly these repositories (the directory holding `.git`). A directory inside a repository is not the repository. |
| `net.fetch` | `net.fetch` to these hosts over HTTPS on port 443. `methods` defaults to `GET` and `HEAD`; any other method must be listed. |

Install refuses:

- a root that is not absolute after `~` expansion, that holds a `..` component, or that does not exist;
- a wildcard host (`*.example.com`);
- an IP-literal host, in any spelling (`127.0.0.1`, `[::1]`, `2130706433`, `127.1`);
- a host that is not a lower-case DNS name;
- a method other than `GET`, `HEAD`, `POST`, `PUT`, `PATCH` or `DELETE`, and an empty `methods` list.

The install card shows each line, with a host's default methods spelt out. A flow that reads private facts text (`facts` with `text: true`) and holds any `net.fetch` grant gets a warning on its card, once for each host: such a flow could send that text out in a URL, a header or a body.

## Script API

Every built-in is an async function that returns a promise. A refusal or a failure rejects it with an error whose `data.code` names the reason (below).

### Files

- **`fs.read(path, {maxBytes?})`** returns `{text}`. It refuses a file that is not UTF-8 text, and one larger than `maxBytes`. The default and maximum cap are 106 KiB, reserving room below the 1 MiB encoded-result limit for worst-case JSON escaping and response framing. Any result over the encoded limit is a typed `too_large` rejection, never a successful `null`.
- **`fs.list(dir)`** returns `[{name, kind}]`, sorted by name, where `kind` is `"file"`, `"dir"`, `"symlink"` or `"other"`. A directory with more than 1000 entries is refused.
- **`fs.stat(path)`** returns `{exists: true, kind, size, mtime_ms}`. Existing symlinks are followed; a dangling symlink is reported as `kind: "symlink"`. A path that does not exist returns `{exists: false}`, not an error, but only if its parent directory is inside a root.
- **`fs.write(path, text)`** replaces the whole file atomically: basal writes a temporary file in the same directory, syncs it, and renames it over the target. It returns `{bytes}`. The text is at most 1 MiB. Access permissions are retained where the file system keeps them, but setuid/setgid are never copied onto the replacement inode; ownership, ACLs, xattrs and hard links are not preserved. This version has no append and no delete.

### Git

- **`git.log(repo, {ref?, path?, sinceMs?, maxCount?})`** returns `[{sha, subject, author_ms}]`, newest first. `ref` defaults to `HEAD`, and `maxCount` to 20 (at most 500).
- **`git.revParse(repo, ref)`** returns the commit sha that `ref` names. An annotated tag gives the commit it points at.
- **`git.describeTags(repo, {pattern?})`** returns `{nearest, tags}`: the nearest tag reachable from `HEAD` (or `null`), and at most 200 tags, newest first. With `pattern` (a glob such as `"v1.*"`), both are limited to matching tags.
- **`git.show(repo, rev, path)`** returns the text of `path` at `rev`.
- **`git.diff(repo, from, to, {path?})`** returns the unified diff text from `from` to `to`.

A ref or revision is a name that git allows, or a form such as `HEAD~2`, `v1.0^` or `@{1}`. It cannot start with `-` or contain a space, a control character or any of `:`, `?`, `*`, `[` and `\`. The same goes for a pattern, except that `*`, `?` and `[...]` match other text there. A path inside a repository must be relative with no `..`. Git output is capped at 106 KiB (with room for JSON escaping), and a git command including its output pipes may run for at most 20 seconds. The repository must belong to basal's uid: global `safe.directory` exceptions are deliberately ignored.

### Time limits for files

A file call, and opening a repository for a git built-in, may take at most 30 seconds. The same limit applies to resolving the path before the call is journaled. After that the call is refused with `timeout`, because the system may never answer: the server of a network share is gone, or macOS still shows its question about access to a folder and nobody has answered it.

basal can't cancel such a call, so it leaves it to the system. A write that was given up this way never replaces the file later, even if the system finishes the call hours afterwards. The one exception is a time limit that passes while the system is replacing the file: then the outcome is unknown, and basal sends the same write again, which gives the same file.

At most 4 such calls per approved folder and 64 altogether may be left waiting. Beyond that, further file calls are refused at once with `io_error` until one of the earlier calls ends.

### Network

- **`net.fetch(url, {method?, headers?, body?})`** returns `{status, headers, body}`. `method` defaults to `GET`. `body` is text. The response's header names are lower-cased, and `Set-Cookie` is dropped. The response body is returned as text and capped at 106 KiB, with room for escaped headers and body below the 1 MiB encoded-result limit.

What happens when basal can't use the answer depends on whether the server may already have acted on the request. Nothing can have changed while every request so far was a `GET` or `HEAD`. In that case an oversized body, a body that isn't UTF-8, or an answer basal can't read rejects the call with the matching error code. Once a request with any other method has started to leave, the server may have acted on it. From then on, no answer is reported as a refusal. Instead:

- **The body is refused** (over the cap, or not UTF-8): the call returns `{status, headers, body: null, body_error}`. `body_error` is `"too_large"` or `"not_utf8"`, so the script still sees what the server said.
- **The answer can't be read** (no HTTP head, a head over its cap, a malformed `Content-Length` or chunk): the outcome is unknown. The call fails as a transport failure that may have been sent, with the reason `reply_unreadable`. As with any unknown outcome of a call that is not safe to repeat, the run stops in `needs_reconcile`. An operator then records what happened through a decision card, and the run continues.

### Error codes

| `data.code` | Meaning |
|---|---|
| `denied` | Outside what the manifest grants: a path outside the roots, a repository or host not listed, a method not allowed, a private address, a forbidden header. |
| `invalid_arguments` | The arguments are malformed: a relative path, an unknown option, a value out of range. |
| `not_found` | The file, repository or revision does not exist. |
| `too_large` | Over a cap: file size, listing length, output or response body. |
| `not_utf8` | The file or response is not UTF-8 text. |
| `timeout` | A file call or a git command didn't finish in time. |
| `unavailable` | `net.fetch` got no answer: the host's name didn't resolve, the connection failed or was lost, or the time ran out. The error's message is "host unavailable", and `data.detail` names the cause. basal has already tried several times. If the [computer's proxy](#the-computers-proxy) failed, `data.detail` is `the computer's proxy: ` with its code and, if there is one, the proxy's status, for example `the computer's proxy: proxy_refused (403)`. A call with a method other than `GET` or `HEAD` gets this code only if its request provably never left. |
| `io_error`, `git_failed`, `tls_failed`, `net_failed` | The operation itself failed. For `net.fetch`, `net_failed` means that an answer came and basal can't use it. |

## Scope and safety rules

### Paths

- A path is absolute, or starts with `~/` for the home folder of the user basal runs as. `~/notes/a.txt` works on every system, with forward slashes.
- On Windows, an absolute path names its drive and has backslashes: `C:\code\a.txt`, which a script writes as `"C:\\code\\a.txt"`. The letters A to Z match an approved root in either case. Everything else is refused with `invalid_arguments`: forward slashes after a drive, network paths (`\\server\share`), `\\?\` and device paths, `.` and `..`, `:` in a name, a name that ends in a dot or a space, and reserved names such as `CON`.
- Every path is resolved with `realpath`, which follows symlinks and removes `..`. The resolved path must lie under an approved root of the call's kind (`fs.read` for reads, `fs.write` for writes), itself resolved the same way. A `..` escape and a symlink that points outside a root are both refused.
- Paths outside the roots and paths whose parent cannot be resolved receive one `denied` refusal, without revealing the resolved path or whether an outside path exists.
- For `fs.write`, and for `fs.stat` of a path that does not exist, basal resolves the parent directory instead and keeps the last name as given. The parent must lie inside a root.
- A symlink can be swapped in between the check and the open. basal closes that window as far as the operating system allows. On macOS and Linux it opens with `O_NOFOLLOW`, so a symlink swapped into the last component makes the open fail. After the open, it asks the kernel where the opened file really is (`F_GETPATH` on macOS, the `/proc/self/fd` link on Linux) and refuses the file if that is outside the roots, which catches a directory higher up swapped for a symlink. What stays open: between the open and that second check, a read may already have the file open. basal reads nothing before the check passes, so the contents are never returned. The open itself can still block briefly on a FIFO planted in place of the file, which is why reads open non-blocking.
- `fs.write` creates its temporary file with `O_CREAT | O_EXCL | O_NOFOLLOW` in a parent directory opened and checked the same way. It refuses a target that is already a symlink, so a write never lands outside a root through a link.

### Git

On macOS and Linux, basal opens and verifies the approved repository directory through the filesystem built-in's checked-open helper, then holds it through execution. The child uses `fchdir` on that descriptor before executing `git -C .`; it never looks up the repository's pathname again. Replacing an ancestor with a symlink after the verified open therefore cannot select a different repository. Approved roots follow the filesystem built-in's symlink semantics: a symlinked root resolves to its target. Windows retains its handle-pinned runner.

Before a Unix git read, basal checks `.git` indirection (`gitdir:`), linked-worktree `commondir`, and recursive object `alternates`. Their canonical targets must be inside an approved git root, which may be a separately approved repository; otherwise the call receives `denied`. Relative targets are resolved from their Git-defined base directories, including C-style quoted alternate paths. These indirection targets are checked when the call starts, but are not frozen: a local process that can change repository metadata or redirect an absolute target's ancestor can change them between the check and git's read. Flow code cannot do that, and paths inside approved roots are already in its authorized read scope. The held repository descriptor does not provide snapshot isolation for metadata or objects.

On a Mac without Apple's developer tools, `/usr/bin/git` is only a stand-in that opens an install window each time. basal checks for that first and refuses the call with `git_failed` and the command that installs the tools.

basal runs the `git` program rather than an in-process reader such as gix. git gives exactly git's own answers for revision syntax, `describe`, pathspecs and diffs, and the parent gains no large dependency tree. The cost is that a repository's own `.git/config` can make git run a program, and whoever controls that file is not necessarily the operator who approved the flow. So every git command runs:

- with the environment cleared except `PATH` and `HOME`, plus `GIT_CONFIG_NOSYSTEM=1`, `GIT_CONFIG_GLOBAL=/dev/null`, `GIT_TERMINAL_PROMPT=0`, `GIT_NO_LAZY_FETCH=1` and `GIT_ALLOW_PROTOCOL=none`, and with a null stdin;
- with `--no-optional-locks --no-pager --literal-pathspecs -c core.hooksPath=/dev/null -c core.fsmonitor=false -c core.pager=cat -c log.showSignature=false -c diff.external= -c diff.submodule=short -c protocol.allow=never -c alias.remote-none=`;
- with `--no-ext-diff --no-textconv` wherever git would otherwise run a diff driver or text filter.

`git.diff` shows a changed submodule as its old and new commit, whatever the repository's `diff.submodule` says, because git would otherwise start another git that follows the submodule's own configuration. It compares two committed states and never reads the work tree, since git sends changed files there through the filter programs of the repository's configuration.

Tests plant repositories whose configuration, or a submodule's, names an fsmonitor program, an external diff, a pager, a hooks directory, a filter and a remote helper, each writing a marker file. They show that plain git runs such a program and that no built-in does.

### Network

- HTTPS on port 443 only. The host must be approved, and the method allowed for that host. Other ports are refused before DNS or connecting.
- Redirects are followed by hand, at most 5. Every hop is checked again from the top: scheme, host, port, method and address. A script's own headers go only to its original HTTPS origin (scheme, host and port).
- A redirect that may not be followed refuses the call only while nothing has changed. Once a request with a method other than `GET` or `HEAD` has reached a server, the server may already have acted on it. If basal then stops following redirects (for example, because the next host is not approved), the call ends with the 3xx response basal did not follow (`{status, headers, body}`) as its answer, not with a refusal. The rules above for a refused body apply to that response too.
- Before connecting, basal resolves the host once. If any address it resolves to is private, loopback, link-local, multicast, unspecified or otherwise reserved, the fetch is refused. An IPv4-mapped IPv6 address is judged by the IPv4 address it carries, and so is one in `64:ff9b::/96`, through which a network without IPv4 reaches IPv4 servers. Every other IPv6 range for address translation is refused. The connection then goes to an address from that same checked answer, so a second DNS answer cannot swap in another. TLS still verifies the certificate against the host name, using the bundled web roots. Only when those don't know the certificate's issuer, the computer's own certificate list decides, because some networks and antivirus programs inspect connections with a certificate that their administrator put there. Whoever runs such a program can read what the automation sends, a key included. A wrong name or an expired certificate is refused either way (`cortexkit-tls`).
- Looking up a host's name and connecting may each take 10 seconds. Through a proxy they share 10 seconds with the talk with the proxy. A whole fetch may take 30 seconds, DNS and redirects included. The response head is capped at 64 KiB and the body at 106 KiB. A connection-framed body requires authenticated TLS close_notify: a missing close signal cannot silently truncate a fulfilled response.
- No cookies are sent or kept, and no credentials for a host are read from the environment. The only thing taken from the computer's settings is its proxy, with the sign-in for the proxy itself. A script may not set `Authorization`, `Proxy-Authorization`, `Cookie`, `Host`, method-override headers, `Accept-Encoding`, `User-Agent` or the headers that frame the request.

#### The computer's proxy

In many company networks, programs reach the internet only through a proxy. basal takes the one that is set on the computer. A script can't choose one and doesn't see its address.

- **Which one:** the proxy from `HTTPS_PROXY`, then the one from `ALL_PROXY`, then the one from the network settings of macOS or Windows for the account basal runs as. Lower-case names of the variables count too. On Linux there are only the variables. They must be set for the CortexKit service, which hands them to basal, not only in a terminal. From core 0.25.36 on, `proxy` in CortexKit's `daemon.jsonc` sets them for every module, on all systems. `NO_PROXY` leaves out hosts, and so do the exceptions in the computer's settings for the proxy from there. Without a proxy for a host, everything is as described above.
- **What works:** HTTP proxies and SOCKS5 proxies, with a name and password from the variable if the proxy wants a sign-in. Windows sign-in (NTLM, Kerberos) and proxies that are themselves reached over TLS (`https://`) don't work. Neither do scripts that choose a proxy (PAC). If the computer has the address of such a script and a direct connection fails, `data.detail` says so. Set the proxy's address for the CortexKit service then: basal gets the service's environment, `HTTPS_PROXY` included.
- **Each hop asks again.** A redirect is checked like any other hop first, and may lead through the proxy or go direct.
- **The proxy resolves the host's name.** basal still looks it up first, for at most 2 seconds, and refuses the fetch if an address is private or reserved. But a lookup without an answer refuses nothing, because behind a proxy a computer often can't resolve public names. If a lookup takes too long, basal leaves it out for that host for 5 minutes. A direct connection never goes without it.
- **What still protects:** the host must be approved by name, and TLS runs end to end with that host, inside the connection that the proxy opened. No byte of a request leaves before the certificate is verified for the approved name. So if the name leads to a server inside the network, that server gets no request unless it has a trusted certificate for exactly that name. The proxy learns the host's name, but not the path, the headers, the body or a key. The exception is a proxy that inspects connections with a certificate that the administrator put on this computer, as described above.
- **Never past the proxy.** If the proxy doesn't answer, refuses or wants another sign-in, the fetch fails as `unavailable`, provably unsent. basal makes no direct attempt. The log names the proxy's address, never its password.

| Code in `data.detail` | Meaning |
|---|---|
| `proxy_no_answer` | The proxy can't be reached, or it didn't answer completely in time. |
| `proxy_refused` | The proxy doesn't connect to this host. |
| `proxy_sign_in_required` | The proxy wants a name and password, or didn't accept them. |
| `proxy_sign_in_unsupported` | The proxy only takes a sign-in that basal can't do, such as that of Windows. |
| `proxy_malformed_answer` | The answer isn't what a proxy says. |
| `proxy_unsupported` | The proxy that is set is of a kind that basal can't use, or its address can't be understood. |

### Authorization

- Every call is checked in the parent against the manifest of the version the run was approved under, before it is journaled for dispatch. A refusal is journaled as a rejection, as a refused op is, and the script can catch it.
- The scope that was checked travels with the journaled request, and the built-in host checks it again before acting. A run therefore keeps the grant it was approved under, and a recovered run is checked against the same grant.
- Audit rows record the built-in's name and a digest of its arguments. They never record file contents, diffs or bodies.
- A dry run in capture mode sends no built-in. A live dry run, which only the operator may start, sends only the built-ins that read, and only within the manifest's scope. `fs.write` and a `net.fetch` with a method other than `GET` or `HEAD` are captured.

## Journal classes

Each built-in uses one of the dispatch classes that module ops already use. What recovery does after a crash depends on the class:

| Built-in | Class | After a crash with no recorded outcome |
|---|---|---|
| `fs.read`, `fs.list`, `fs.stat` | query | Sent again. |
| every git built-in | query | Sent again. |
| `net.fetch` with `GET` or `HEAD` | query | Sent again. |
| `fs.write` | keyed mutation | Sent again under the same idempotency key. Writing the same bytes again leaves the same file. |
| `net.fetch` with any other method | mutation | Not sent again. The run stops in `needs_reconcile`, and the operator resolves the call through the existing decision cards. |
