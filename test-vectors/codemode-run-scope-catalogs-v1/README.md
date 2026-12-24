# Codemode run-scope catalogs v1

Replies of prefrontal's `codemode.run_scope.open` that carry the optional member
`tool_catalogs`: the `tool.catalog` answers prefrontal read a moment before, so
Basal doesn't ask the same modules again. Prefrontal is the producer. Basal reads
them in `crates/basal-host/src/run_scope.rs`.

`tool_catalogs` maps a module id to an object:

- `answer`: the module's complete `tool.catalog` answer.
- `preset`: the preset prefrontal's request named, and which the module serves.
  Absent when the request named none. `answer.presets` then lists what the
  module serves, and is absent when it serves none.

The member and each module in it may be missing. Basal then reads that module.

- `open-reply-head.json`: an agent's program. `aft` was asked with a preset and
  `entorhinal` without one. `plexus` stands in `catalog` only. **Trimmed:**
  prefrontal's own entry keeps two tools, with a placeholder description and
  schema instead of the real ones, and invented digests.
- `open-reply-worker.json`: a worker's program, exactly as recorded.

Module ids are real. The other tool names, texts and notices are invented.

The recording also has a repeated open and a sidekick's program. Both lack the
member and have the shape of the replies in `codemode-run-scope-omitted-v1`.

Run `shasum -a 256 -c SHA256SUMS` in this directory to check the files.
