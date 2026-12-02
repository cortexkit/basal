# CI time fields: sample v2 bodies

Real v2 envelope bytes (JCS, exactly as plexus stores and serves them), produced
by the production builder `envelope()` in
`crates/plexus-core/src/event_envelope.rs`, called from a temporary ignored test
on the task branch (removed before commit), with webhook source, action
`completed`. Event keys come from `derive_event_key` over the same identity
fields the relay uses (repo_id, run_id or job_id, run_attempt, conclusion).

Inputs are synthetic GitHub objects (repository `example-org/example-repo`,
actors `example-contributor` and `example-review-bot[bot]`, from the fork
`example-contributor/example-repo`) modelling a run created on 2026-09-14 that
GitHub ended as a failure on 2026-10-15.

- `ci_run_with_times.json`: `ci_run` with `created_at` and `run_started_at`.
- `ci_run_without_times.json`: the same run object without those two source
  fields: both are present and `null`, and `event_key` is identical to the
  previous file.
- `ci_job_with_times.json`: `ci_job` with the job's own `started_at` and its
  run's `run_created_at` (the run object's `created_at`, passed the same way the
  poller and the relay's run cache pass it).

`SHA256SUMS` covers the three JSON files (`shasum -a 256 -c SHA256SUMS`).
