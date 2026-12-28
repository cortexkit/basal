# Saved automation choices after a restore

Each case starts from a separate test database. `pending` is the review before
the person answers. `submit` is the body of `flow.restore_resume`. The first
choice wins. `receipt` is the result saved by that transaction. An exact
repeat returns the same receipt. A receipt records a decision, not a run.

If the reply is lost, do not send the choice again. Read `flow.restore_status`
with `readback_request`. Here `readback` is the saved receipt after reopening
the database. Check `released`, `run` and `review_id` before using `choice`.
Show the saved choice even if the person pressed the other button. A pending
review or `{"restore":null}` without a receipt does not confirm the choice.

`conflicting_submit` is the other choice for the same review. The transaction
rejects it without changing the saved result. `conflict_code` names the error
the service will return. The test does not record a service reply for this
case. Read the status again. If the run has changed, open the current review.

These are synthetic examples for app readers. The test records the status,
receipt and readback directly from Automations. The surrounding labels are
not API fields. No live service or phone connection is involved.
