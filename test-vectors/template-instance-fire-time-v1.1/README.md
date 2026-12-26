# Template instance fire-time captures v1.1

These replace the samples in
[`template-instance-fire-time-v1`](../template-instance-fire-time-v1/) for the
current comparison. The created and rescheduled event bodies now use the
fixture clock as the floor for `seq`; the instantiate reply is unchanged.
Run `next_fire_at_remind_at_reply_created_live_and_vectors_agree` with
`BASAL_WRITE_VECTORS=1` to record the samples and `SHA256SUMS`.
