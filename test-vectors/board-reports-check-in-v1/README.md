# board.reports_check_in v1

`reports-check-in.json` is copied byte for byte from prefrontal's real-handler
capture at `test-vectors/board-reports-check-in-v1/reports-check-in.json`.
Its SHA-256 is `6ffd6ac7960f45f08d10326af2b754f4287caabcf278e62269e8cee543d76f17`.

The capture contains a full snapshot, a cursor-based delta, a quiet report,
a reply with capped lists and omission counts, and a `not_permitted` refusal.
The daily check-in template tests replay these replies without a running
prefrontal and pin the capture against `SHA256SUMS` and the source checksum.
