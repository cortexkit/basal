# Catalog flow replies

`ensure-*.json` records the real `flow.instance.ensure` handler. The test
seeds the persisted card decision and, for approval, its materialized copy
before capturing the `declined` and `ensured` replies. It exercises pending
reservation, not-installed intent and the revoked-version refusal without
seeding their ensure replies.
