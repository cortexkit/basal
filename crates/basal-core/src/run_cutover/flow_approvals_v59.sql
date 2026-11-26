ALTER TABLE install_cards ADD COLUMN provider TEXT;
ALTER TABLE install_cards ADD COLUMN answer_error TEXT;
ALTER TABLE install_cards ADD COLUMN answer_error_at INTEGER;
ALTER TABLE package_cards ADD COLUMN provider TEXT;
ALTER TABLE package_cards ADD COLUMN answer_error TEXT;
ALTER TABLE package_cards ADD COLUMN answer_error_at INTEGER;

ALTER TABLE decision_answer_cursors ADD COLUMN ack_pending INTEGER NOT NULL DEFAULT 0 CHECK (ack_pending IN (0,1));
ALTER TABLE decision_answer_cursors ADD COLUMN answer_error TEXT;
ALTER TABLE decision_answer_cursors ADD COLUMN answer_error_at INTEGER;
-- An older reader saved the cursor before sending the acknowledgement, but did
-- not record its reply. Re-acknowledging that cursor is safe.
UPDATE decision_answer_cursors SET ack_pending=1 WHERE cursor>0;
