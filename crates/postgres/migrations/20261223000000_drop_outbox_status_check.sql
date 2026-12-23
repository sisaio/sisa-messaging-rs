-- A new status would have needed a table change first (ADR-0011). A value the library doesn't know
-- counts as failed, so its partition never expires. The partitions lose their copies with it.

ALTER TABLE outbox_messages DROP CONSTRAINT ck_outbox_messages_status;
