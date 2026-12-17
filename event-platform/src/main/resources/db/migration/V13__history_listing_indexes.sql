CREATE INDEX ix_notification_user_created ON notification(user_id,created_at);
CREATE INDEX ix_audit_aggregate_created ON audit_event(aggregate_id,created_at);
