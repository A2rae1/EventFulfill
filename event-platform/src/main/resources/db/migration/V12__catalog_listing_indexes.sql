CREATE INDEX ix_activity_created ON activity(created_at);
CREATE INDEX ix_session_published_id ON event_session(published, id);
