CREATE TABLE allocation_lane (
  session_id VARCHAR(36) PRIMARY KEY,
  requested_version BIGINT NOT NULL DEFAULT 1,
  completed_version BIGINT NOT NULL DEFAULT 0,
  epoch BIGINT NOT NULL DEFAULT 0,
  worker VARCHAR(36),
  lease_until BIGINT NOT NULL DEFAULT 0,
  next_attempt BIGINT NOT NULL DEFAULT 0,
  updated BIGINT NOT NULL,
  FOREIGN KEY (session_id) REFERENCES event_session(id)
);
CREATE INDEX idx_allocation_lane_due ON allocation_lane(next_attempt,lease_until);
