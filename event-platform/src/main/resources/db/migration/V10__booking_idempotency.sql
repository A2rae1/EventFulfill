CREATE TABLE booking_idempotency (
  user_id VARCHAR(80) NOT NULL,
  idem_key VARCHAR(100) NOT NULL,
  session_id VARCHAR(36) NOT NULL,
  request_id VARCHAR(36),
  PRIMARY KEY (user_id, idem_key)
);
INSERT INTO booking_idempotency(user_id,idem_key,session_id,request_id)
  SELECT user_id,idem_key,session_id,id FROM booking_request;
