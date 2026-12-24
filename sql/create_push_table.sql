-- One row per notification that was handled for push.
-- status: sending, sent, retry, failed, no_token, test_skipped
CREATE TABLE IF NOT EXISTS mf_push_sends (
  notification_id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
  status VARCHAR(20) NOT NULL,
  tries TINYINT UNSIGNED NOT NULL DEFAULT 0,
  error_text VARCHAR(255) NULL,
  updated DATETIME NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Lets the push sender find new notifications quickly. Run it only once.
ALTER TABLE mf_notifications ADD KEY idx_created (created);
