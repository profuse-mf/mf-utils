-- Notifications shown inside the mobile app. One row per message to one user.
CREATE TABLE IF NOT EXISTS mf_notifications (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  user_id BIGINT UNSIGNED NOT NULL,
  type VARCHAR(32) NOT NULL,
  title VARCHAR(150) NOT NULL,
  message VARCHAR(500) NOT NULL,
  lender_id BIGINT UNSIGNED NULL,
  application_id BIGINT UNSIGNED NULL,
  old_status VARCHAR(50) NULL,
  new_status VARCHAR(50) NULL,
  read_at DATETIME NULL,
  created DATETIME NOT NULL,
  KEY idx_user (user_id, id),
  KEY idx_user_unread (user_id, read_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- The last message group of a loan whose status is now an API error or similar,
-- so the same message is not sent again when the real status comes back.
CREATE TABLE IF NOT EXISTS mf_loan_last_group (
  disbursal_id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
  last_group VARCHAR(50) NOT NULL,
  updated DATETIME NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
