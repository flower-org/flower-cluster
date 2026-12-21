-- flower-cluster's table. {executor_node}, {ephemeral_node} and {flocker_lock} are replaced with the configured
-- names (ClusterTables). Create Ephemra's and F-Locker's tables first: the foreign keys reference them.

-- One row per executor process (Ephemra node instance) that's alive, with the F-Locker lock its executions own
-- Flows with.
CREATE TABLE IF NOT EXISTS {executor_node} (
  ephemeral_node_id VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
  lock_id           BIGINT      NOT NULL,
  UNIQUE KEY uk_lock (lock_id),
  FOREIGN KEY (ephemeral_node_id) REFERENCES {ephemeral_node} (ephemeral_node_id),
  FOREIGN KEY (lock_id) REFERENCES {flocker_lock} (lock_id)
) ENGINE = InnoDB;
