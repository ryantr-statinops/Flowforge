-- Canonical Flowforge relational schema (PostgreSQL & SQLite compatible)

CREATE TABLE IF NOT EXISTS workflows (
    workflow_id VARCHAR(64) PRIMARY KEY,
    name VARCHAR(128) NOT NULL,
    version VARCHAR(32) NOT NULL,
    partition_key VARCHAR(128),
    status VARCHAR(32) NOT NULL DEFAULT 'SUBMITTED',
    concurrency_limit INT NOT NULL DEFAULT 32,
    raw_spec_json TEXT NOT NULL,
    error_message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    started_at TIMESTAMP,
    finished_at TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_workflows_status ON workflows(status);
CREATE INDEX IF NOT EXISTS idx_workflows_partition ON workflows(name, partition_key);

CREATE TABLE IF NOT EXISTS tasks (
    task_instance_id VARCHAR(128) PRIMARY KEY,
    workflow_id VARCHAR(64) NOT NULL REFERENCES workflows(workflow_id) ON DELETE CASCADE,
    task_id VARCHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
    merkle_hash VARCHAR(64) NOT NULL,
    operator VARCHAR(64) NOT NULL,
    entrypoint VARCHAR(256) NOT NULL,
    params_json TEXT NOT NULL,
    dependencies_json TEXT NOT NULL,
    priority INT NOT NULL DEFAULT 0,
    critical_rank BIGINT NOT NULL DEFAULT 0,
    attempt_count INT NOT NULL DEFAULT 0,
    max_retries INT NOT NULL DEFAULT 3,
    error_message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    started_at TIMESTAMP,
    finished_at TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_tasks_workflow ON tasks(workflow_id);
CREATE INDEX IF NOT EXISTS idx_tasks_merkle ON tasks(merkle_hash);

CREATE TABLE IF NOT EXISTS artifacts (
    artifact_id VARCHAR(64) PRIMARY KEY,
    task_instance_id VARCHAR(128) NOT NULL REFERENCES tasks(task_instance_id) ON DELETE CASCADE,
    name VARCHAR(128) NOT NULL,
    uri VARCHAR(512) NOT NULL,
    size_bytes BIGINT NOT NULL,
    checksum VARCHAR(64) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_artifacts_checksum ON artifacts(checksum);
