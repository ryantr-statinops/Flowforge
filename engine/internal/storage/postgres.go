package storage

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var embeddedSchemaSQL string

const taskCheckpointsDDL = `
CREATE TABLE IF NOT EXISTS task_checkpoints (
    workflow_id VARCHAR(64) NOT NULL REFERENCES workflows(workflow_id) ON DELETE CASCADE,
    task_id VARCHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL,
    merkle_hash VARCHAR(64) NOT NULL DEFAULT '',
    attempts INT NOT NULL DEFAULT 0,
    error_message TEXT NOT NULL DEFAULT '',
    output_artifacts_json TEXT NOT NULL DEFAULT '{}',
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (workflow_id, task_id)
);
`

// PostgresRepository implements Repository backed by PostgreSQL via pgxpool.
type PostgresRepository struct {
	pool *pgxpool.Pool
}

// NewPostgresRepository connects to PostgreSQL using dsn and ensures tables exist.
func NewPostgresRepository(ctx context.Context, dsn string) (*PostgresRepository, error) {
	if dsn == "" {
		return nil, fmt.Errorf("postgres dsn is required")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	repo := &PostgresRepository{pool: pool}
	if err := repo.EnsureSchema(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return repo, nil
}

// Close releases the underlying connection pool.
func (r *PostgresRepository) Close() {
	if r.pool != nil {
		r.pool.Close()
	}
}

// EnsureSchema creates required tables and indexes if they do not exist.
func (r *PostgresRepository) EnsureSchema(ctx context.Context) error {
	if _, err := r.pool.Exec(ctx, embeddedSchemaSQL); err != nil {
		return fmt.Errorf("apply core schema: %w", err)
	}
	if _, err := r.pool.Exec(ctx, taskCheckpointsDDL); err != nil {
		return fmt.Errorf("apply checkpoint schema: %w", err)
	}
	return nil
}

// SaveWorkflow upserts a workflow record.
func (r *PostgresRepository) SaveWorkflow(ctx context.Context, rec *WorkflowRecord) error {
	const query = `
INSERT INTO workflows (workflow_id, name, version, partition_key, status, raw_spec_json, created_at, finished_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (workflow_id) DO UPDATE SET
    status = EXCLUDED.status,
    raw_spec_json = EXCLUDED.raw_spec_json,
    finished_at = EXCLUDED.finished_at`
	_, err := r.pool.Exec(
		ctx,
		query,
		rec.WorkflowID,
		rec.Name,
		rec.Version,
		rec.PartitionKey,
		rec.Status,
		rec.RawSpecJSON,
		rec.CreatedAt,
		rec.FinishedAt,
	)
	if err != nil {
		return fmt.Errorf("save workflow %s: %w", rec.WorkflowID, err)
	}
	return nil
}

// UpdateWorkflowStatus updates a workflow's status and optional completion timestamp.
func (r *PostgresRepository) UpdateWorkflowStatus(
	ctx context.Context,
	workflowID, status string,
	finishedAt *time.Time,
) error {
	const query = `UPDATE workflows SET status = $2, finished_at = $3 WHERE workflow_id = $1`
	if _, err := r.pool.Exec(ctx, query, workflowID, status, finishedAt); err != nil {
		return fmt.Errorf("update workflow status %s: %w", workflowID, err)
	}
	return nil
}

// SaveTaskCheckpoint upserts a task state checkpoint.
func (r *PostgresRepository) SaveTaskCheckpoint(ctx context.Context, cp *TaskCheckpoint) error {
	artifactsJSON, err := json.Marshal(cp.OutputArtifacts)
	if err != nil {
		return fmt.Errorf("marshal output artifacts: %w", err)
	}
	const query = `
INSERT INTO task_checkpoints (workflow_id, task_id, status, merkle_hash, attempts, error_message, output_artifacts_json, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, CURRENT_TIMESTAMP)
ON CONFLICT (workflow_id, task_id) DO UPDATE SET
    status = EXCLUDED.status,
    merkle_hash = EXCLUDED.merkle_hash,
    attempts = EXCLUDED.attempts,
    error_message = EXCLUDED.error_message,
    output_artifacts_json = EXCLUDED.output_artifacts_json,
    updated_at = CURRENT_TIMESTAMP`
	if _, err := r.pool.Exec(
		ctx,
		query,
		cp.WorkflowID,
		cp.TaskID,
		cp.Status,
		cp.MerkleHash,
		cp.Attempts,
		cp.ErrorMessage,
		string(artifactsJSON),
	); err != nil {
		return fmt.Errorf("save task checkpoint %s/%s: %w", cp.WorkflowID, cp.TaskID, err)
	}
	return nil
}

// LoadAllWorkflows loads all persisted workflows and their latest task checkpoints.
func (r *PostgresRepository) LoadAllWorkflows(ctx context.Context) ([]WorkflowRecord, map[string][]TaskCheckpoint, error) {
	rows, err := r.pool.Query(
		ctx,
		`SELECT workflow_id, name, version, COALESCE(partition_key, ''), status, raw_spec_json, created_at, finished_at
         FROM workflows ORDER BY created_at ASC`,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("query workflows: %w", err)
	}
	defer rows.Close()

	var workflows []WorkflowRecord
	for rows.Next() {
		var rec WorkflowRecord
		if scanErr := rows.Scan(
			&rec.WorkflowID,
			&rec.Name,
			&rec.Version,
			&rec.PartitionKey,
			&rec.Status,
			&rec.RawSpecJSON,
			&rec.CreatedAt,
			&rec.FinishedAt,
		); scanErr != nil {
			return nil, nil, fmt.Errorf("scan workflow: %w", scanErr)
		}
		workflows = append(workflows, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("iterate workflows: %w", err)
	}

	cpRows, err := r.pool.Query(
		ctx,
		`SELECT workflow_id, task_id, status, merkle_hash, attempts, error_message, output_artifacts_json
         FROM task_checkpoints`,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("query task checkpoints: %w", err)
	}
	defer cpRows.Close()

	checkpoints := make(map[string][]TaskCheckpoint)
	for cpRows.Next() {
		var cp TaskCheckpoint
		var artifactsRaw string
		if scanErr := cpRows.Scan(
			&cp.WorkflowID,
			&cp.TaskID,
			&cp.Status,
			&cp.MerkleHash,
			&cp.Attempts,
			&cp.ErrorMessage,
			&artifactsRaw,
		); scanErr != nil {
			return nil, nil, fmt.Errorf("scan task checkpoint: %w", scanErr)
		}
		if artifactsRaw != "" && artifactsRaw != "null" {
			if err := json.Unmarshal([]byte(artifactsRaw), &cp.OutputArtifacts); err != nil {
				return nil, nil, fmt.Errorf("unmarshal task artifacts: %w", err)
			}
		}
		checkpoints[cp.WorkflowID] = append(checkpoints[cp.WorkflowID], cp)
	}
	if err := cpRows.Err(); err != nil {
		return nil, nil, fmt.Errorf("iterate task checkpoints: %w", err)
	}

	return workflows, checkpoints, nil
}
