// Package jobs runs a deployable's work for each VideoUploaded with attempt counting, deletion
// tombstones and outbox publishing (spec §5.3–§5.5). The SQL here runs in the deployable's schema.
package jobs

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Status is a job's state.
type Status string

const (
	Running   Status = "RUNNING"
	Succeeded Status = "SUCCEEDED"
	Failed    Status = "FAILED"
)

// Job is a row of the jobs table.
type Job struct {
	VideoID      uuid.UUID
	VideoVersion int64
	SourceKey    string
	Attempts     int
	Status       Status
	LastError    string
}

// Querier is satisfied by *pgxpool.Pool and pgx.Tx.
type Querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func IsTombstoned(ctx context.Context, q Querier, id uuid.UUID) (bool, error) {
	var exists bool
	err := q.QueryRow(ctx, "select exists (select 1 from tombstones where video_id = $1)", id).Scan(&exists)
	return exists, err
}

func AddTombstone(ctx context.Context, q Querier, id uuid.UUID) error {
	_, err := q.Exec(ctx, "insert into tombstones (video_id) values ($1) on conflict do nothing", id)
	return err
}

// UpsertJob inserts the job if it is new and returns the row, locked when q is a transaction.
func UpsertJob(ctx context.Context, q Querier, id uuid.UUID, version int64, sourceKey string) (Job, error) {
	if _, err := q.Exec(ctx, `insert into jobs (video_id, video_version, source_key) values ($1, $2, $3)
		on conflict do nothing`, id, version, sourceKey); err != nil {
		return Job{}, err
	}
	var j Job
	var lastError *string
	err := q.QueryRow(ctx, `select video_id, video_version, source_key, attempts, status, last_error
		from jobs where video_id = $1 for update`, id).
		Scan(&j.VideoID, &j.VideoVersion, &j.SourceKey, &j.Attempts, &j.Status, &lastError)
	if lastError != nil {
		j.LastError = *lastError
	}
	return j, err
}

// StartAttempt counts an attempt and returns the new total. Commit it before doing the work (ADR-0044).
func StartAttempt(ctx context.Context, q Querier, id uuid.UUID) (int, error) {
	var n int
	err := q.QueryRow(ctx, `update jobs set attempts = attempts + 1, updated_at = now()
		where video_id = $1 returning attempts`, id).Scan(&n)
	return n, err
}

// RefundAttempt gives back the attempt counted by StartAttempt, for work that never really ran.
func RefundAttempt(ctx context.Context, q Querier, id uuid.UUID) error {
	_, err := q.Exec(ctx, "update jobs set attempts = greatest(attempts - 1, 0), updated_at = now() where video_id = $1", id)
	return err
}

func FinishJob(ctx context.Context, q Querier, id uuid.UUID, status Status, lastError string) error {
	_, err := q.Exec(ctx, `update jobs set status = $2, last_error = nullif($3, ''), updated_at = now()
		where video_id = $1`, id, status, lastError)
	return err
}

// RecordError keeps the latest transient error for operators; the job stays RUNNING.
func RecordError(ctx context.Context, q Querier, id uuid.UUID, lastError string) error {
	_, err := q.Exec(ctx, "update jobs set last_error = $2, updated_at = now() where video_id = $1", id, lastError)
	return err
}

// PurgeTombstones deletes up to limit tombstones older than before (ADR-0096).
func PurgeTombstones(ctx context.Context, q Querier, before time.Time, limit int) (int64, error) {
	tag, err := q.Exec(ctx, `delete from tombstones where video_id in (
		select video_id from tombstones where deleted_at < $1 limit $2)`, before, limit)
	return tag.RowsAffected(), err
}
