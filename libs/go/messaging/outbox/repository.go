package outbox

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// querier is satisfied by *pgxpool.Pool and pgx.Tx.
type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

const rowColumns = `id, event_id, topic, message_key, coalesce(event_type, ''), payload, occurred_at,
	coalesce(traceparent, ''), coalesce(tracestate, '')`

func insert(ctx context.Context, q querier, r Row) (int64, error) {
	var id int64
	err := q.QueryRow(ctx, `
		insert into outbox_events
		  (event_id, topic, message_key, event_type, payload, occurred_at, traceparent, tracestate)
		values ($1, $2, $3, $4, $5, $6, $7, $8)
		returning id`,
		r.EventID, r.Topic, r.Key, nullable(r.EventType), r.Payload, r.OccurredAt, nullable(r.Traceparent), nullable(r.Tracestate),
	).Scan(&id)
	return id, err
}

func nullable(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func scanRow(row pgx.CollectableRow) (Row, error) {
	var r Row
	err := row.Scan(&r.ID, &r.EventID, &r.Topic, &r.Key, &r.EventType, &r.Payload, &r.OccurredAt,
		&r.Traceparent, &r.Tracestate)
	return r, err
}

// lockUnsentByIDs locks the given rows if they are unsent and not locked by another relay (ADR-0081).
func lockUnsentByIDs(ctx context.Context, q querier, ids []int64) ([]Row, error) {
	rows, err := q.Query(ctx, `select `+rowColumns+` from outbox_events
		where id = any($1) and sent_at is null
		order by id
		for update skip locked`, ids)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanRow)
}

// lockSweepBatch locks the oldest unsent rows created before the cutoff, skipping rows locked elsewhere.
func lockSweepBatch(ctx context.Context, q querier, createdBefore time.Time, limit int) ([]Row, error) {
	rows, err := q.Query(ctx, `select `+rowColumns+` from outbox_events
		where sent_at is null and created_at < $1
		order by created_at, id -- rows appended in one transaction share created_at; id keeps insertion order
		limit $2
		for update skip locked`, createdBefore, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanRow)
}

func markSent(ctx context.Context, q querier, ids []int64, at time.Time) error {
	if len(ids) == 0 {
		return nil
	}
	_, err := q.Exec(ctx, `update outbox_events set sent_at = $1 where id = any($2)`, at, ids)
	return err
}

// purgeSentBefore deletes up to limit sent rows older than the cutoff. Unsent rows are never purged (ADR-0084).
func purgeSentBefore(ctx context.Context, q querier, cutoff time.Time, limit int) (int64, error) {
	tag, err := q.Exec(ctx, `delete from outbox_events where id in (
		select id from outbox_events where sent_at is not null and sent_at < $1 limit $2)`, cutoff, limit)
	return tag.RowsAffected(), err
}
