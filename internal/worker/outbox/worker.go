package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"

	"github.com/Derunnikita1/template/internal/infra/postgres/transaction"
	"github.com/Derunnikita1/template/internal/infra/resilience"
)

type publisher interface {
	Publish(context.Context, *kgo.Record) error
}
type metrics interface {
	OutboxPublished(context.Context, string)
	OutboxPending(context.Context, int64, float64)
}

type Config struct {
	Topic             string
	Interval, Timeout time.Duration
	Batch             int
	Policy            resilience.Policy
}

type Worker struct {
	pool      *pgxpool.Pool
	tx        *transaction.Manager
	publisher publisher
	metrics   metrics
	config    Config
	log       *slog.Logger
}

func New(pool *pgxpool.Pool, publisher publisher, metrics metrics, cfg Config, log *slog.Logger) *Worker {
	return &Worker{pool: pool, tx: transaction.NewManager(pool), publisher: publisher, metrics: metrics, config: cfg, log: log}
}

func (w *Worker) Run(ctx context.Context) {
	ticker := time.NewTicker(w.config.Interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		w.Poll(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

const eligible = `e.published_at IS NULL AND e.next_attempt_at <= now()
 AND NOT EXISTS (SELECT 1 FROM outbox_events older
    WHERE older.published_at IS NULL AND older.aggregate_type=e.aggregate_type AND older.aggregate_id=e.aggregate_id
    AND (older.created_at,older.id)<(e.created_at,e.id))`

func (w *Worker) candidates(ctx context.Context) ([]uuid.UUID, error) {
	ctx, cancel := context.WithTimeout(ctx, w.config.Timeout)
	defer cancel()
	rows, err := w.pool.Query(ctx, `SELECT e.id FROM outbox_events e WHERE `+eligible+
		` ORDER BY e.next_attempt_at,e.created_at,e.id LIMIT $1`, w.config.Batch)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
}

func (w *Worker) Poll(ctx context.Context) {
	ids, err := w.candidates(ctx)
	if err != nil {
		if ctx.Err() == nil {
			w.log.ErrorContext(ctx, "outbox batch selection failed", "err", err)
		}
		return
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		if err := w.deliver(ctx, id); err != nil {
			if ctx.Err() == nil {
				w.log.ErrorContext(ctx, "outbox transaction failed", "err", err)
			}
			break
		}
	}
	queryCtx, cancel := context.WithTimeout(ctx, w.config.Timeout)
	defer cancel()
	var count int64
	var age float64
	err = w.pool.QueryRow(queryCtx, `SELECT count(*), coalesce(extract(epoch FROM now()-min(created_at)),0)::float8
     FROM outbox_events WHERE published_at IS NULL`).Scan(&count, &age)
	if err == nil {
		w.metrics.OutboxPending(ctx, count, age)
	}
}

func (w *Worker) deliver(ctx context.Context, id uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, w.config.Timeout)
	defer cancel()
	var handled bool
	var result string
	err := w.tx.Do(ctx, func(txCtx context.Context) error {
		db := transaction.QuerierFromContext(txCtx, w.pool)
		var aggregate uuid.UUID
		var eventType string
		var payload []byte
		var headers propagation.MapCarrier
		var attempts int
		err := db.QueryRow(txCtx, `SELECT e.aggregate_id,e.event_type,e.payload,e.trace_headers,e.attempts
  FROM outbox_events e WHERE e.id=$1 AND `+eligible+` FOR UPDATE OF e SKIP LOCKED`, id).
			Scan(&aggregate, &eventType, &payload, &headers, &attempts)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("select outbox event: %w", err)
		}
		handled = true
		publishCtx := (propagation.TraceContext{}).Extract(txCtx, headers)
		record := &kgo.Record{Topic: w.config.Topic, Key: []byte(aggregate.String()), Value: payload, Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(eventType)}, {Key: "event_id", Value: []byte(id.String())}, {Key: "content-type", Value: []byte("application/json")},
		}}
		if publishErr := w.publisher.Publish(publishCtx, record); publishErr != nil {
			result = "error"
			w.log.WarnContext(publishCtx, "outbox publish failed", "event_id", id, "err", publishErr)
			delay := w.config.Policy.JitteredDelay(attempts)
			_, err = db.Exec(txCtx, `UPDATE outbox_events SET attempts=attempts+1,last_error=$2,next_attempt_at=clock_timestamp()+$3::bigint*interval '1 microsecond' WHERE id=$1`, id, publishErr.Error(), delay.Microseconds())
		} else {
			result = "ok"
			_, err = db.Exec(txCtx, `UPDATE outbox_events SET published_at=clock_timestamp(),last_error=NULL WHERE id=$1`, id)
		}
		if err != nil {
			return fmt.Errorf("update outbox event: %w", err)
		}
		return nil
	})
	if err == nil && handled {
		w.metrics.OutboxPublished(ctx, result)
	}
	return err
}
