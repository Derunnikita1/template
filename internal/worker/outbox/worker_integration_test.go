//go:build integration

package outbox_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
	"github.com/Derunnikita1/template/internal/infra/kafka"
	"github.com/Derunnikita1/template/internal/infra/postgres/transaction"
	"github.com/Derunnikita1/template/internal/infra/resilience"
	repository "github.com/Derunnikita1/template/internal/repository/trip"
	"github.com/Derunnikita1/template/internal/usecase/trip/finish"
	"github.com/Derunnikita1/template/internal/worker/outbox"
)

type publishFunc func(context.Context, *kgo.Record) error

func (f publishFunc) Publish(ctx context.Context, r *kgo.Record) error { return f(ctx, r) }

type metrics struct{}

func (metrics) OutboxPublished(context.Context, string)       {}
func (metrics) OutboxPending(context.Context, int64, float64) {}
func (metrics) TripCompleted(context.Context)                 {}

type fixedClock struct{ at time.Time }

func (c fixedClock) Now() time.Time { return c.at }

type completionRecorder struct{ *kafka.Outbox }

func (completionRecorder) TripCompleted(context.Context, domaintrip.Trip) {}

func isolatedPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL is required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	name := "outbox_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	schema := pgx.Identifier{name}.Sanitize()
	// The schema name is generated here and quoted as an SQL identifier.
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	migration, err := os.ReadFile("../../../migrations/00005_outbox_events.sql")
	if err != nil {
		t.Fatal(err)
	}
	up, _, _ := strings.Cut(string(migration), "-- +goose Down")
	if _, err = pool.Exec(ctx, up); err != nil {
		t.Fatal(err)
	}
	return pool
}

func TestOutboxRollbackRecoveryAndCompetingPublishers(t *testing.T) {
	pool := isolatedPool(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	tx := transaction.NewManager(pool)
	store := kafka.NewOutbox(pool)
	now := time.Now()
	trip := domaintrip.Trip{ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), StartedAt: now, FinishedAt: &now}
	rollback := errors.New("rollback")
	err := tx.Do(ctx, func(ctx context.Context) error {
		if err := store.StoreCompletion(ctx, trip); err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM outbox_events").Scan(&count); err != nil || count != 0 {
		t.Fatalf("rows after rollback=%d, err=%v", count, err)
	}
	if err := tx.Do(ctx, func(ctx context.Context) error { return store.StoreCompletion(ctx, trip) }); err != nil {
		t.Fatal(err)
	}
	cfg := outbox.Config{Topic: "events", Batch: 1, Timeout: 3 * time.Second, Policy: resilience.Policy{Initial: time.Second, Max: time.Second, Multiplier: 2}}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	offline := outbox.New(pool, publishFunc(func(context.Context, *kgo.Record) error { return errors.New("broker unavailable") }), metrics{}, cfg, log)
	offline.Poll(ctx)
	var attempts int
	if err := pool.QueryRow(ctx, "SELECT attempts FROM outbox_events WHERE published_at IS NULL AND last_error IS NOT NULL").Scan(&attempts); err != nil || attempts != 1 {
		t.Fatalf("attempts=%d, err=%v", attempts, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE outbox_events SET next_attempt_at=now()"); err != nil {
		t.Fatal(err)
	}
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	broker := publishFunc(func(ctx context.Context, _ *kgo.Record) error {
		if calls.Add(1) == 1 {
			close(entered)
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	first, second := outbox.New(pool, broker, metrics{}, cfg, log), outbox.New(pool, broker, metrics{}, cfg, log)
	go func() { defer close(done); first.Poll(ctx) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	second.Poll(ctx)
	close(release)
	<-done
	if calls.Load() != 1 {
		t.Fatalf("published %d times", calls.Load())
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL").Scan(&count); err != nil || count != 1 {
		t.Fatalf("published rows=%d, err=%v", count, err)
	}
}

func TestFinishAndOutboxCommitTogether(t *testing.T) {
	pool := isolatedPool(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for _, file := range []string{"00001_trips.sql", "00002_trip_status_history.sql"} {
		migration, err := os.ReadFile("../../../migrations/" + file)
		if err != nil {
			t.Fatal(err)
		}
		up, _, _ := strings.Cut(string(migration), "-- +goose Down")
		if _, err := pool.Exec(ctx, up); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, "ALTER TABLE trips ADD COLUMN last_position_at TIMESTAMPTZ"); err != nil {
		t.Fatal(err)
	}
	repo := repository.New(pool)
	now := time.Now().UTC()
	active := domaintrip.Trip{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(),
		Status: domaintrip.StatusActive, StartedAt: now, CreatedAt: now, UpdatedAt: now,
	}
	if err := repo.Create(ctx, active); err != nil {
		t.Fatal(err)
	}
	uc := finish.New(repo, repo, transaction.NewManager(pool), metrics{}, fixedClock{now.Add(time.Minute)},
		slog.New(slog.NewTextHandler(io.Discard, nil)), completionRecorder{kafka.NewOutbox(pool)})
	if _, err := pool.Exec(ctx, "ALTER TABLE outbox_events ADD CONSTRAINT reject_event CHECK (false)"); err != nil {
		t.Fatal(err)
	}
	if _, err := uc.Execute(ctx, active.ID); err == nil {
		t.Fatal("expected outbox insert failure")
	}
	saved, err := repo.GetByID(ctx, active.ID)
	if err != nil || saved.Status != domaintrip.StatusActive || saved.FinishedAt != nil {
		t.Fatalf("trip update survived rollback: status=%q finish=%v err=%v", saved.Status, saved.FinishedAt, err)
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trip_status_history WHERE trip_id=$1", active.ID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("history survived rollback: count=%d err=%v", count, err)
	}
	if _, err := pool.Exec(ctx, "ALTER TABLE outbox_events DROP CONSTRAINT reject_event"); err != nil {
		t.Fatal(err)
	}
	if _, err := uc.Execute(ctx, active.ID); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events e JOIN trips t ON t.id=e.aggregate_id
		WHERE t.id=$1 AND t.status='completed' AND e.event_type='trip.completed'`, active.ID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("committed completion count=%d err=%v", count, err)
	}
}
