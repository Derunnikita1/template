//go:build integration

package tripcommands_test

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/Derunnikita1/template/internal/consumer/tripcommands"
	"github.com/Derunnikita1/template/internal/infra/kafka"
	"github.com/Derunnikita1/template/internal/infra/postgres/transaction"
	repository "github.com/Derunnikita1/template/internal/repository/trip"
	"github.com/Derunnikita1/template/internal/usecase/trip/create"
)

type clock struct{}

func (clock) Now() time.Time { return time.Now().UTC() }

type ids struct{}

func (ids) New() uuid.UUID { return uuid.New() }

type recorder struct{ results chan string }

func (r recorder) Command(_ context.Context, result string) { r.results <- result }
func (recorder) TripCreated(context.Context)                {}
func (recorder) Publish(context.Context, string, float64)   {}
func (recorder) Lag(context.Context, int64)                 {}

func TestKafkaCommandCreatesOneTripAndSkipsPoisonRecord(t *testing.T) {
	databaseURL, broker := os.Getenv("DATABASE_URL"), os.Getenv("BROKER_BROKERS")
	if databaseURL == "" || broker == "" {
		t.Skip("DATABASE_URL and BROKER_BROKERS are required")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	spans := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	tracer := provider.Tracer("test")
	poolConfig, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	poolConfig.ConnConfig.Tracer = otelpgx.NewTracer(otelpgx.WithTracerProvider(provider))
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	brokers := strings.Split(broker, ",")
	brokerClient, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(brokerClient.Close)

	suffix := uuid.NewString()
	topic, group := "test-trip.commands."+suffix, "test-trip-service-"+suffix
	dlq := topic + ".dlq"
	admin := kadm.NewClient(brokerClient)
	topics, err := admin.CreateTopics(ctx, 1, 1, nil, topic, dlq)
	if err != nil {
		t.Fatal(err)
	}
	for _, result := range topics {
		if result.Err != nil {
			t.Fatal(result.Err)
		}
	}
	driverID, commandID := uuid.New(), uuid.New()
	t.Cleanup(func() {
		cleanupCtx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM trips WHERE driver_id = $1", driverID); err != nil {
			t.Error(err)
		}
		_, _ = admin.DeleteGroups(cleanupCtx, group)
		_, _ = admin.DeleteTopics(cleanupCtx, topic, dlq)
	})

	results := make(chan string, 8)
	metrics := recorder{results: results}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	repo := repository.New(pool)
	createTrip := create.New(repo, repo, transaction.NewManager(pool), metrics, clock{}, ids{}, log)
	command := create.NewCommand(createTrip, repo, 3*time.Second)
	publisher, err := kafka.NewPublisher(brokers, 3*time.Second, metrics, tracer)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(publisher.Close)
	handler := tripcommands.New(command, publisher, dlq, metrics, tracer, log)
	consumer, err := kafka.NewConsumer(brokers, topic, group, 3*time.Second, handler, metrics, log)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); consumer.Run(runCtx, ctx) }()
	t.Cleanup(func() { stop(); <-done })

	userID := uuid.New()
	traceIDs := make([]trace.TraceID, 0, 3)
	for _, value := range [][]byte{[]byte("{broken"), commandJSON(commandID, userID, driverID), commandJSON(commandID, userID, driverID)} {
		record := &kgo.Record{Topic: topic, Key: []byte(driverID.String()), Value: value}
		publishCtx, parent := tracer.Start(ctx, "submit command")
		traceIDs = append(traceIDs, parent.SpanContext().TraceID())
		err := publisher.Publish(publishCtx, record)
		parent.End()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, expected := range []string{"dlq", "ok", "duplicate"} {
		select {
		case got := <-results:
			if got != expected {
				t.Fatalf("got result %q, want %q", got, expected)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	stop()
	<-done
	assertTraceChain(t, spans.Ended(), traceIDs[1])
	offsets, err := admin.FetchOffsets(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	offset, ok := offsets.Lookup(topic, 0)
	if !ok || offset.Err != nil || offset.At != 3 {
		t.Fatalf("unexpected committed offset: %v", offset)
	}
	var trips int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id = $1", driverID).Scan(&trips); err != nil || trips != 1 {
		t.Fatalf("trips = %d, err = %v", trips, err)
	}
	var recordedID uuid.UUID
	if err := pool.QueryRow(ctx, "SELECT trip_id FROM processed_commands WHERE command_id = $1", commandID).Scan(&recordedID); err != nil || recordedID == uuid.Nil {
		t.Fatalf("command receipt = %v, err = %v", recordedID, err)
	}
}

func assertTraceChain(t *testing.T, spans []sdktrace.ReadOnlySpan, id trace.TraceID) {
	t.Helper()
	var publish, consume sdktrace.ReadOnlySpan
	for _, span := range spans {
		if span.SpanContext().TraceID() != id {
			continue
		}
		switch span.SpanKind() {
		case trace.SpanKindProducer:
			publish = span
		case trace.SpanKindConsumer:
			consume = span
		}
	}
	if publish == nil || consume == nil || consume.Parent().SpanID() != publish.SpanContext().SpanID() {
		t.Fatal("consume is not a child of publish")
	}
	for _, span := range spans {
		if span.SpanContext().TraceID() == id && span.Parent().SpanID() == consume.SpanContext().SpanID() &&
			strings.Contains(span.Name(), "INSERT") {
			return
		}
	}
	t.Fatal("no PostgreSQL INSERT under consume")
}
