package kafka

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/propagation"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
	"github.com/Derunnikita1/template/internal/infra/postgres/transaction"
)

type Outbox struct{ pool *pgxpool.Pool }

func NewOutbox(pool *pgxpool.Pool) *Outbox { return &Outbox{pool: pool} }

func (o *Outbox) StoreCompletion(ctx context.Context, trip domaintrip.Trip) error {
	record, err := completedRecord("", trip)
	if err != nil {
		return err
	}
	carrier := make(propagation.MapCarrier)
	(propagation.TraceContext{}).Inject(ctx, carrier)
	_, err = transaction.QuerierFromContext(ctx, o.pool).Exec(ctx, `INSERT INTO outbox_events (id,aggregate_type,aggregate_id,event_type,payload,trace_headers)
 VALUES ($1,'trip',$2,$3,$4,$5)`, string(record.Headers[1].Value), trip.ID, completedType, record.Value, carrier)
	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	return nil
}
