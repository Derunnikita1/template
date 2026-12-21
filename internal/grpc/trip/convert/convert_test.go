package convert_test

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/Derunnikita1/template/internal/domain/trip"
	"github.com/Derunnikita1/template/internal/grpc/trip/convert"
)

func TestTimestampConversion(t *testing.T) {
	zero := time.Time{}
	entity := domaintrip.Trip{FinishedAt: &zero}
	if value := convert.Trip(entity); value.GetFinishedAt() != nil || value.GetStartedAt() != nil || value.GetLastPositionAt() != nil {
		t.Fatalf("zero times should be absent: %v", value)
	}
	if timestamp := convert.Position(domaintrip.Position{}).GetRecordedAt(); timestamp != nil {
		t.Fatalf("zero position time should be absent: %v", timestamp)
	}
	absent, err := convert.Time("recorded_at", nil)
	if err != nil || !absent.IsZero() {
		t.Fatalf("nil timestamp = %v, %v", absent, err)
	}
	expected := time.Date(2026, 12, 1, 0, 0, 0, 123, time.UTC)
	value := convert.Position(domaintrip.Position{RecordedAt: expected})
	actual, err := convert.Time("recorded_at", value.GetRecordedAt())
	if err != nil || !actual.Equal(expected) {
		t.Fatalf("round trip = %v, %v", actual, err)
	}
	if _, err := convert.Time("recorded_at", &timestamppb.Timestamp{Nanos: -1}); err == nil {
		t.Fatal("accepted invalid protobuf timestamp")
	}
}
