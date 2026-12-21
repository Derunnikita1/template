package push

import (
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestRetryAfter(t *testing.T) {
	now := time.Unix(60, 0)
	for _, tc := range []struct {
		code   codes.Code
		header string
		retry  bool
		delay  time.Duration
	}{
		{codes.ResourceExhausted, "2", true, 2 * time.Second},
		{codes.ResourceExhausted, "Thu, 01 Jan 1970 00:01:03 GMT", true, 3 * time.Second},
		{codes.Unavailable, "", true, -1},
		{codes.InvalidArgument, "2", false, 0},
	} {
		retry, delay := pushRetry(status.Error(tc.code, "test"), metadata.Pairs("retry-after", tc.header), now)
		if retry != tc.retry || delay != tc.delay {
			t.Fatalf("%v: %v %v", tc.code, retry, delay)
		}
	}
}
