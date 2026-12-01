package push

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	positions "github.com/murmyauuu/template/internal/worker/positions"
)

func TestRequestPositionSuccess(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	driverID, tripID := uuid.New(), uuid.New()
	var got request
	var traceparent string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		traceparent = r.Header.Get("Traceparent")
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode request: %v", err)
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	provider := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	_, span := provider.Tracer("test").Start(context.Background(), "test")
	ctx := trace.ContextWithSpan(context.Background(), span)
	defer span.End()

	gateway := New(server.URL, time.Second)
	if err := gateway.RequestPosition(ctx, driverID, tripID); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.RequestID == "" || got.RecipientID != driverID || got.Kind != "REQUEST_POSITION" {
		t.Fatalf("request = %+v", got)
	}
	if got.Data["trip_id"] != tripID.String() {
		t.Fatalf("data = %+v", got.Data)
	}
	if traceparent == "" {
		t.Fatal("traceparent was not propagated")
	}
}

func TestRequestPositionClassifiesErrors(t *testing.T) {
	cases := []struct {
		name   string
		status int
		want   error
	}{
		{"client", http.StatusBadRequest, positions.ErrPushClient},
		{"server", http.StatusServiceUnavailable, positions.ErrPushServer},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
			}))
			defer server.Close()
			gateway := New(server.URL, time.Second)
			err := gateway.RequestPosition(context.Background(), uuid.New(), uuid.New())
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestRequestPositionTransportError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	url := server.URL
	server.Close()

	gateway := New(url, time.Second)
	err := gateway.RequestPosition(context.Background(), uuid.New(), uuid.New())
	if !errors.Is(err, positions.ErrPushTransport) {
		t.Fatalf("err = %v, want transport error", err)
	}
}
