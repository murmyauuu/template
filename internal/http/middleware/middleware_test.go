package middleware

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

type fakeUpDown struct {
	metric.Int64UpDownCounter
	values []int64
}

func (f *fakeUpDown) Add(_ context.Context, value int64, _ ...metric.AddOption) {
	f.values = append(f.values, value)
}

type fakeHistogram struct {
	metric.Float64Histogram
	values []float64
}

func (f *fakeHistogram) Record(_ context.Context, value float64, _ ...metric.RecordOption) {
	f.values = append(f.values, value)
}

type fakeMeter struct {
	metric.Meter
	active   *fakeUpDown
	duration *fakeHistogram
}

func (m *fakeMeter) Int64UpDownCounter(string, ...metric.Int64UpDownCounterOption) (metric.Int64UpDownCounter, error) {
	return m.active, nil
}

func (m *fakeMeter) Float64Histogram(string, ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	return m.duration, nil
}

func TestTracingContinuesIncomingTrace(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})

	router := chi.NewRouter()
	router.Use(Tracing)
	router.Get("/api/v1/trips/{tripId}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/api/v1/trips/123", nil)
	req.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	router.ServeHTTP(httptest.NewRecorder(), req)

	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("spans = %d, want 1", len(spans))
	}
	span := spans[0]
	if got := span.SpanContext().TraceID().String(); got != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("trace_id = %s, want incoming trace id", got)
	}
	if span.SpanKind() != trace.SpanKindServer {
		t.Fatalf("span kind = %v, want server", span.SpanKind())
	}
	if span.Name() != "GET /api/v1/trips/{tripId}" {
		t.Fatalf("span name = %q, want template", span.Name())
	}
}

func TestMetricsActiveRequestsDuringHandler(t *testing.T) {
	active := &fakeUpDown{}
	meter := &fakeMeter{active: active, duration: &fakeHistogram{}}
	inside := make(chan []int64, 1)

	handler := Metrics(meter)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		inside <- append([]int64(nil), active.values...)
	}))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/v1/trips", nil))

	if got := <-inside; len(got) != 1 || got[0] != 1 {
		t.Fatalf("active while handling = %v, want [1]", got)
	}
	if len(active.values) != 2 || active.values[0] != 1 || active.values[1] != -1 {
		t.Fatalf("active calls = %v, want [1 -1]", active.values)
	}
}

func TestRecoverConvertsPanicBeforeReturning(t *testing.T) {
	rec := newStatusRecorder(httptest.NewRecorder())
	handler := Recover(nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("boom")
	}))

	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/trips", nil))

	if rec.Status() != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Status())
	}
}

func TestLoggingUsesServiceFromBaseLogger(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil)).With("service", "trip-service")
	handler := Logging(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/v1/trips", nil))

	var record map[string]any
	if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
		t.Fatalf("decode log record: %v", err)
	}
	if record["service"] != "trip-service" {
		t.Fatalf("service = %v, want trip-service", record["service"])
	}
}
