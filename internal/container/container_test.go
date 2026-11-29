package container

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/metric/noop"

	"github.com/murmyauuu/template/api"
)

func TestRouterMapsInvalidParameterToProblem(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	meter := noop.NewMeterProvider().Meter("test")
	router := newRouter(api.Unimplemented{}, logger, meter)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/trips/not-a-uuid", nil)
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("content-type = %s", got)
	}
	var body api.Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode problem: %v", err)
	}
	if body.Code != "invalid_request" {
		t.Fatalf("code = %s", body.Code)
	}
	if body.Detail == nil || !strings.Contains(*body.Detail, "tripId") {
		t.Fatalf("detail = %v", body.Detail)
	}
	if strings.Contains(rec.Body.String(), "invalid UUID") {
		t.Fatalf("internal error leaked: %s", rec.Body.String())
	}
}
