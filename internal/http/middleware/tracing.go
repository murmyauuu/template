package middleware

import (
	"net/http"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
)

// Tracing оборачивает роутер в otelhttp: он извлекает traceparent через
// W3C TraceContext, создаёт server span и завершает его с корректным статусом.
// Собственные метрики otelhttp отключены — их пишет Metrics, где http.route
// доступен как шаблон маршрута.
func Tracing(next http.Handler) http.Handler {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r)

		span := trace.SpanFromContext(r.Context())
		rc := chi.RouteContext(r.Context())
		if span == nil || rc == nil || rc.RoutePattern() == "" {
			return
		}
		pattern := rc.RoutePattern()
		span.SetName(r.Method + " " + pattern)
		span.SetAttributes(attribute.String("http.route", pattern))
	})
	return otelhttp.NewHandler(handler, "http.request",
		otelhttp.WithMeterProvider(noop.NewMeterProvider()),
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
			return r.Method + " " + r.URL.Path
		}),
	)
}
