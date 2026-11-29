package telemetry

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	positions "github.com/murmyauuu/template/internal/worker/positions"
)

// WorkerTracer реализует интерфейс пакета воркеров, не заставляя его зависеть
// от SDK. Ссылка на спан сканера передаётся как link, а не как родитель: задачи
// обрабатываются позже и как разная по времени работа.
type WorkerTracer struct {
	tracer trace.Tracer
}

func NewWorkerTracer() *WorkerTracer {
	return &WorkerTracer{tracer: otel.Tracer("trip-service")}
}

func (t *WorkerTracer) Start(ctx context.Context, traceID, spanID string, flags byte, remote bool) (context.Context, func(string)) {
	parentTrace, err := trace.TraceIDFromHex(traceID)
	if err != nil {
		return ctx, func(string) {}
	}
	parentSpan, err := trace.SpanIDFromHex(spanID)
	if err != nil {
		return ctx, func(string) {}
	}
	link := trace.Link{SpanContext: trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: parentTrace, SpanID: parentSpan,
		TraceFlags: trace.TraceFlags(flags), Remote: remote,
	})}

	ctx, span := t.tracer.Start(ctx, "position request",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithLinks(link),
	)
	return ctx, func(result string) {
		span.SetAttributes(attribute.String("position.request.result", result))
		if result != "success" {
			span.SetStatus(codes.Error, result)
		}
		span.End()
	}
}

// ScannerTracer создаёт спан одного цикла проверки. Его идентификаторы потом
// передаются воркерам как link, а не как родительский спан.
type ScannerTracer struct {
	tracer trace.Tracer
}

func NewScannerTracer() *ScannerTracer {
	return &ScannerTracer{tracer: otel.Tracer("trip-service")}
}

func (t *ScannerTracer) Start(ctx context.Context) (context.Context, func(string)) {
	ctx, span := t.tracer.Start(ctx, "stale check", trace.WithSpanKind(trace.SpanKindInternal))
	return ctx, func(result string) {
		span.SetAttributes(attribute.String("stale_check.result", result))
		if result != "success" {
			span.SetStatus(codes.Error, result)
		}
		span.End()
	}
}

func (t *ScannerTracer) Link(ctx context.Context) positions.Link {
	spanContext := trace.SpanContextFromContext(ctx)
	if !spanContext.IsValid() {
		return positions.Link{}
	}
	return positions.Link{
		TraceID:    spanContext.TraceID().String(),
		SpanID:     spanContext.SpanID().String(),
		TraceFlags: byte(spanContext.TraceFlags()),
		IsRemote:   spanContext.IsRemote(),
	}
}
