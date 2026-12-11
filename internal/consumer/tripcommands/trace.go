package tripcommands

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func startConsumeSpan(ctx context.Context, tracer trace.Tracer, record *kgo.Record) (context.Context, trace.Span) {
	carrier := propagation.MapCarrier{}
	for _, header := range record.Headers {
		switch header.Key {
		case "traceparent", "tracestate":
			carrier.Set(header.Key, string(header.Value))
		}
	}
	ctx = propagation.TraceContext{}.Extract(trace.ContextWithSpanContext(ctx, trace.SpanContext{}), carrier)
	return tracer.Start(ctx, "consume "+record.Topic,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.destination.name", record.Topic),
			attribute.String("messaging.operation.type", "process"),
		),
	)
}
