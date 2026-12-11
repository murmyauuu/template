package tripcommands

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestConsumeSpanContinuesKafkaTrace(t *testing.T) {
	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	const parentID = "00f067aa0ba902b7"
	const traceState = "vendor=example"
	record := &kgo.Record{
		Topic: "trip.commands.v1",
		Headers: []kgo.RecordHeader{
			{Key: "traceparent", Value: []byte("00-" + traceID + "-" + parentID + "-01")},
			{Key: "tracestate", Value: []byte(traceState)},
		},
	}
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() {
		if err := tp.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	ctx, span := startConsumeSpan(context.Background(), tp.Tracer("test"), record)
	span.End()
	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("число consume-спанов = %d", len(spans))
	}
	if parent := spans[0].Parent(); !parent.IsRemote() || parent.TraceID().String() != traceID || parent.SpanID().String() != parentID {
		t.Fatalf("неверный удалённый родитель: %v", parent)
	}
	if spans[0].SpanKind() != trace.SpanKindConsumer || trace.SpanContextFromContext(ctx).TraceID().String() != traceID {
		t.Fatal("обработчик получил другую трассу")
	}
	if state := trace.SpanContextFromContext(ctx).TraceState().String(); state != traceState {
		t.Fatalf("неверный tracestate: %q", state)
	}
	record.Headers[0].Value = []byte("invalid")
	_, span = startConsumeSpan(ctx, tp.Tracer("test"), record)
	span.End()
	spans = recorder.Ended()
	if len(spans) != 2 || spans[1].Parent().IsValid() || spans[1].SpanContext().TraceID().String() == traceID {
		t.Fatal("некорректный заголовок не должен задавать родителя")
	}
}
