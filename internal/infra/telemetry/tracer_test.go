package telemetry

import (
	"context"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestWorkerTracerLinksToScannerSpan(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	tracer := &WorkerTracer{tracer: provider.Tracer("test")}

	traceID, err := trace.TraceIDFromHex("00000000000000000000000000000001")
	if err != nil {
		t.Fatalf("trace id: %v", err)
	}
	spanID, err := trace.SpanIDFromHex("0000000000000001")
	if err != nil {
		t.Fatalf("span id: %v", err)
	}

	ctx, finish := tracer.Start(context.Background(), traceID.String(), spanID.String(), 1, true)
	finish("success")

	spans := recorder.Ended()
	if len(spans) != 1 {
		t.Fatalf("ended spans = %d", len(spans))
	}
	links := spans[0].Links()
	if len(links) != 1 || links[0].SpanContext.TraceID() != traceID || links[0].SpanContext.SpanID() != spanID {
		t.Fatalf("links = %+v", links)
	}
	if ctx == nil {
		t.Fatal("nil context returned")
	}
}
