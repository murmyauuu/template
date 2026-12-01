package telemetry

import (
	"context"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	positions "github.com/murmyauuu/template/internal/worker/positions"
)

func TestScannerTracerReturnsLink(t *testing.T) {
	provider := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	tracer := &ScannerTracer{tracer: provider.Tracer("test")}

	ctx, finish := tracer.Start(context.Background())
	link := tracer.Link(ctx)
	finish(positions.ResultSuccess)

	if link.TraceID == "" || link.SpanID == "" {
		t.Fatalf("incomplete link: %+v", link)
	}
	if link.TraceFlags != 1 {
		t.Fatalf("flags = %d", link.TraceFlags)
	}
}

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
