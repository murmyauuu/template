package telemetry

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/url"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

type Config struct {
	ServiceName string
	Version     string
	Endpoint    string
	Protocol    string
	Sampler     string
	SamplerArg  string
	LogLevel    slog.Level
}

func Setup(ctx context.Context, cfg Config) (*slog.Logger, func(context.Context) error, error) {
	closers := make([]func(context.Context) error, 0, 2)
	shutdown := func(ctx context.Context) error {
		var result error
		for i := len(closers) - 1; i >= 0; i-- {
			result = errors.Join(result, closers[i](ctx))
		}
		return result
	}
	res, err := resource.New(ctx,
		resource.WithAttributes(
			attribute.String("service.name", cfg.ServiceName),
			attribute.String("service.version", buildVersion()),
			attribute.String("service.namespace", "tripgo"),
			attribute.String("deployment.environment", "local"),
		),
		resource.WithFromEnv(),
		resource.WithTelemetrySDK(),
	)
	if err != nil {
		return nil, shutdown, err
	}

	traceExporter, metricExporter, err := newExporters(ctx, cfg)
	if err != nil {
		return nil, shutdown, err
	}
	sampler, err := samplerFrom(cfg.Sampler, cfg.SamplerArg)
	if err != nil {
		return nil, shutdown, err
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithBatcher(traceExporter, sdktrace.WithBatchTimeout(time.Second)),
		sdktrace.WithSampler(sampler),
	)
	closers = append(closers, tp.Shutdown)
	otel.SetTracerProvider(tp)

	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExporter)),
	)
	closers = append(closers, mp.Shutdown)
	otel.SetMeterProvider(mp)

	otel.SetTextMapPropagator(propagation.TraceContext{})

	logger := newLogger(os.Stdout, cfg.LogLevel, cfg.ServiceName)

	return logger, shutdown, nil
}

func newExporters(ctx context.Context, cfg Config) (sdktrace.SpanExporter, sdkmetric.Exporter, error) {
	if cfg.Protocol == "grpc" {
		traceOpts := []otlptracegrpc.Option{}
		metricOpts := []otlpmetricgrpc.Option{}
		if endpoint := grpcEndpoint(cfg.Endpoint); endpoint != "" {
			traceOpts = append(traceOpts, otlptracegrpc.WithEndpointURL(endpoint))
			metricOpts = append(metricOpts, otlpmetricgrpc.WithEndpointURL(endpoint))
		}
		traceExporter, err := otlptracegrpc.New(ctx, traceOpts...)
		if err != nil {
			return nil, nil, err
		}
		metricExporter, err := otlpmetricgrpc.New(ctx, metricOpts...)
		if err != nil {
			return nil, nil, err
		}
		return traceExporter, metricExporter, nil
	}

	traceOpts := []otlptracehttp.Option{}
	metricOpts := []otlpmetrichttp.Option{}
	if cfg.Endpoint != "" {
		traceOpts = append(traceOpts, otlptracehttp.WithEndpointURL(httpEndpoint(cfg.Endpoint, "/v1/traces")))
		metricOpts = append(metricOpts, otlpmetrichttp.WithEndpointURL(httpEndpoint(cfg.Endpoint, "/v1/metrics")))
	}
	traceExporter, err := otlptracehttp.New(ctx, traceOpts...)
	if err != nil {
		return nil, nil, err
	}
	metricExporter, err := otlpmetrichttp.New(ctx, metricOpts...)
	if err != nil {
		return nil, nil, err
	}
	return traceExporter, metricExporter, nil
}

func grpcEndpoint(endpoint string) string {
	if endpoint == "" {
		return ""
	}
	// OTLP-опция ожидает полный URL, а не пару host:port.
	if strings.Contains(endpoint, "://") {
		return endpoint
	}
	return "http://" + endpoint
}

func httpEndpoint(endpoint, path string) string {
	if endpoint == "" {
		return ""
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Host == "" {
		return endpoint
	}
	if parsed.Path == "" || parsed.Path == "/" {
		parsed.Path = path
	}
	return strings.TrimSuffix(parsed.String(), "/")
}

func buildVersion() string {
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	return "dev"
}

// newLogger добавляет service один раз к базовому логгеру: поле присутствует
// во всех записях, включая бизнес-события и panic recovered.
func newLogger(w io.Writer, level slog.Level, service string) *slog.Logger {
	handler := newTraceHandler(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level}))
	return slog.New(handler).With("service", service)
}

// NewLogger создаёт JSON-логгер для сообщений до сборки контейнера.
func NewLogger(w io.Writer, level slog.Level, service string) *slog.Logger {
	return newLogger(w, level, service)
}

func samplerFrom(name, arg string) (sdktrace.Sampler, error) {
	ratio := 1.0
	if arg != "" {
		parsed, err := strconv.ParseFloat(arg, 64)
		if err != nil || parsed < 0 || parsed > 1 {
			return nil, errors.New("OTEL_TRACES_SAMPLER_ARG must be a number between 0 and 1")
		}
		ratio = parsed
	}
	switch name {
	case "always_on":
		return sdktrace.AlwaysSample(), nil
	case "always_off":
		return sdktrace.NeverSample(), nil
	case "traceidratio":
		return sdktrace.TraceIDRatioBased(ratio), nil
	case "parentbased_always_on":
		return sdktrace.ParentBased(sdktrace.AlwaysSample()), nil
	case "parentbased_always_off":
		return sdktrace.ParentBased(sdktrace.NeverSample()), nil
	case "parentbased_traceidratio":
		return sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio)), nil
	default:
		return nil, errors.New("unsupported traces sampler")
	}
}
