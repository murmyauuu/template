package config

import (
	"testing"
	"time"
)

const (
	testPushURL          = "http://localhost:8090"
	testBrokerBrokers    = "BROKER_BROKERS"
	testConsumerGroup    = "CONSUMER_GROUP"
	testEventsTopic      = "TRIP_EVENTS_TOPIC"
	testCommandsTopic    = "TRIP_COMMANDS_TOPIC"
	testCommandsDLQTopic = "TRIP_COMMANDS_DLQ_TOPIC"
	testGRPCAddr         = "GRPC_ADDR"
	testPushGRPCAddr     = "PUSH_GRPC_ADDR"
)

func setRequiredEnv(t *testing.T) {
	t.Helper()
	t.Setenv("HTTP_ADDR", ":8080")
	t.Setenv("DATABASE_URL", "postgres://tripgo:placeholder@localhost:5432/tripgo?sslmode=disable")
	t.Setenv("LOG_LEVEL", "info")
	t.Setenv("PUSH_HTTP_URL", testPushURL)
	for name, value := range map[string]string{
		"SHUTDOWN_TIMEOUT":           "10s",
		"HTTP_READ_TIMEOUT":          "10s",
		"HTTP_READ_HEADER_TIMEOUT":   "5s",
		"HTTP_WRITE_TIMEOUT":         "15s",
		"HTTP_IDLE_TIMEOUT":          "60s",
		"DATABASE_MAX_CONN_LIFETIME": "30m",
		"DATABASE_CONNECT_TIMEOUT":   "5s",
		"DATABASE_QUERY_TIMEOUT":     "3s",
		"IDEMPOTENCY_TTL":            "24h",
		"DATABASE_MAX_CONNS":         "10",
		"DATABASE_MIN_CONNS":         "2",
	} {
		t.Setenv(name, value)
	}
	for _, name := range []string{
		"OTEL_SERVICE_NAME", "OTEL_EXPORTER_OTLP_ENDPOINT",
		"OTEL_EXPORTER_OTLP_PROTOCOL", "OTEL_TRACES_SAMPLER", "OTEL_TRACES_SAMPLER_ARG",
		"POSITION_CHECK_INTERVAL", "POSITION_STALE_AFTER", "POSITION_WORKERS",
		"POSITION_QUEUE_SIZE", "PUSH_REQUEST_TIMEOUT",
		testGRPCAddr, testPushGRPCAddr, testBrokerBrokers, testEventsTopic,
		testCommandsTopic, testCommandsDLQTopic, testConsumerGroup,
	} {
		t.Setenv(name, "")
	}
}

func TestTelemetryDefaults(t *testing.T) {
	setRequiredEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Telemetry.ServiceName != "trip-service" {
		t.Fatalf("service name = %s", cfg.Telemetry.ServiceName)
	}
	if cfg.Telemetry.Endpoint != "http://localhost:4318" {
		t.Fatalf("endpoint = %s", cfg.Telemetry.Endpoint)
	}
	if cfg.Telemetry.Protocol != "http/protobuf" {
		t.Fatalf("protocol = %s", cfg.Telemetry.Protocol)
	}
	if cfg.Telemetry.Sampler != "parentbased_always_on" {
		t.Fatalf("sampler = %s", cfg.Telemetry.Sampler)
	}
	if cfg.Telemetry.SamplerArg != "" {
		t.Fatalf("sampler arg = %s", cfg.Telemetry.SamplerArg)
	}
}

func TestTelemetryGRPCSettings(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4317")
	t.Setenv("OTEL_TRACES_SAMPLER", "traceidratio")
	t.Setenv("OTEL_TRACES_SAMPLER_ARG", "0.25")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Telemetry.Protocol != "grpc" || cfg.Telemetry.Endpoint != "localhost:4317" {
		t.Fatalf("telemetry = %+v", cfg.Telemetry)
	}
	if cfg.Telemetry.SamplerArg != "0.25" {
		t.Fatalf("sampler arg = %s", cfg.Telemetry.SamplerArg)
	}
}

func TestPositionDefaults(t *testing.T) {
	setRequiredEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Positions.CheckInterval != 30*time.Second || cfg.Positions.StaleAfter != time.Minute {
		t.Fatalf("durations = %+v", cfg.Positions)
	}
	if cfg.Positions.Workers != 4 || cfg.Positions.QueueSize != 100 {
		t.Fatalf("pool = %+v", cfg.Positions)
	}
	if cfg.Positions.PushURL != testPushURL || cfg.Positions.PushTimeout != time.Second {
		t.Fatalf("push = %+v", cfg.Positions)
	}
}

func TestPositionSettings(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("POSITION_CHECK_INTERVAL", "5s")
	t.Setenv("POSITION_STALE_AFTER", "15s")
	t.Setenv("POSITION_WORKERS", "2")
	t.Setenv("POSITION_QUEUE_SIZE", "7")
	t.Setenv("PUSH_HTTP_URL", "http://push.test:8090")
	t.Setenv("PUSH_REQUEST_TIMEOUT", "2s")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Positions.CheckInterval != 5*time.Second || cfg.Positions.StaleAfter != 15*time.Second {
		t.Fatalf("durations = %+v", cfg.Positions)
	}
	if cfg.Positions.Workers != 2 || cfg.Positions.QueueSize != 7 || cfg.Positions.PushTimeout != 2*time.Second {
		t.Fatalf("pool = %+v", cfg.Positions)
	}
}

func TestPositionRejectsInvalidSettings(t *testing.T) {
	cases := []struct {
		name  string
		key   string
		value string
	}{
		{"check interval", "POSITION_CHECK_INTERVAL", "0s"},
		{"stale after", "POSITION_STALE_AFTER", "wrong"},
		{"workers", "POSITION_WORKERS", "0"},
		{"queue size", "POSITION_QUEUE_SIZE", "-1"},
		{"push timeout", "PUSH_REQUEST_TIMEOUT", "0s"},
		{"push url", "PUSH_HTTP_URL", "push.test:8090"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv(c.key, c.value)
			if _, err := Load(); err == nil {
				t.Fatal("expected configuration error")
			}
		})
	}
}

func TestTelemetryRejectsInvalidSettings(t *testing.T) {
	cases := []struct {
		name  string
		key   string
		value string
	}{
		{"protocol", "OTEL_EXPORTER_OTLP_PROTOCOL", "grpc-web"},
		{"sampler", "OTEL_TRACES_SAMPLER", "sometimes"},
		{"sampler arg", "OTEL_TRACES_SAMPLER_ARG", "1.5"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv(c.key, c.value)
			if _, err := Load(); err == nil {
				t.Fatal("expected configuration error")
			}
		})
	}
}
