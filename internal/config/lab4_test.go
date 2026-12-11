package config

import (
	"reflect"
	"strings"
	"testing"
)

func TestLab4ConfigDefaults(t *testing.T) {
	setRequiredEnv(t)
	cfg, err := Load()
	if err != nil {
		t.Fatalf("чтение конфигурации: %v", err)
	}
	if cfg.GRPC.Addr != ":9091" || cfg.GRPC.PushAddr != "" {
		t.Fatalf("неверные значения gRPC: %+v", cfg.GRPC)
	}
	if len(cfg.Kafka.Brokers) != 0 || cfg.Kafka.EventsTopic != "trip.events.v1" ||
		cfg.Kafka.CommandsTopic != "trip.commands.v1" || cfg.Kafka.CommandsDLQTopic != "trip.commands.v1.dlq" || cfg.Kafka.ConsumerGroup != "trip-service" {
		t.Fatalf("неверные значения Kafka: %+v", cfg.Kafka)
	}
}

func TestPushGRPCDoesNotRequireHTTPURL(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv(testPushGRPCAddr, "push.test:9090")
	t.Setenv("PUSH_HTTP_URL", "")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GRPC.PushAddr != "push.test:9090" || cfg.Positions.PushURL != "" {
		t.Fatalf("gRPC = %+v, HTTP URL = %q", cfg.GRPC, cfg.Positions.PushURL)
	}
}

func TestLab4ConfigSettings(t *testing.T) {
	setRequiredEnv(t)
	for name, value := range map[string]string{
		testGRPCAddr: " [::1]:19091 ", testPushGRPCAddr: " push.test:19090 ",
		testBrokerBrokers: " broker-a:9092, [::1]:19092 ", testEventsTopic: "test.events",
		testCommandsTopic: "test.commands", testCommandsDLQTopic: "test.commands.dlq", testConsumerGroup: "test-service",
	} {
		t.Setenv(name, value)
	}
	cfg, err := Load()
	if err != nil {
		t.Fatalf("чтение конфигурации: %v", err)
	}
	if cfg.GRPC.Addr != "[::1]:19091" || cfg.GRPC.PushAddr != "push.test:19090" {
		t.Fatalf("неверные значения gRPC: %+v", cfg.GRPC)
	}
	if !reflect.DeepEqual(cfg.Kafka.Brokers, []string{"broker-a:9092", "[::1]:19092"}) ||
		cfg.Kafka.EventsTopic != "test.events" || cfg.Kafka.CommandsTopic != "test.commands" ||
		cfg.Kafka.CommandsDLQTopic != "test.commands.dlq" || cfg.Kafka.ConsumerGroup != "test-service" {
		t.Fatalf("неверные значения Kafka: %+v", cfg.Kafka)
	}
}

func TestLab4ConfigDoesNotExposeInvalidValue(t *testing.T) {
	for _, name := range []string{testGRPCAddr, testPushGRPCAddr, testBrokerBrokers, testEventsTopic} {
		t.Run(name, func(t *testing.T) {
			setRequiredEnv(t)
			value := "private-marker@invalid/address"
			t.Setenv(name, value)
			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), name) || strings.Contains(err.Error(), value) {
				t.Fatalf("ошибка должна содержать имя переменной, но не её значение: %v", err)
			}
		})
	}
}

func TestLoadRejectsInvalidMessagingNames(t *testing.T) {
	for _, setting := range []struct {
		name  string
		value string
	}{
		{testEventsTopic, "trip/events"},
		{testCommandsTopic, ".."},
		{testCommandsDLQTopic, strings.Repeat("t", 250)},
		{testConsumerGroup, "trip\nservice"},
	} {
		t.Run(setting.name, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv(setting.name, setting.value)
			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), setting.name) {
				t.Fatalf("ожидалась ошибка %s, получено: %v", setting.name, err)
			}
		})
	}
}

func TestLoadRejectsSharedKafkaTopics(t *testing.T) {
	for _, topics := range [][2]string{
		{testEventsTopic, testCommandsTopic},
		{testEventsTopic, testCommandsDLQTopic},
		{testCommandsTopic, testCommandsDLQTopic},
	} {
		t.Run(topics[0]+"+"+topics[1], func(t *testing.T) {
			setRequiredEnv(t)
			for _, name := range topics {
				t.Setenv(name, "same-topic")
			}
			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), topics[0]) || !strings.Contains(err.Error(), topics[1]) {
				t.Fatalf("ожидалась ошибка совпадения топиков: %v", err)
			}
		})
	}
}

func TestLoadRejectsInvalidBrokers(t *testing.T) {
	for _, value := range []string{"localhost", ":9092", "localhost:0", "localhost:65536", "http://localhost:9092", "localhost:9092,", "localhost:9092,,other:9092"} {
		t.Run(value, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv(testBrokerBrokers, value)
			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), testBrokerBrokers) {
				t.Fatalf("ожидалась ошибка BROKER_BROKERS, получено: %v", err)
			}
		})
	}
}

func TestLoadRejectsInvalidGRPCAddress(t *testing.T) {
	for _, value := range []string{"localhost", ":0", ":65536", ":grpc", "http://localhost:9091"} {
		t.Run(value, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv(testGRPCAddr, value)
			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), testGRPCAddr) {
				t.Fatalf("ожидалась ошибка GRPC_ADDR, получено: %v", err)
			}
		})
	}
}

func TestLoadRejectsInvalidPushGRPCAddress(t *testing.T) {
	for _, value := range []string{":9090", "push", "push:0", "push:65536", "http://push:9090", "push name:9090"} {
		t.Run(value, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv(testPushGRPCAddr, value)
			_, err := Load()
			if err == nil || !strings.Contains(err.Error(), testPushGRPCAddr) {
				t.Fatalf("ожидалась ошибка PUSH_GRPC_ADDR, получено: %v", err)
			}
		})
	}
}
