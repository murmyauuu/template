package config

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"unicode"
)

func loadGRPC() (GRPC, error) {
	cfg := GRPC{
		Addr:     optional("GRPC_ADDR", ":9091"),
		PushAddr: optional("PUSH_GRPC_ADDR", ""),
	}
	if err := validateAddress("GRPC_ADDR", cfg.Addr, false); err != nil {
		return GRPC{}, err
	}
	if cfg.PushAddr != "" {
		if err := validateAddress("PUSH_GRPC_ADDR", cfg.PushAddr, true); err != nil {
			return GRPC{}, err
		}
	}
	return cfg, nil
}

func loadKafka() (Kafka, error) {
	var cfg Kafka
	for _, setting := range []struct {
		name     string
		fallback string
		value    *string
	}{
		{"TRIP_EVENTS_TOPIC", "trip.events.v1", &cfg.EventsTopic},
		{"TRIP_COMMANDS_TOPIC", "trip.commands.v1", &cfg.CommandsTopic},
		{"TRIP_COMMANDS_DLQ_TOPIC", "trip.commands.v1.dlq", &cfg.CommandsDLQTopic},
	} {
		value := optional(setting.name, setting.fallback)
		if value == "." || value == ".." || len(value) > 249 || strings.ContainsFunc(value, func(r rune) bool {
			return (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && !strings.ContainsRune("._-", r)
		}) {
			return Kafka{}, fmt.Errorf("%s должен содержать имя топика до 249 символов: буквы ASCII, цифры, точка, дефис или подчёркивание; . и .. запрещены", setting.name)
		}
		*setting.value = value
	}
	if cfg.EventsTopic == cfg.CommandsTopic || cfg.EventsTopic == cfg.CommandsDLQTopic || cfg.CommandsTopic == cfg.CommandsDLQTopic {
		return Kafka{}, fmt.Errorf("TRIP_EVENTS_TOPIC, TRIP_COMMANDS_TOPIC и TRIP_COMMANDS_DLQ_TOPIC должны различаться")
	}
	cfg.ConsumerGroup = optional("CONSUMER_GROUP", "trip-service")
	if strings.ContainsFunc(cfg.ConsumerGroup, unicode.IsControl) {
		return Kafka{}, fmt.Errorf("CONSUMER_GROUP не должен содержать управляющие символы")
	}
	value := optional("BROKER_BROKERS", "")
	if value == "" {
		return cfg, nil
	}
	cfg.Brokers = strings.Split(value, ",")
	for i, broker := range cfg.Brokers {
		cfg.Brokers[i] = strings.TrimSpace(broker)
		if err := validateAddress("BROKER_BROKERS", cfg.Brokers[i], true); err != nil {
			return Kafka{}, err
		}
	}
	return cfg, nil
}

func validateAddress(name, value string, requireHost bool) error {
	host, port, err := net.SplitHostPort(value)
	if err != nil || (requireHost && strings.TrimSpace(host) == "") || strings.ContainsAny(host, " /?#@\\\t\r\n") {
		return fmt.Errorf("%s должен содержать адрес в формате host:port", name)
	}
	number, err := strconv.Atoi(port)
	if err != nil || number < 1 || number > 65535 {
		return fmt.Errorf("%s должен содержать порт от 1 до 65535", name)
	}
	return nil
}
