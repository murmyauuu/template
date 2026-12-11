//go:build integration

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"

	"github.com/murmyauuu/template/api"
	"github.com/murmyauuu/template/internal/config"
	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
)

func TestKafkaFinishPublishesEvent(t *testing.T) {
	addresses, topic := os.Getenv("TRIPGO_TEST_KAFKA_BROKERS"), os.Getenv("TRIPGO_TEST_KAFKA_EVENTS_TOPIC")
	if addresses == "" || topic == "" {
		t.Skip("нужны тестовый топик событий и адрес Kafka")
	}
	brokers := strings.Split(addresses, ",")
	server := startTripTest(t, config.Kafka{
		Brokers: brokers, EventsTopic: topic, CommandsTopic: topic + ".commands",
		CommandsDLQTopic: topic + ".commands.dlq", ConsumerGroup: "tripgo-producer-test-" + uuid.NewString(),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	point := &tripv1.Coordinates{Latitude: 58, Longitude: 39}
	client := tripv1.NewTripServiceClient(server.conn)
	trip, err := client.CreateTrip(ctx, &tripv1.CreateTripRequest{
		DriverId: server.driverID, UserId: uuid.NewString(), StartPoint: point, EndPoint: point, Price: 125,
	}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatal(err)
	}
	value := readHTTPTrip(t, ctx, http.MethodPost, server.httpAddr+"/api/v1/trips/"+trip.GetId()+"/finish")
	if value.Status != api.Completed || value.FinishedAt == nil {
		t.Fatalf("POST finish не вернул завершённую поездку: %v", value)
	}

	kafka, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer kafka.Close()
	assertCompletedEvent(t, readCompletedEvent(t, ctx, kafka, trip.GetId()), value)
}

func readCompletedEvent(t *testing.T, ctx context.Context, kafka *kgo.Client, tripID string) *kgo.Record {
	t.Helper()
	for {
		poll := kafka.PollRecords(ctx, 16)
		if err := poll.Err(); err != nil {
			t.Fatalf("не удалось прочитать событие для поездки %s: %v", tripID, err)
		}
		for _, record := range poll.Records() {
			if string(record.Key) == tripID {
				return record
			}
		}
	}
}

func assertCompletedEvent(t *testing.T, record *kgo.Record, value api.Trip) {
	t.Helper()
	var event struct {
		ID         uuid.UUID `json:"event_id"`
		Type       string    `json:"event_type"`
		TripID     uuid.UUID `json:"trip_id"`
		DriverID   uuid.UUID `json:"driver_id"`
		UserID     uuid.UUID `json:"user_id"`
		Price      int64     `json:"price"`
		StartedAt  time.Time `json:"started_at"`
		FinishedAt time.Time `json:"finished_at"`
		OccurredAt time.Time `json:"occurred_at"`
	}
	if err := json.Unmarshal(record.Value, &event); err != nil {
		t.Fatal(err)
	}
	if event.ID == uuid.Nil || event.Type != "trip.completed" || event.TripID != value.Id || event.DriverID != value.DriverId ||
		event.UserID != value.UserId || event.Price != value.Price || !event.FinishedAt.Equal(*value.FinishedAt) ||
		!event.StartedAt.Equal(value.StartedAt) || event.OccurredAt.Before(event.FinishedAt) {
		t.Fatalf("событие не соответствует завершённой поездке: %+v", event)
	}
	headers := make(map[string]string, len(record.Headers))
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	if string(record.Key) != event.TripID.String() || headers["event_id"] != event.ID.String() ||
		headers["event_type"] != event.Type || headers["content-type"] != "application/json" {
		t.Fatalf("неверный ключ или заголовки события: %q, %v", record.Key, headers)
	}
}
