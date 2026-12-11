package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
)

const (
	completedEvent = "trip.completed"
	publishTimeout = 2 * time.Second
)

type recordWriter interface {
	TryProduce(context.Context, *kgo.Record, func(*kgo.Record, error))
	Close()
}

type Producer struct {
	writer    recordWriter
	topic     string
	published metric.Int64Counter
	duration  metric.Float64Histogram
	tracer    trace.Tracer
}

func NewProducer(brokers []string, topic string, meter metric.Meter) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DisableIdempotentWrite(),
		kgo.RecordRetries(0),
		kgo.RecordDeliveryTimeout(publishTimeout),
		kgo.ProduceRequestTimeout(publishTimeout),
	)
	if err != nil {
		return nil, fmt.Errorf("создать Kafka-клиент: %w", err)
	}
	producer, err := newProducer(client, topic, meter)
	if err != nil {
		client.Close()
		return nil, err
	}
	return producer, nil
}

func newProducer(writer recordWriter, topic string, meter metric.Meter) (*Producer, error) {
	published, err := meter.Int64Counter("tripgo.events.published")
	if err != nil {
		return nil, fmt.Errorf("создать счётчик публикаций: %w", err)
	}
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("создать гистограмму публикаций: %w", err)
	}
	return &Producer{
		writer: writer, topic: topic, published: published, duration: duration, tracer: otel.Tracer("trip-service/kafka"),
	}, nil
}

func (p *Producer) PublishTripCompleted(ctx context.Context, value domaintrip.Trip) (err error) {
	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	destination := attribute.String("messaging.destination.name", p.topic)
	ctx, span := p.tracer.Start(ctx, "publish "+p.topic, trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(destination))
	defer span.End()
	defer func() {
		result := "ok"
		if err != nil {
			result = "error"
			span.RecordError(err)
			span.SetStatus(codes.Error, "ошибка публикации")
		}
		p.published.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", completedEvent), attribute.String("result", result)))
		p.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(destination))
	}()

	if value.FinishedAt == nil {
		return errors.New("поездка без времени завершения")
	}
	eventID, err := uuid.NewRandom()
	if err != nil {
		return fmt.Errorf("создать event_id: %w", err)
	}
	body, err := json.Marshal(tripCompletedEvent{
		EventID: eventID, EventType: completedEvent, TripID: value.Id, UserID: value.UserId,
		DriverID: value.DriverId, Price: value.Price, StartedAt: value.StartedAt.UTC(),
		FinishedAt: value.FinishedAt.UTC(), OccurredAt: started.UTC(),
	})
	if err != nil {
		return fmt.Errorf("закодировать событие: %w", err)
	}
	headers := []kgo.RecordHeader{
		{Key: "event_type", Value: []byte(completedEvent)},
		{Key: "event_id", Value: []byte(eventID.String())},
		{Key: "content-type", Value: []byte("application/json")},
	}
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	for key, val := range carrier {
		headers = append(headers, kgo.RecordHeader{Key: key, Value: []byte(val)})
	}
	record := &kgo.Record{Topic: p.topic, Key: []byte(value.Id.String()), Value: body, Headers: headers}
	ack := make(chan error, 1)
	p.writer.TryProduce(ctx, record, func(_ *kgo.Record, err error) { ack <- err })
	select {
	case err := <-ack:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Producer) Close() {
	p.writer.Close()
}

type tripCompletedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}
