package generated_test

import (
	"reflect"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	pushv1 "github.com/murmyauuu/template/internal/generated/push/v1"
	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
)

const (
	contractTripID      = "trip_id"
	contractTrip        = "trip"
	contractTripType    = "tripgo.trip.v1.Trip"
	contractWatchMethod = "WatchTripPositions"
)

func TestTripFieldNumbers(t *testing.T) {
	file := tripv1.File_trip_v1_trip_service_proto
	for name, fields := range map[protoreflect.Name][]protoreflect.Name{
		"Coordinates":       {"latitude", "longitude"},
		"Trip":              {"id", "user_id", "driver_id", "start_point", "end_point", "price", "status", "started_at", "finished_at", "last_position_at"},
		"Position":          {"id", contractTripID, "coordinates", "recorded_at"},
		"CreateTripRequest": {"user_id", "driver_id", "start_point", "end_point", "price"},
		"GetTripRequest":    {contractTripID}, "FinishTripRequest": {contractTripID},
		"AddPositionRequest":    {contractTripID, "coordinates", "recorded_at"},
		"ListPositionsRequest":  {contractTripID, "from", "to", "limit"},
		"ListPositionsResponse": {"positions"}, "WatchTripPositionsRequest": {contractTripID},
	} {
		t.Run(string(name), func(t *testing.T) {
			message := file.Messages().ByName(name)
			if message == nil || message.Fields().Len() != len(fields) {
				t.Fatalf("неверный состав полей %s", name)
			}
			for i, fieldName := range fields {
				field := message.Fields().ByName(fieldName)
				if field == nil || field.Number() != protoreflect.FieldNumber(i+1) {
					t.Fatalf("поле %s.%s должно иметь номер %d", name, fieldName, i+1)
				}
			}
		})
	}
	if file.Messages().ByName("Trip").Fields().ByName("price").Kind() != protoreflect.Int64Kind ||
		file.Messages().ByName("WatchTripPositionsRequest").Fields().ByName(contractTripID).Kind() != protoreflect.StringKind {
		t.Fatal("изменены типы цены или идентификатора подписки")
	}
	status := file.Enums().ByName("TripStatus").Values().ByNumber(0)
	if status == nil || status.Name() != "TRIP_STATUS_UNSPECIFIED" {
		t.Fatal("нулевой статус должен быть TRIP_STATUS_UNSPECIFIED")
	}
}

func TestTripServiceDescriptor(t *testing.T) {
	service := tripv1.File_trip_v1_trip_service_proto.Services().ByName("TripService")
	if service == nil || service.FullName() != "tripgo.trip.v1.TripService" || service.Methods().Len() != 6 {
		t.Fatal("ожидались шесть методов TripService")
	}
	for name, types := range map[protoreflect.Name][2]protoreflect.FullName{
		"CreateTrip":        {"tripgo.trip.v1.CreateTripRequest", contractTripType},
		"GetTrip":           {"tripgo.trip.v1.GetTripRequest", contractTripType},
		"FinishTrip":        {"tripgo.trip.v1.FinishTripRequest", contractTripType},
		"AddPosition":       {"tripgo.trip.v1.AddPositionRequest", "tripgo.trip.v1.Position"},
		"ListPositions":     {"tripgo.trip.v1.ListPositionsRequest", "tripgo.trip.v1.ListPositionsResponse"},
		contractWatchMethod: {"tripgo.trip.v1.WatchTripPositionsRequest", "tripgo.trip.v1.Position"},
	} {
		method := service.Methods().ByName(name)
		if method == nil || method.Input().FullName() != types[0] || method.Output().FullName() != types[1] ||
			method.IsStreamingClient() || method.IsStreamingServer() != (name == contractWatchMethod) {
			t.Fatalf("неверный дескриптор метода %s", name)
		}
	}
	grpc := tripv1.TripService_ServiceDesc
	if len(grpc.Methods) != 5 || len(grpc.Streams) != 1 || grpc.Streams[0].StreamName != contractWatchMethod ||
		!grpc.Streams[0].ServerStreams || grpc.Streams[0].ClientStreams {
		t.Fatal("gRPC-дескриптор не содержит ожидаемую серверную подписку")
	}
}

func TestLocalPushPackageMapping(t *testing.T) {
	const packagePath = "github.com/murmyauuu/template/internal/generated/push/v1"
	if reflect.TypeFor[pushv1.SendPushRequest]().PkgPath() != packagePath ||
		reflect.TypeFor[pushv1.PushServiceClient]().PkgPath() != packagePath {
		t.Fatal("оба генератора должны использовать локальный пакет pushv1")
	}
	if pushv1.PushService_ServiceDesc.ServiceName != "tripgo.push.v1.PushService" ||
		pushv1.PushService_SendPush_FullMethodName != "/tripgo.push.v1.PushService/SendPush" {
		t.Fatal("изменён опубликованный путь вызова Push Service")
	}
}

func TestProtobufRoundTrip(t *testing.T) {
	stamp := timestamppb.New(time.Date(2026, time.December, 10, 12, 0, 0, 123456789, time.UTC))
	for _, message := range []proto.Message{
		&tripv1.Trip{Id: contractTrip, Price: 9007199254740993, Status: tripv1.TripStatus_TRIP_STATUS_ACTIVE, StartedAt: stamp},
		&tripv1.Trip{Id: "finished", FinishedAt: timestamppb.New(time.Time{}), LastPositionAt: stamp},
		&tripv1.ListPositionsRequest{TripId: contractTrip, From: stamp, Limit: 10},
		&tripv1.WatchTripPositionsRequest{TripId: contractTrip},
		&pushv1.SendPushRequest{RequestId: "request", RecipientId: "driver", Kind: pushv1.PushKind_PUSH_KIND_REQUEST_POSITION, Data: map[string]string{contractTripID: contractTrip}},
		&pushv1.SendPushResponse{MessageId: "message", AcceptedAt: stamp},
	} {
		t.Run(string(message.ProtoReflect().Descriptor().FullName()), func(t *testing.T) {
			data, err := proto.Marshal(message)
			if err != nil {
				t.Fatalf("сериализация: %v", err)
			}
			decoded := message.ProtoReflect().New().Interface()
			if err := proto.Unmarshal(data, decoded); err != nil {
				t.Fatalf("десериализация: %v", err)
			}
			if !proto.Equal(message, decoded) {
				t.Fatalf("сообщение изменилось после двоичного преобразования: %v", decoded)
			}
		})
	}
}
