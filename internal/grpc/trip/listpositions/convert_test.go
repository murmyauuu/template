package listpositions

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
)

func TestToInputPreservesFilter(t *testing.T) {
	tripID := uuid.New()
	from := time.Date(2026, time.December, 1, 12, 0, 0, 123, time.UTC)
	to := from.Add(time.Hour)
	req := &tripv1.ListPositionsRequest{
		TripId: tripID.String(), From: timestamppb.New(from), To: timestamppb.New(to), Limit: 17,
	}
	got, err := toInput(req)
	if err != nil {
		t.Fatalf("конвертация запроса: %v", err)
	}
	if got.TripId != tripID || got.Filter.From == nil || got.Filter.To == nil || got.Filter.Limit != 17 {
		t.Fatalf("вход сценария = %+v", got)
	}
	if !got.Filter.From.Equal(from) || !got.Filter.To.Equal(to) || got.Filter.From.Location() != time.UTC || got.Filter.To.Location() != time.UTC {
		t.Fatalf("границы фильтра = %+v", got.Filter)
	}
	*got.Filter.From = to
	if !req.From.AsTime().Equal(from) {
		t.Fatal("изменение результата затронуло исходный запрос")
	}
}

func TestToInputRejectsInvalidTimestamps(t *testing.T) {
	for _, field := range []string{"from", "to"} {
		for _, tc := range []struct {
			name  string
			value *timestamppb.Timestamp
		}{
			{name: "до первого года", value: &timestamppb.Timestamp{Seconds: -62135596801}},
			{name: "после 9999 года", value: &timestamppb.Timestamp{Seconds: 253402300800}},
			{name: "отрицательные наносекунды", value: &timestamppb.Timestamp{Nanos: -1}},
			{name: "переполнение наносекунд", value: &timestamppb.Timestamp{Nanos: 1000000000}},
		} {
			t.Run(field+"/"+tc.name, func(t *testing.T) {
				req := &tripv1.ListPositionsRequest{TripId: uuid.NewString()}
				if field == "from" {
					req.From = tc.value
				} else {
					req.To = tc.value
				}
				got, err := toInput(req)
				var validation domaintrip.ValidationError
				if !errors.As(err, &validation) || validation.Field != field || validation.Reason == "" {
					t.Fatalf("ошибка = %v, нужна ошибка валидации поля %s", err, field)
				}
				if got.TripId != uuid.Nil || got.Filter.From != nil || got.Filter.To != nil || got.Filter.Limit != 0 {
					t.Fatalf("при ошибке получен непустой вход: %+v", got)
				}
			})
		}
	}
}

func TestToInputRejectsInvalidTripID(t *testing.T) {
	for _, tc := range []struct {
		name string
		req  *tripv1.ListPositionsRequest
	}{
		{name: "нет запроса"},
		{name: "нет идентификатора", req: &tripv1.ListPositionsRequest{}},
		{name: "не UUID", req: &tripv1.ListPositionsRequest{TripId: "invalid"}},
		{name: "нулевой UUID", req: &tripv1.ListPositionsRequest{TripId: uuid.Nil.String()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := toInput(tc.req)
			var validation domaintrip.ValidationError
			if !errors.As(err, &validation) || validation.Field != "trip_id" {
				t.Fatalf("ошибка = %v, нужна ошибка валидации поля trip_id", err)
			}
		})
	}
}

func TestToInputPreservesOptionalAndZeroTimes(t *testing.T) {
	zero := timestamppb.New(time.Time{})
	epoch := &timestamppb.Timestamp{}
	latest := &timestamppb.Timestamp{Seconds: 253402300799, Nanos: 999999999}
	for _, tc := range []struct {
		name string
		from *timestamppb.Timestamp
		to   *timestamppb.Timestamp
	}{
		{name: "нет границ"},
		{name: "только from", from: epoch},
		{name: "только to", to: epoch},
		{name: "нулевое время Go", from: zero, to: zero},
		{name: "весь диапазон protobuf", from: zero, to: latest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &tripv1.ListPositionsRequest{TripId: uuid.NewString(), From: tc.from, To: tc.to}
			original := proto.Clone(req)
			got, err := toInput(req)
			if err != nil || got.Filter.Limit != 0 {
				t.Fatalf("вход = %+v, ошибка = %v", got, err)
			}
			if (got.Filter.From == nil) != (tc.from == nil) || (got.Filter.To == nil) != (tc.to == nil) {
				t.Fatalf("отсутствующие границы изменились: %+v", got.Filter)
			}
			if tc.from != nil && (!got.Filter.From.Equal(tc.from.AsTime()) || got.Filter.From.Location() != time.UTC) {
				t.Fatalf("граница from = %v", got.Filter.From)
			}
			if tc.to != nil && (!got.Filter.To.Equal(tc.to.AsTime()) || got.Filter.To.Location() != time.UTC) {
				t.Fatalf("граница to = %v", got.Filter.To)
			}
			if !proto.Equal(req, original) {
				t.Fatal("исходный запрос изменился")
			}
		})
	}
}

func TestToInputLeavesBusinessValidationToUsecase(t *testing.T) {
	from := time.Date(2026, time.December, 1, 12, 0, 0, 0, time.UTC)
	to := from.Add(-time.Hour)
	for _, limit := range []int32{-1, 10001, 2147483647} {
		req := &tripv1.ListPositionsRequest{
			TripId: uuid.NewString(), From: timestamppb.New(from), To: timestamppb.New(to), Limit: limit,
		}
		got, err := toInput(req)
		if err != nil || got.Filter.Limit != int(limit) || !got.Filter.From.Equal(from) || !got.Filter.To.Equal(to) {
			t.Fatalf("конвертер выполнил бизнес-валидацию: вход = %+v, ошибка = %v", got, err)
		}
	}
}
