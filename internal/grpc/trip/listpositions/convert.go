package listpositions

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
	uc "github.com/murmyauuu/template/internal/usecase/trip/position/list"
)

func toInput(req *tripv1.ListPositionsRequest) (uc.Input, error) {
	tripID, err := uuid.Parse(req.GetTripId())
	if err != nil || tripID == uuid.Nil {
		return uc.Input{}, domaintrip.ValidationError{Field: "trip_id", Reason: "ожидался ненулевой UUID поездки"}
	}
	from, err := timestampTime(req.GetFrom(), "from")
	if err != nil {
		return uc.Input{}, err
	}
	to, err := timestampTime(req.GetTo(), "to")
	if err != nil {
		return uc.Input{}, err
	}
	return uc.Input{
		TripId: tripID,
		Filter: domaintrip.PositionFilter{
			From: from, To: to, Limit: int(req.GetLimit()),
		},
	}, nil
}

func timestampTime(value *timestamppb.Timestamp, field string) (*time.Time, error) {
	if value == nil {
		return nil, nil
	}
	if err := value.CheckValid(); err != nil {
		return nil, domaintrip.ValidationError{Field: field, Reason: "некорректная временная метка"}
	}
	result := value.AsTime()
	return &result, nil
}
