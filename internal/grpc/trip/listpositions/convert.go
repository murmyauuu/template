package listpositions

import (
	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
	"github.com/murmyauuu/template/internal/grpc/trip/conversion"
	uc "github.com/murmyauuu/template/internal/usecase/trip/position/list"
)

func toInput(req *tripv1.ListPositionsRequest) (uc.Input, error) {
	tripID, err := conversion.UUID(req.GetTripId(), "trip_id")
	if err != nil {
		return uc.Input{}, err
	}
	from, err := conversion.Time(req.GetFrom(), "from")
	if err != nil {
		return uc.Input{}, err
	}
	to, err := conversion.Time(req.GetTo(), "to")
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
