package create

import (
	"github.com/murmyauuu/template/api"
	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	uc "github.com/murmyauuu/template/internal/usecase/trip/position/create"
)

func toInput(tripID api.TripId, data api.PositionData) uc.Input {
	return uc.Input{
		TripId: tripID,
		Coordinates: domaintrip.Coordinates{
			Latitude:  data.Coordinates.Latitude,
			Longitude: data.Coordinates.Longitude,
		},
		RecordedAt: data.RecordedAt,
	}
}

func toAPI(value domaintrip.Position) api.TripPosition {
	return api.TripPosition{
		Id:          value.Id,
		TripId:      value.TripId,
		Coordinates: api.Coordinates{Latitude: value.Coordinates.Latitude, Longitude: value.Coordinates.Longitude},
		RecordedAt:  value.RecordedAt,
	}
}
