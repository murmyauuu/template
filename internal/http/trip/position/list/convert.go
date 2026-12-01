package list

import (
	"github.com/murmyauuu/template/api"
	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
)

func toAPI(values []domaintrip.Position) []api.TripPosition {
	result := make([]api.TripPosition, 0, len(values))
	for _, value := range values {
		result = append(result, api.TripPosition{
			Id:          value.Id,
			TripId:      value.TripId,
			Coordinates: api.Coordinates{Latitude: value.Coordinates.Latitude, Longitude: value.Coordinates.Longitude},
			RecordedAt:  value.RecordedAt,
		})
	}
	return result
}
