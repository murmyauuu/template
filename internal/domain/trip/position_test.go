package trip

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestNewPosition(t *testing.T) {
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	tripID := uuid.New()
	coordinates := Coordinates{Latitude: 59.935, Longitude: 30.335}

	tests := []struct {
		name      string
		change    func(*uuid.UUID, *Coordinates, *time.Time)
		wantField string
	}{
		{name: "valid coordinates on boundaries", change: func(_ *uuid.UUID, c *Coordinates, _ *time.Time) {
			c.Latitude, c.Longitude = -90, 180
		}},
		{name: "valid one minute ahead", change: func(_ *uuid.UUID, _ *Coordinates, at *time.Time) {
			*at = now.Add(MaxFutureSkew)
		}},
		{name: "empty trip id", change: func(id *uuid.UUID, _ *Coordinates, _ *time.Time) {
			*id = uuid.Nil
		}, wantField: "trip_id"},
		{name: "latitude above 90", change: func(_ *uuid.UUID, c *Coordinates, _ *time.Time) {
			c.Latitude = 90.001
		}, wantField: "coordinates.latitude"},
		{name: "longitude below -180", change: func(_ *uuid.UUID, c *Coordinates, _ *time.Time) {
			c.Longitude = -180.001
		}, wantField: "coordinates.longitude"},
		{name: "zero recorded_at", change: func(_ *uuid.UUID, _ *Coordinates, at *time.Time) {
			*at = time.Time{}
		}, wantField: "recorded_at"},
		{name: "too far in future", change: func(_ *uuid.UUID, _ *Coordinates, at *time.Time) {
			*at = now.Add(MaxFutureSkew + time.Nanosecond)
		}, wantField: "recorded_at"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			id, coords, recordedAt := tripID, coordinates, now
			if tc.change != nil {
				tc.change(&id, &coords, &recordedAt)
			}
			got, err := NewPosition(id, coords, recordedAt, now)
			if tc.wantField != "" {
				var ve ValidationError
				if !errors.As(err, &ve) {
					t.Fatalf("err = %v, want ValidationError", err)
				}
				if ve.Field != tc.wantField {
					t.Fatalf("field = %q, want %q", ve.Field, tc.wantField)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.TripId != id || got.Coordinates != coords {
				t.Fatalf("data was not copied: %+v", got)
			}
			if got.RecordedAt.Location() != time.UTC {
				t.Fatalf("location = %v, want UTC", got.RecordedAt.Location())
			}
		})
	}
}

func TestNewPositionNormalizesTime(t *testing.T) {
	now := time.Date(2026, 11, 29, 15, 0, 0, 0, time.FixedZone("local", 3*60*60))
	recordedAt := now.Add(-time.Hour)
	got, err := NewPosition(uuid.New(), Coordinates{Latitude: 1, Longitude: 2}, recordedAt, now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := recordedAt.UTC().Truncate(time.Microsecond)
	if !got.RecordedAt.Equal(want) {
		t.Fatalf("recorded_at = %v, want %v", got.RecordedAt, want)
	}
}
