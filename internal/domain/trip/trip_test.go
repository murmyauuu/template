package trip

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestTripFinish(t *testing.T) {
	now := time.Now().UTC()
	tests := []struct {
		name    string
		status  Status
		wantErr error
	}{
		{name: "active trip finishes", status: StatusActive, wantErr: nil},
		{name: "completed trip cannot finish", status: StatusCompleted, wantErr: ErrTripCompleted},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tr := Trip{Id: uuid.New(), Status: tc.status}
			err := tr.Finish(now)
			if err != tc.wantErr {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr == nil {
				if tr.Status != StatusCompleted {
					t.Fatalf("status = %v, want completed", tr.Status)
				}
				if tr.FinishedAt == nil {
					t.Fatal("FinishedAt is nil")
				}
			}
		})
	}
}

func TestNewTrip(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 123456789, time.UTC)
	tripID, userID, driverID := uuid.New(), uuid.New(), uuid.New()

	type args struct {
		id        uuid.UUID
		userID    uuid.UUID
		driverID  uuid.UUID
		start     Coordinates
		end       Coordinates
		price     int64
		startedAt time.Time
	}
	tests := []struct {
		name      string
		change    func(*args)
		wantField string
	}{
		{name: "valid trip on coordinate boundaries"},
		{name: "empty trip id", change: func(a *args) { a.id = uuid.Nil }, wantField: "id"},
		{name: "empty user id", change: func(a *args) { a.userID = uuid.Nil }, wantField: "user_id"},
		{name: "empty driver id", change: func(a *args) { a.driverID = uuid.Nil }, wantField: "driver_id"},
		{name: "start latitude above 90", change: func(a *args) { a.start.Latitude = 91 }, wantField: "start_point.latitude"},
		{name: "NaN latitude", change: func(a *args) { a.start.Latitude = math.NaN() }, wantField: "start_point.latitude"},
		{name: "NaN longitude", change: func(a *args) { a.end.Longitude = math.NaN() }, wantField: "end_point.longitude"},
		{name: "start longitude below -180", change: func(a *args) { a.start.Longitude = -181 }, wantField: "start_point.longitude"},
		{name: "end latitude below -90", change: func(a *args) { a.end.Latitude = -91 }, wantField: "end_point.latitude"},
		{name: "end longitude above 180", change: func(a *args) { a.end.Longitude = 181 }, wantField: "end_point.longitude"},
		{name: "negative price", change: func(a *args) { a.price = -1 }, wantField: "price"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a := args{
				id:        tripID,
				userID:    userID,
				driverID:  driverID,
				start:     Coordinates{Latitude: 90, Longitude: 180},
				end:       Coordinates{Latitude: -90, Longitude: -180},
				price:     100,
				startedAt: now,
			}
			if tc.change != nil {
				tc.change(&a)
			}

			got, err := NewTrip(a.id, a.userID, a.driverID, a.start, a.end, a.price, a.startedAt)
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
			if got.Id != a.id || got.UserId != a.userID || got.DriverId != a.driverID {
				t.Fatalf("ids were not copied: %+v", got)
			}
			if got.StartPoint != a.start || got.EndPoint != a.end || got.Price != a.price {
				t.Fatalf("trip data was not copied: %+v", got)
			}
			if got.Status != StatusActive {
				t.Fatalf("status = %v, want active", got.Status)
			}
			if want := now.UTC().Truncate(time.Microsecond); !got.StartedAt.Equal(want) {
				t.Fatalf("started_at = %v, want %v", got.StartedAt, want)
			}
			if got.FinishedAt != nil {
				t.Fatalf("finished_at = %v, want nil", got.FinishedAt)
			}
		})
	}
}
