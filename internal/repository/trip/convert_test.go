package trip

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

type tripRow func(...any) error

func (r tripRow) Scan(dest ...any) error {
	return r(dest...)
}

func TestScanTripLastPositionAt(t *testing.T) {
	recordedAt := time.Date(2026, 12, 10, 12, 0, 0, 0, time.FixedZone("UTC+3", 3*60*60))
	for _, tt := range []struct {
		name string
		at   *time.Time
	}{
		{name: "null"},
		{name: "recorded", at: &recordedAt},
	} {
		t.Run(tt.name, func(t *testing.T) {
			columns := strings.Split(tripColumns, ", ")
			row := tripRow(func(dest ...any) error {
				if len(dest) != len(columns) {
					return fmt.Errorf("scan destinations: got %d, want %d", len(dest), len(columns))
				}
				for i, column := range columns {
					if column == "last_position_at" {
						*dest[i].(**time.Time) = tt.at
					}
				}
				return nil
			})
			got, err := scanTrip(row)
			if err != nil {
				t.Fatal(err)
			}
			if tt.at == nil {
				if got.LastPositionAt != nil {
					t.Fatalf("LastPositionAt = %v, want nil", got.LastPositionAt)
				}
				return
			}
			if got.LastPositionAt == nil || *got.LastPositionAt != tt.at.UTC() {
				t.Fatalf("LastPositionAt = %v, want %v", got.LastPositionAt, tt.at.UTC())
			}
		})
	}
}
