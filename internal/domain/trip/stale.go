package trip

import (
	"time"

	"github.com/google/uuid"
)

// StaleTrip — поездка, по которой давно не было координат. Сканер получает
// уже отобранный список и не держит состояние поездок в памяти.
type StaleTrip struct {
	Id           uuid.UUID
	DriverId     uuid.UUID
	LastActivity time.Time
}
