package trip

import "time"

// PositionFilter задаёт включительные границы recorded_at. Нулевой Limit
// означает полный список; отсутствующая граница не ограничивает время.
type PositionFilter struct {
	From  *time.Time
	To    *time.Time
	Limit int
}
