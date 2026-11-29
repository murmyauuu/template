package trip

import (
	"context"
	"errors"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/jackc/pgx/v5"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	"github.com/murmyauuu/template/internal/infra/postgres/transaction"
)

// SavePosition сохраняет точку и обновляет время последней координаты в одной
// транзакции. Блокировка строки поездки не даёт завершить её параллельно с
// записью. GREATEST в UPDATE защищает от опоздавших координат: старая точка не
// откатит last_position_at назад.
func (r *Repository) SavePosition(ctx context.Context, value domaintrip.Position) (domaintrip.Position, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	exec := transaction.ExecutorFromContext(ctx, r.pool)

	var status string
	err := exec.QueryRow(ctx, "SELECT status FROM trips WHERE id = $1 FOR UPDATE", value.TripId).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return domaintrip.Position{}, domaintrip.ErrTripNotFound
	}
	if err != nil {
		return domaintrip.Position{}, fmt.Errorf("lock trip for position: %w", err)
	}
	if domaintrip.Status(status) != domaintrip.StatusActive {
		return domaintrip.Position{}, domaintrip.ErrTripCompleted
	}

	query, args, err := sq.Insert("trip_positions").
		Columns("trip_id", "latitude", "longitude", "recorded_at").
		Values(value.TripId, value.Coordinates.Latitude, value.Coordinates.Longitude, value.RecordedAt).
		Suffix("RETURNING id, trip_id, latitude, longitude, recorded_at, created_at").
		PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return domaintrip.Position{}, fmt.Errorf("build save position query: %w", err)
	}

	saved := value
	var createdAt time.Time
	err = exec.QueryRow(ctx, query, args...).Scan(
		&saved.Id, &saved.TripId,
		&saved.Coordinates.Latitude, &saved.Coordinates.Longitude,
		&saved.RecordedAt, &createdAt,
	)
	if err != nil {
		return domaintrip.Position{}, fmt.Errorf("save position: %w", err)
	}
	saved.RecordedAt = saved.RecordedAt.UTC()

	query, args, err = sq.Update("trips").
		Set("last_position_at", sq.Expr("GREATEST(COALESCE(last_position_at, ?), ?)", value.RecordedAt, value.RecordedAt)).
		Set("updated_at", sq.Expr("now()")).
		Where(sq.Eq{"id": value.TripId}).
		PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return domaintrip.Position{}, fmt.Errorf("build update last position query: %w", err)
	}
	if _, err := exec.Exec(ctx, query, args...); err != nil {
		return domaintrip.Position{}, fmt.Errorf("update last position: %w", err)
	}
	return saved, nil
}
