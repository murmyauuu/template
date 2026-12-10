package trip

import (
	"context"
	"errors"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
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

// ListPositions возвращает весь маршрут поездки в порядке записи точек.
// Отсутствующая поездка отличается от поездки без координат.
func (r *Repository) ListPositions(ctx context.Context, tripID uuid.UUID) ([]domaintrip.Position, error) {
	return r.ListPositionsFiltered(ctx, tripID, domaintrip.PositionFilter{})
}

// ListPositionsFiltered возвращает точки с включительными границами времени.
func (r *Repository) ListPositionsFiltered(ctx context.Context, tripID uuid.UUID, filter domaintrip.PositionFilter) ([]domaintrip.Position, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	exec := transaction.ExecutorFromContext(ctx, r.pool)

	var exists bool
	if err := exec.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM trips WHERE id = $1)", tripID).Scan(&exists); err != nil {
		return nil, fmt.Errorf("check trip for positions: %w", err)
	}
	if !exists {
		return nil, domaintrip.ErrTripNotFound
	}

	query, args, err := listPositionsQuery(tripID, filter)
	if err != nil {
		return nil, fmt.Errorf("build list positions query: %w", err)
	}
	rows, err := exec.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list positions: %w", err)
	}
	defer rows.Close()

	result := make([]domaintrip.Position, 0)
	for rows.Next() {
		var item domaintrip.Position
		if err := rows.Scan(
			&item.Id, &item.TripId,
			&item.Coordinates.Latitude, &item.Coordinates.Longitude,
			&item.RecordedAt,
		); err != nil {
			return nil, fmt.Errorf("scan position: %w", err)
		}
		item.RecordedAt = item.RecordedAt.UTC()
		result = append(result, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate positions: %w", err)
	}
	return result, nil
}

func listPositionsQuery(tripID uuid.UUID, filter domaintrip.PositionFilter) (string, []any, error) {
	query := sq.Select("id", "trip_id", "latitude", "longitude", "recorded_at").
		From("trip_positions").
		Where(sq.Eq{"trip_id": tripID}).
		OrderBy("recorded_at ASC", "id ASC")
	if filter.From != nil {
		// PostgreSQL хранит микросекунды. Округление нижней границы вверх
		// исключает точки, которые были записаны раньше запрошенного времени.
		from := filter.From.Truncate(time.Microsecond)
		if from.Before(*filter.From) {
			from = from.Add(time.Microsecond)
		}
		query = query.Where(sq.GtOrEq{"recorded_at": from})
	}
	if filter.To != nil {
		query = query.Where(sq.LtOrEq{"recorded_at": *filter.To})
	}
	if filter.Limit > 0 {
		query = query.Suffix("LIMIT ?", filter.Limit)
	}
	return query.PlaceholderFormat(sq.Dollar).ToSql()
}
