package trip

import (
	"context"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	"github.com/murmyauuu/template/internal/infra/postgres/transaction"
)

// StaleTrips возвращает активные поездки, у которых последняя координата была
// давно, а при её отсутствии — которые давно начаты. Время сравнивается в SQL,
// сканер получает готовый отсортированный список.
func (r *Repository) StaleTrips(ctx context.Context, staleAfter time.Duration) ([]domaintrip.StaleTrip, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	query, args, err := sq.Select("id", "driver_id", "COALESCE(last_position_at, started_at)").
		From("trips").
		Where(sq.And{
			sq.Eq{"status": domaintrip.StatusActive},
			sq.Expr("COALESCE(last_position_at, started_at) < now() - make_interval(secs => ?)", staleAfter.Seconds()),
		}).
		OrderBy("COALESCE(last_position_at, started_at) ASC", "id ASC").
		PlaceholderFormat(sq.Dollar).ToSql()
	if err != nil {
		return nil, fmt.Errorf("build stale trips query: %w", err)
	}

	rows, err := transaction.ExecutorFromContext(ctx, r.pool).Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("select stale trips: %w", err)
	}
	defer rows.Close()

	result := make([]domaintrip.StaleTrip, 0)
	for rows.Next() {
		var item domaintrip.StaleTrip
		if err := rows.Scan(&item.Id, &item.DriverId, &item.LastActivity); err != nil {
			return nil, fmt.Errorf("scan stale trip: %w", err)
		}
		item.LastActivity = item.LastActivity.UTC()
		result = append(result, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate stale trips: %w", err)
	}
	return result, nil
}
