package postgres

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestClassifyError(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{name: "no error", err: nil, want: ""},
		{name: "wrapped deadline", err: fmt.Errorf("exec: %w", context.DeadlineExceeded), want: "timeout"},
		{name: "canceled", err: context.Canceled, want: "canceled"},
		{name: "postgres sqlstate", err: fmt.Errorf("exec: %w", &pgconn.PgError{Code: "23505"}), want: "23505"},
		{name: "unknown error", err: errors.New("connection reset"), want: "other"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := classifyError(tc.err); got != tc.want {
				t.Fatalf("error type = %q, want %q", got, tc.want)
			}
		})
	}
}
