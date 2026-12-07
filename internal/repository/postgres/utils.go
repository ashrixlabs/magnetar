package postgres

import (
	"fmt"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/jackc/pgx/v5/pgconn"
)


func affectedOne(result pgconn.CommandTag, operation string) error {
	n := result.RowsAffected()

	if n == 0 {
		return repository.ErrNotFound
	}
	if n > 1 {
		return fmt.Errorf("%s: expected one affected row, got %d", operation, n)
	}
	return nil
}
