

package database

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestOpenSQLiteSurvivesConcurrentReadThenWriteTransactions(t *testing.T) {
	ctx := context.Background()
	db, err := OpenSQLite(ctx, SQLiteConfig{
		DSN:         filepath.Join(t.TempDir(), "concurrent.db"),
		PingTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	if _, err := db.ExecContext(ctx,
		`CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, v INTEGER NOT NULL)`); err != nil {
		t.Fatalf("create table: %v", err)
	}

	const writers, perWriter = 8, 50
	errs := make(chan error, writers)
	var wg sync.WaitGroup
	for range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range perWriter {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					errs <- err
					return
				}
				var n int // read first, then write: the lock-upgrade pattern
				if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM t`).Scan(&n); err != nil {
					_ = tx.Rollback()
					errs <- err
					return
				}
				if _, err := tx.ExecContext(ctx, `INSERT INTO t (v) VALUES (?)`, n); err != nil {
					_ = tx.Rollback()
					errs <- err
					return
				}
				if err := tx.Commit(); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent writer failed: %v", err)
	}

	var total int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM t`).Scan(&total); err != nil || total != writers*perWriter {
		t.Fatalf("rows = %d, %v; want %d", total, err, writers*perWriter)
	}
}
