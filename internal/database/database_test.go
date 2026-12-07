package database

import (
	"context"
	"database/sql"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	postgresmigrations "github.com/ashrixlabs/magnetar/internal/database/migrations/postgres"
	sqlitemigrations "github.com/ashrixlabs/magnetar/internal/database/migrations/sqlite"
	"github.com/jackc/pgx/v5/pgxpool"
)

type schemaSnapshot struct {
	tables  []string
	columns map[string][]string
}

func TestMigrationFilesMatchAcrossBackends(t *testing.T) {
	sqliteFiles := migrationManifest(t, sqlitemigrations.Files)
	postgresFiles := migrationManifest(t, postgresmigrations.Files)
	if !reflect.DeepEqual(sqliteFiles, postgresFiles) {
		t.Fatalf("migration files differ:\nsqlite:   %v\npostgres: %v", sqliteFiles, postgresFiles)
	}
}

func TestSchemaParityAfterMigrations(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	sqliteDB, err := OpenSQLite(ctx, SQLiteConfig{
		DSN:         filepath.Join(t.TempDir(), "schema-parity.db"),
		PingTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("open SQLite: %v", err)
	}
	t.Cleanup(func() {
		_ = sqliteDB.Close()
	})
	if err := MigrateSQLite(ctx, sqliteDB, slog.Default()); err != nil {
		t.Fatalf("migrate SQLite: %v", err)
	}

	sqliteSchema, err := snapshotSQLiteSchema(ctx, sqliteDB)
	if err != nil {
		t.Fatalf("inspect SQLite schema: %v", err)
	}

	dsn := os.Getenv("MAGNETAR_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("MAGNETAR_TEST_DATABASE_URL is not set")
	}
	postgresDB, err := OpenPostgres(ctx, Config{
		DSN:             dsn,
		MaxOpenConns:    5,
		MaxIdleConns:    2,
		ConnMaxLifetime: 30 * time.Minute,
		ConnMaxIdleTime: 5 * time.Minute,
		PingTimeout:     5 * time.Second,
	})
	if err != nil {
		t.Fatalf("open PostgreSQL: %v", err)
	}
	defer postgresDB.Close()
	if err := Migrate(ctx, postgresDB, slog.Default()); err != nil {
		t.Fatalf("migrate PostgreSQL: %v", err)
	}

	postgresSchema, err := snapshotPostgresSchema(ctx, postgresDB)
	if err != nil {
		t.Fatalf("inspect PostgreSQL schema: %v", err)
	}

	if !reflect.DeepEqual(sqliteSchema.tables, postgresSchema.tables) {
		t.Errorf("tables differ:\nsqlite:   %v\npostgres: %v", sqliteSchema.tables, postgresSchema.tables)
	}
	for _, table := range sqliteSchema.tables {
		if !reflect.DeepEqual(sqliteSchema.columns[table], postgresSchema.columns[table]) {
			t.Errorf("%s columns differ:\nsqlite:   %v\npostgres: %v", table, sqliteSchema.columns[table], postgresSchema.columns[table])
		}
	}
}

func migrationManifest(t *testing.T, files fs.FS) []string {
	t.Helper()
	entries, err := fs.ReadDir(files, ".")
	if err != nil {
		t.Fatalf("read embedded migration files: %v", err)
	}

	manifest := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		versionText, _, ok := strings.Cut(entry.Name(), "_")
		if !ok {
			t.Fatalf("migration filename %q has no version separator", entry.Name())
		}
		version, err := strconv.ParseInt(versionText, 10, 64)
		if err != nil {
			t.Fatalf("parse version from migration %q: %v", entry.Name(), err)
		}
		manifest = append(manifest, fmt.Sprintf("%d:%s", version, entry.Name()))
	}
	sort.Strings(manifest)
	if len(manifest) == 0 {
		t.Fatal("no embedded SQL migrations found")
	}
	return manifest
}

func snapshotSQLiteSchema(ctx context.Context, db *sql.DB) (schemaSnapshot, error) {
	snapshot := schemaSnapshot{columns: make(map[string][]string)}
	rows, err := db.QueryContext(ctx, `
		SELECT name
		FROM sqlite_master
		WHERE type = 'table'
		  AND name NOT LIKE 'sqlite_%'
		  AND name <> 'goose_db_version'
		ORDER BY name
	`)
	if err != nil {
		return snapshot, err
	}

	for rows.Next() {
		var table string
		if err := rows.Scan(&table); err != nil {
			_ = rows.Close()
			return snapshot, err
		}
		snapshot.tables = append(snapshot.tables, table)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return snapshot, err
	}
	if err := rows.Close(); err != nil {
		return snapshot, err
	}

	for _, table := range snapshot.tables {
		quotedTable := `"` + strings.ReplaceAll(table, `"`, `""`) + `"`
		columnRows, err := db.QueryContext(ctx, `PRAGMA table_info(`+quotedTable+`)`)
		if err != nil {
			return snapshot, err
		}
		for columnRows.Next() {
			var cid, notNull, primaryKey int
			var name, columnType string
			var defaultValue sql.NullString
			if err := columnRows.Scan(&cid, &name, &columnType, &notNull, &defaultValue, &primaryKey); err != nil {
				_ = columnRows.Close()
				return snapshot, err
			}
			snapshot.columns[table] = append(snapshot.columns[table], name)
		}
		if err := columnRows.Err(); err != nil {
			columnRows.Close()
			return snapshot, err
		}
		if err := columnRows.Close(); err != nil {
			return snapshot, err
		}
	}
	if err := rows.Err(); err != nil {
		return snapshot, err
	}
	return snapshot, nil
}

func snapshotPostgresSchema(ctx context.Context, db *pgxpool.Pool) (schemaSnapshot, error) {
	snapshot := schemaSnapshot{columns: make(map[string][]string)}
	rows, err := db.Query(ctx, `
		SELECT table_name, column_name
		FROM information_schema.columns
		WHERE table_schema = current_schema()
		  AND table_name IN (
		      SELECT table_name
		      FROM information_schema.tables
		      WHERE table_schema = current_schema()
		        AND table_type = 'BASE TABLE'
		        AND table_name <> 'goose_db_version'
		  )
		ORDER BY table_name, ordinal_position
	`)
	if err != nil {
		return snapshot, err
	}
	defer rows.Close()

	for rows.Next() {
		var table, column string
		if err := rows.Scan(&table, &column); err != nil {
			return snapshot, err
		}
		if _, exists := snapshot.columns[table]; !exists {
			snapshot.tables = append(snapshot.tables, table)
		}
		snapshot.columns[table] = append(snapshot.columns[table], column)
	}
	if err := rows.Err(); err != nil {
		return snapshot, err
	}
	return snapshot, nil
}
