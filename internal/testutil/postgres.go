package testutil

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/database"
	"github.com/ashrixlabs/magnetar/internal/repository/factory"
	"github.com/ashrixlabs/magnetar/internal/repository/postgres"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Postgres owns a PostgreSQL connection pool and the production repositories
// backed by it.
type Postgres struct {
	DSN   string
	DB    *pgxpool.Pool
	Repos *factory.Repositories

	mu           sync.Mutex
	seededAgents []string
}

// NewPostgres connects to MAGNETAR_TEST_DATABASE_URL, applies the real
// migrations, constructs the real repositories, and registers cleanup of seeded
// test data and the pool. It skips the test if MAGNETAR_TEST_DATABASE_URL is
// unset.
func NewPostgres(t testing.TB) *Postgres {
	t.Helper()

	baseDSN := os.Getenv(TestDatabaseURLEnv)
	if baseDSN == "" {
		t.Skipf("%s is not set", TestDatabaseURLEnv)
	}

	// One schema per test: recovery, the scheduler and the cleanup worker scan
	// whole tables, so a shared schema makes every test process every other
	// test's leftover rows.
	schema := "magnetar_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")

	u, err := url.Parse(baseDSN) // requires a postgres:// URL DSN
	if err != nil {
		t.Fatalf("parse %s: %v", TestDatabaseURLEnv, err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	admin, err := pgxpool.New(ctx, baseDSN)
	if err != nil {
		t.Fatalf("connect admin pool: %v", err)
	}
	if _, err := admin.Exec(ctx, `CREATE SCHEMA `+schema); err != nil {
		admin.Close()
		t.Fatalf("create test schema: %v", err)
	}

	fixture := &Postgres{DSN: u.String()}
	fixture.open(t)

	t.Cleanup(func() {
		fixture.cleanupSeeded(t)
		if err := fixture.Close(); err != nil {
			t.Errorf("close test PostgreSQL pool: %v", err)
		}
		dctx, dcancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer dcancel()
		if _, err := admin.Exec(dctx, `DROP SCHEMA `+schema+` CASCADE`); err != nil {
			t.Errorf("drop test schema %s: %v", schema, err)
		}
		admin.Close()
	})

	return fixture
}

// Repositories returns the real PostgreSQL-backed repositories.
func (p *Postgres) Repositories() *factory.Repositories {
	return p.Repos
}

// Decorated returns a new DecoratedRepositories wrapping the real PostgreSQL
// repositories so individual methods can be overridden to inject errors.
func (p *Postgres) Decorated() *DecoratedRepositories {
	return NewDecoratedRepositories(p.Repos)
}

// Reopen closes the current pool and opens a new pool against the same DSN.
func (p *Postgres) Reopen(t testing.TB) {
	t.Helper()

	if p == nil {
		t.Fatal("Postgres test fixture is nil")
	}

	if err := p.Close(); err != nil {
		t.Fatalf("close PostgreSQL before reopen: %v", err)
	}

	p.open(t)
}

// Close closes the connection pool. It is safe to call repeatedly.
// Close closes the pool. pgxpool.Close blocks until every acquired connection
// is released, so a leaked connection would hang the whole run; report it
// instead.
func (p *Postgres) Close() error {
	if p == nil || p.DB == nil {
		return nil
	}
	db := p.DB
	p.DB, p.Repos = nil, nil

	done := make(chan struct{})
	go func() { db.Close(); close(done) }()
	select {
	case <-done:
		return nil
	case <-time.After(10 * time.Second):
		return errors.New("pgxpool.Close blocked for 10s: a connection was never released")
	}
}


func (p *Postgres) open(t testing.TB) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	db, err := database.OpenPostgres(ctx, database.Config{
		DSN:             p.DSN,
		MaxOpenConns:    20,
		MaxIdleConns:    5,
		ConnMaxLifetime: 30 * time.Minute,
		ConnMaxIdleTime: 5 * time.Minute,
		PingTimeout:     5 * time.Second,
	})
	if err != nil {
		t.Fatalf("open test PostgreSQL database: %v", err)
	}

	logger := slog.New(slog.Default().Handler())
	logger.Error(
		"postgres pool",
		 "total", db.Stat().TotalConns(),
		 "acquired", db.Stat().AcquiredConns(),
		 "idle", db.Stat().IdleConns(),
		 "constructing", db.Stat().ConstructingConns(),
	)

	discardLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := database.Migrate(ctx, db, discardLogger); err != nil {
		db.Close()
		t.Fatalf("migrate test PostgreSQL database: %v", err)
	}

	// Tests share the configured database. Previous test runs may have left
	// content objects behind after their versions were removed.
	if _, err := db.Exec(ctx, `
		DELETE FROM content_objects AS objects
		WHERE NOT EXISTS (
			SELECT 1
			FROM ingested_versions AS versions
			WHERE versions.content_sha256 = objects.content_sha256
		)
	`); err != nil {
		db.Close()
		t.Fatalf("clean orphaned test content objects: %v", err)
	}

	repos := &factory.Repositories{
		Agents:         postgres.NewAgentRepo(db),
		AgentConfigs:   postgres.NewAgentConfigRepo(db),
		Sources:        postgres.NewSourceRepo(db),
		UploadSessions: postgres.NewUploadSessionRepo(db),
		ContentObjects: postgres.NewContentObjectRepo(db),
		Versions:       postgres.NewIngestedVersionRepo(db),
	}

	if err := repos.Validate(); err != nil {
		db.Close()
		t.Fatalf("validate test PostgreSQL repositories: %v", err)
	}

	p.DB = db
	p.Repos = repos
}

// SeedAgent inserts an active agent and tracks it for cleanup when the test finishes.
func (p *Postgres) SeedAgent(t testing.TB, name string) agent.Agent {
	t.Helper()

	if p == nil || p.Repos == nil {
		t.Fatal("Postgres test repositories are nil")
	}

	created := seedAgent(t, p.Repos, name)

	p.mu.Lock()
	p.seededAgents = append(p.seededAgents, created.ID)
	p.mu.Unlock()

	return created
}

// SeedSource inserts an enabled source owned by agentID.
func (p *Postgres) SeedSource(
	t testing.TB,
	agentID string,
	maxFileBytes int64,
) agent.Source {
	t.Helper()

	if p == nil || p.Repos == nil {
		t.Fatal("Postgres test repositories are nil")
	}

	return seedSource(t, p.Repos, agentID, maxFileBytes)
}

func (p *Postgres) cleanupSeeded(t testing.TB) {
	t.Helper()

	if p == nil || p.DB == nil {
		return
	}

	p.mu.Lock()
	agentIDs := append([]string(nil), p.seededAgents...)
	p.seededAgents = nil
	p.mu.Unlock()

	if len(agentIDs) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	for i := len(agentIDs) - 1; i >= 0; i-- {
		agentID := agentIDs[i]

		tx, err := p.DB.Begin(ctx)
		if err != nil {
			t.Errorf("begin cleanup transaction for agent %s: %v", agentID, err)
			continue
		}

		_, err = tx.Exec(ctx, `
			DELETE FROM ingested_versions
			WHERE source_id IN (SELECT id FROM sources WHERE agent_id = $1)
		`, agentID)
		if err == nil {
			_, err = tx.Exec(ctx, `
				DELETE FROM content_objects
				WHERE content_sha256 IN (
					SELECT expected_sha256
					FROM upload_sessions
					WHERE agent_id = $1
				)
				AND NOT EXISTS (
					SELECT 1
					FROM ingested_versions
					WHERE content_sha256 = content_objects.content_sha256
				)
			`, agentID)
		}
		if err == nil {
			_, err = tx.Exec(ctx, `DELETE FROM upload_sessions WHERE agent_id = $1`, agentID)
		}
		if err == nil {
			_, err = tx.Exec(ctx, `DELETE FROM sources WHERE agent_id = $1`, agentID)
		}
		if err == nil {
			_, err = tx.Exec(ctx, `DELETE FROM agents WHERE id = $1`, agentID)
		}
		if err == nil {
			err = tx.Commit(ctx)
		} else {
			_ = tx.Rollback(ctx)
		}

		if err != nil {
			t.Errorf("cleanup seeded agent %s: %v", agentID, err)
		}
	}
}

func (p *Postgres) DbType() string {return "postgres"}

var _ TestDB = (*Postgres)(nil)
