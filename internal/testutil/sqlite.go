package testutil

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/database"
	"github.com/ashrixlabs/magnetar/internal/repository/factory"
	"github.com/ashrixlabs/magnetar/internal/repository/sqlite"
	"github.com/google/uuid"
)

// SQLite owns an isolated on-disk SQLite database and the production
// repositories backed by it.
type SQLite struct {
	DSN   string
	DB    *sql.DB
	Repos *factory.Repositories
}

// NewSQLite creates a temporary on-disk SQLite database, applies the real
// migrations, constructs the real repositories, and registers cleanup.
func NewSQLite(t testing.TB) *SQLite {
	t.Helper()

	fixture := &SQLite{
		DSN: filepath.Join(t.TempDir(), "test.db"),
	}

	fixture.open(t)

	t.Cleanup(func() {
		if err := fixture.Close(); err != nil {
			t.Errorf("close test SQLite database: %v", err)
		}
	})

	return fixture
}

// Repositories returns the real SQLite-backed repositories.
func (s *SQLite) Repositories() *factory.Repositories {
	return s.Repos
}

// Decorated returns a new DecoratedRepositories wrapping the real SQLite
// repositories so individual methods can be overridden to inject errors.
func (s *SQLite) Decorated() *DecoratedRepositories {
	return NewDecoratedRepositories(s.Repos)
}

// Reopen closes the current handle and opens the same database file again.
// Construct new services from Repos after calling Reopen.
func (s *SQLite) Reopen(t testing.TB) {
	t.Helper()

	if s == nil {
		t.Fatal("SQLite test fixture is nil")
	}

	if err := s.Close(); err != nil {
		t.Fatalf("close SQLite before reopen: %v", err)
	}

	s.open(t)
}

// Close closes the database handle. It is safe to call repeatedly.
func (s *SQLite) Close() error {
	if s == nil || s.DB == nil {
		return nil
	}

	err := s.DB.Close()
	s.DB = nil
	s.Repos = nil

	return err
}

func (s *SQLite) open(t testing.TB) {
	t.Helper()

	ctx := context.Background()

	db, err := database.OpenSQLite(ctx, database.SQLiteConfig{
		DSN:         s.DSN,
		PingTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("open test SQLite database: %v", err)
	}

	if err := database.MigrateSQLite(ctx, db, nil); err != nil {
		_ = db.Close()
		t.Fatalf("migrate test SQLite database: %v", err)
	}

	repos := &factory.Repositories{
		Agents:         sqlite.NewAgentRepo(db),
		AgentConfigs:   sqlite.NewAgentConfigRepo(db),
		Sources:        sqlite.NewSourceRepo(db),
		UploadSessions: sqlite.NewUploadSessionRepo(db),
		ContentObjects: sqlite.NewContentObjectRepo(db),
		Versions:       sqlite.NewIngestedVersionRepo(db),
	}

	if err := repos.Validate(); err != nil {
		_ = db.Close()
		t.Fatalf("validate test SQLite repositories: %v", err)
	}

	s.DB = db
	s.Repos = repos
}

// SeedAgent inserts an active agent suitable for service and repository tests.
func (s *SQLite) SeedAgent(t testing.TB, name string) agent.Agent {
	t.Helper()

	if s == nil || s.Repos == nil {
		t.Fatal("SQLite test repositories are nil")
	}

	return seedAgent(t, s.Repos, name)
}

// SeedSource inserts an enabled source owned by agentID.
func (s *SQLite) SeedSource(
	t testing.TB,
	agentID string,
	maxFileBytes int64,
) agent.Source {
	t.Helper()

	if s == nil || s.Repos == nil {
		t.Fatal("SQLite test repositories are nil")
	}

	return seedSource(t, s.Repos, agentID, maxFileBytes)
}

func seedAgent(t testing.TB, repos *factory.Repositories, name string) agent.Agent {
	t.Helper()

	if name == "" {
		name = "test-agent"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5 *time.Second)
	defer cancel()
	id := uuid.NewString()

	hash := sha256.Sum256([]byte("test-credential:" + id))
	expiresAt := time.Now().UTC().Add(24 * time.Hour)

	created, err := repos.Agents.Create(ctx, agent.CreateAgentParams{
		ID:                  id,
		Name:                name,
		CredentialExpiresAt: expiresAt,
	}, hash[:])
	if err != nil {
		t.Fatalf("seed agent: %v", err)
	}

	return created
}

func seedSource(
	t testing.TB,
	repos *factory.Repositories,
	agentID string,
	maxFileBytes int64,
) agent.Source {
	t.Helper()

	if maxFileBytes <= 0 {
		maxFileBytes = 1 << 30
	}

	source := agent.Source{
		ID:              uuid.NewString(),
		AgentID:         agentID,
		Name:            "test-source",
		RootPathLabel:   "/test-root",
		Enabled:         true,
		ScanIntervalSec: 300,
		MaxFileBytes:    maxFileBytes,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10 *time.Second)
	defer cancel()

	if err := repos.Sources.Create(
		ctx,
		agent.CreateSourceParams{
			ID:              source.ID,
			AgentID:         source.AgentID,
			Name:            source.Name,
			RootPathLabel:   source.RootPathLabel,
			ScanIntervalSec: source.ScanIntervalSec,
			MaxFileBytes:    source.MaxFileBytes,
		},
	); err != nil {
		t.Fatalf("seed source: %v", err)
	}

	created, err := repos.Sources.GetByID(
		ctx,
		source.ID,
	)
	if err != nil {
		t.Fatalf("load seeded source: %v", err)
	}

	return created
}

func (p *SQLite) DbType() string {return "sqlite"}


var _ TestDB = (*SQLite)(nil)
