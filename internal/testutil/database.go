package testutil

import (
	"os"
	"testing"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/repository/factory"
)

const TestDatabaseURLEnv = "MAGNETAR_TEST_DATABASE_URL"

// TestDB provides a unified interface across PostgreSQL and SQLite test
// database fixtures, exposing real repositories and error-injectable
// decorators.
type TestDB interface {
	Repositories() *factory.Repositories
	Decorated() *DecoratedRepositories
	Reopen(t testing.TB)
	Close() error
	SeedAgent(t testing.TB, name string) agent.Agent
	SeedSource(t testing.TB, agentID string, maxFileBytes int64) agent.Source
	DbType() string
}



// NewTestDB opens PostgreSQL when MAGNETAR_TEST_DATABASE_URL is set in the
// environment, and automatically falls back to an isolated on-disk SQLite
// database otherwise. Migrations are applied in both cases.
func NewTestDB(t testing.TB) TestDB {
	t.Helper()

	if os.Getenv(TestDatabaseURLEnv) != "" {
		return NewPostgres(t)
	}

	return NewSQLite(t)
}