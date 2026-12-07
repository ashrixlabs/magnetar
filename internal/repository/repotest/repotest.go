package repotest

import (
	"context"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/repository/factory"
)

type SharedRepoForDBBackends struct {
	Repos *factory.Repositories
	// This is for cleanup func or some queries need but are not in the repo
	DeleteSeededAgent         func(ctx context.Context, id string) error
	DeleteUploadTestAgentData func(ctx context.Context, agentID string) error
	DeleteUploadSession       func(ctx context.Context, id string) error
	CountAgentConfig          func(ctx context.Context, agentID string) int
	DeleteSourceAgent         func(ctx context.Context, id string) error
	UpdateUploadSession       func(ctx context.Context, id string, durableOffset int) error
	UpdateUploadSessionExpiry func(ctx context.Context, id string, expiryDate time.Time) error
	UpdateUploadSessionState  func(ctx context.Context, id string, state string) error
	SetSourceMaxFileByte      func(ctx context.Context, sourceID string, maxFileBytes int) error
	CountUploadSessionState   func(ctx context.Context, sourceID, relativePath string, state string) int
	MaxObservationGenSession  func(ctx context.Context, sourceID, relativePath string) int
}

// RunAll executes the full test compliance suite against a backend factory.
func RunAllTest(t *testing.T, sharedDBRepo func(t *testing.T) *SharedRepoForDBBackends) {
	t.Helper()

	t.Run("ValidateRepositories", func(t *testing.T) {
		h := sharedDBRepo(t)
		if err := h.Repos.Validate(); err != nil {
			t.Fatalf("Repos.Validate(): %v", err)
		}
	})

	t.Run("Agents", func(t *testing.T) {
		runAgentSuite(t, sharedDBRepo)
	})

	t.Run("AgentConfigs", func(t *testing.T) {
		runAgentConfigSuite(t, sharedDBRepo)
	})

	t.Run("Sources", func(t *testing.T) {
		runSourceSuite(t, sharedDBRepo)
	})

	t.Run("UploadSessions", func(t *testing.T) {
		runUploadSessionSuite(t, sharedDBRepo)
	})

	t.Run("UploadSessionRecovery", func(t *testing.T) {
		runUploadSessionRecoverySuite(t, sharedDBRepo)
	})

	t.Run("UploadFinalization", func(t *testing.T) {
		runUploadFinalizationSuite(t, sharedDBRepo)
	})

	t.Run("IngestedVersions", func(t *testing.T) {
		runIngestedVersionSuite(t, sharedDBRepo)
	})
	t.Run("UploadCommitFailure", func(t *testing.T) {
		runCommitFailureSuite(t, sharedDBRepo)
	})
}
