package sqlite_test

import (
	"context"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/database"
	"github.com/ashrixlabs/magnetar/internal/repository/factory"
	"github.com/ashrixlabs/magnetar/internal/repository/repotest"
	"github.com/ashrixlabs/magnetar/internal/repository/sqlite"
)

func TestSQLiteRepositories_Compliance(t *testing.T) {
	repotest.RunAllTest(t, func(t *testing.T) *repotest.SharedRepoForDBBackends {
		t.Helper()

		dbPath := filepath.Join(t.TempDir(), "magnetar-test.db")
		db, err := database.OpenSQLite(t.Context(), database.SQLiteConfig{
			DSN:         dbPath,
			PingTimeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("open sqlite: %v", err)
		}
		t.Cleanup(func() {
			_ = db.Close()
		})

		if err := database.MigrateSQLite(t.Context(), db, slog.Default()); err != nil {
			t.Fatalf("migrate sqlite: %v", err)
		}

		return &repotest.SharedRepoForDBBackends{
			Repos: &factory.Repositories{
				Agents:         sqlite.NewAgentRepo(db),
				AgentConfigs:   sqlite.NewAgentConfigRepo(db),
				Sources:        sqlite.NewSourceRepo(db),
				UploadSessions: sqlite.NewUploadSessionRepo(db),
				ContentObjects: sqlite.NewContentObjectRepo(db),
				Versions:       sqlite.NewIngestedVersionRepo(db),
			},
			DeleteSeededAgent: func(ctx context.Context, id string) error {
				_, err := db.ExecContext(
					ctx,
					`DELETE FROM agents WHERE id = $1`,
					id,
				)
				return err
			},

			CountAgentConfig: func(ctx context.Context, agentID string) int {
				var snapshotCount int

				err := db.QueryRowContext(ctx, `
					SELECT COUNT(*)
					FROM agent_configs
					WHERE agent_id = $1
				`, agentID).Scan(&snapshotCount)

				if err != nil {
					t.Fatalf("count snapshots: %v", err)
				}
				return snapshotCount
			},

			DeleteSourceAgent: func(ctx context.Context, agentID string) error {
				_, err := db.ExecContext(
					ctx,
					`DELETE FROM sources WHERE agent_id = $1`,
					agentID,
				)
				return err
			},
			DeleteUploadSession: func(ctx context.Context, sessionID string) error {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					return err
				}
				defer func() {
					_ = tx.Rollback()
				}()

				if _, err := tx.ExecContext(ctx, `DELETE FROM ingested_versions WHERE session_id = $1`, sessionID); err != nil {
					return err
				}
				if _, err := tx.ExecContext(ctx, `
					DELETE FROM content_objects
					WHERE content_sha256 = (
						SELECT expected_sha256 FROM upload_sessions WHERE id = $1
					)
					AND NOT EXISTS (
						SELECT 1 FROM ingested_versions
						WHERE content_sha256 = content_objects.content_sha256
					)
				`, sessionID); err != nil {
					return err
				}
				if _, err := tx.ExecContext(ctx, `DELETE FROM upload_sessions WHERE id = $1`, sessionID); err != nil {
					return err
				}
				return tx.Commit()
			},
			DeleteUploadTestAgentData: func(ctx context.Context, agentID string) error {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					return err
				}
				defer func() {
					_ = tx.Rollback()
				}()

				for _, query := range []string{
					`DELETE FROM ingested_versions
					 WHERE session_id IN (
						SELECT id FROM upload_sessions WHERE agent_id = $1
					 )`,
					`DELETE FROM content_objects
					 WHERE content_sha256 IN (
						SELECT expected_sha256 FROM upload_sessions WHERE agent_id = $1
					 )
					 AND NOT EXISTS (
						SELECT 1 FROM ingested_versions
						WHERE content_sha256 = content_objects.content_sha256
					 )`,
					`DELETE FROM upload_sessions WHERE agent_id = $1`,
					`DELETE FROM sources WHERE agent_id = $1`,
					`DELETE FROM agents WHERE id = $1`,
				} {
					if _, err := tx.ExecContext(ctx, query, agentID); err != nil {
						return err
					}
				}
				return tx.Commit()
			},

			UpdateUploadSession: func(ctx context.Context, sessionID string, durableOffset int) error {
				_, err := db.ExecContext(ctx, `
					UPDATE upload_sessions
					SET durable_offset = $2
					WHERE id = $1
				`, sessionID, durableOffset)

				if err != nil {
					t.Fatalf("set durable offset: %v", err)
				}
				return err
			},

			SetSourceMaxFileByte: func(ctx context.Context, sourceID string, maxFileBytes int) error {
				_, err := db.ExecContext(ctx, `
					UPDATE sources SET max_file_bytes = $1 WHERE id = $2
				`, maxFileBytes, sourceID)
				if err != nil {
					t.Fatalf("set source size limit: %v", err)
				}
				return err
			},

			CountUploadSessionState: func(ctx context.Context, sourceID, relativePath, state string) int {
				var activeCount int
				err := db.QueryRowContext(ctx, `
					SELECT COUNT(*)
					FROM upload_sessions
					WHERE source_id = $1
					AND relative_path = $2
					AND state = $3
				`, sourceID, relativePath, state).Scan(&activeCount)
				if err != nil {
					t.Fatalf("count active sessions: %v", err)
				}
				return activeCount
			},

			MaxObservationGenSession: func(ctx context.Context, sourceID, relativePath string) int {
				var maxGeneration int64
				err := db.QueryRowContext(ctx, `
					SELECT COALESCE(MAX(observation_generation), 0)
					FROM upload_sessions
					WHERE source_id = $1
					AND relative_path = $2
				`, sourceID, relativePath).Scan(&maxGeneration)
				if err != nil {
					t.Fatalf("load max generation: %v", err)
				}
				return int(maxGeneration)
			},
			UpdateUploadSessionExpiry: func(ctx context.Context, id string, expiryDate time.Time) error {
				_, err := db.ExecContext(ctx, `
					UPDATE upload_sessions
					SET expires_at = $1
					WHERE id = $2
				`, expiryDate, id)
				if err != nil {
					t.Fatalf("expire test session: %v", err)
				}
				return err
			},

			UpdateUploadSessionState: func(ctx context.Context, id, state string) error {
				_, err := db.ExecContext(ctx, `
					UPDATE upload_sessions
					SET state = $1
					WHERE id = $2
				`, state, id)
				if err != nil {
					t.Fatalf("expire test session: %v", err)
				}
				return err
			},
		}
	})
}
