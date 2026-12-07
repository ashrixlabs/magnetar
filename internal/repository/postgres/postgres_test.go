package postgres_test

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/database"
	"github.com/ashrixlabs/magnetar/internal/repository/factory"
	"github.com/ashrixlabs/magnetar/internal/repository/postgres"
	"github.com/ashrixlabs/magnetar/internal/repository/repotest"
)

func TestPostgresRepositories_Compliance(t *testing.T) {
	repotest.RunAllTest(t, func(t *testing.T) *repotest.SharedRepoForDBBackends {
		t.Helper()

		dsn := os.Getenv("MAGNETAR_TEST_DATABASE_URL")
		if dsn == "" {
			t.Skip("MAGNETAR_TEST_DATABASE_URL is not set")
		}

		db, err := database.OpenPostgres(t.Context(), database.Config{
			DSN:             dsn,
			MaxOpenConns:    10,
			MaxIdleConns:    5,
			ConnMaxLifetime: 30 * time.Minute,
			ConnMaxIdleTime: 5 * time.Minute,
			PingTimeout:     5 * time.Second,
		})
		if err != nil {
			t.Fatalf("open test database: %v", err)
		}

		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		if err := database.Migrate(ctx, db, slog.Default()); err != nil {
			db.Close()
			t.Fatalf("migrate test database: %v", err)
		}

		t.Cleanup(func() {
			db.Close()
		})

		return &repotest.SharedRepoForDBBackends{
			Repos: &factory.Repositories{
				Agents:         postgres.NewAgentRepo(db),
				AgentConfigs:   postgres.NewAgentConfigRepo(db),
				Sources:        postgres.NewSourceRepo(db),
				UploadSessions: postgres.NewUploadSessionRepo(db),
				ContentObjects: postgres.NewContentObjectRepo(db),
				Versions:       postgres.NewIngestedVersionRepo(db),
			},

			DeleteSeededAgent: func(ctx context.Context, id string) error {
				_, err := db.Exec(
					ctx,
					`DELETE FROM agents WHERE id = $1`,
					id,
				)
				return err
			},

			CountAgentConfig: func(ctx context.Context, agentID string) int {
				var snapshotCount int

				err := db.QueryRow(ctx, `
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
				_, err := db.Exec(
					ctx,
					`DELETE FROM sources WHERE agent_id = $1`,
					agentID,
				)
				return err
			},
			DeleteUploadSession: func(ctx context.Context, sessionID string) error {
				tx, err := db.Begin(ctx)
				if err != nil {
					return err
				}
				defer func() {
					_ = tx.Rollback(ctx)
				}()

				if _, err := tx.Exec(ctx, `DELETE FROM ingested_versions WHERE session_id = $1`, sessionID); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, `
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
				if _, err := tx.Exec(ctx, `DELETE FROM upload_sessions WHERE id = $1`, sessionID); err != nil {
					return err
				}
				return tx.Commit(ctx)
			},
			DeleteUploadTestAgentData: func(ctx context.Context, agentID string) error {
				tx, err := db.Begin(ctx)
				if err != nil {
					return err
				}
				defer func() {
					_ = tx.Rollback(ctx)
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
					if _, err := tx.Exec(ctx, query, agentID); err != nil {
						return err
					}
				}
				return tx.Commit(ctx)
			},

			UpdateUploadSession: func(ctx context.Context, sessionID string, durableOffset int) error {
				_, err := db.Exec(ctx, `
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
				_, err := db.Exec(ctx, `
					UPDATE sources SET max_file_bytes = $1 WHERE id = $2
				`, maxFileBytes, sourceID)
				if err != nil {
					t.Fatalf("set source size limit: %v", err)
				}
				return err
			},

			CountUploadSessionState: func(ctx context.Context, sourceID, relativePath, state string) int {
				var activeCount int
				err := db.QueryRow(ctx, `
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
				err := db.QueryRow(ctx, `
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
				_, err := db.Exec(ctx, `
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
				_, err := db.Exec(ctx, `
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
