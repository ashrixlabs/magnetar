package agent_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/ashrixlabs/magnetar/internal/testutil"
)

func TestCredentialIssuer_Create(t *testing.T) {
	tests := []struct {
		name          string
		agentName     string
		repositoryErr error
		wantErr       bool
	}{
		{
			name:      "successful creation",
			agentName: "office-edge-01",
		},
		{
			name:      "empty agent name",
			agentName: "",
			wantErr:   true,
		},
		{
			name:          "repository failure",
			agentName:     "office-edge-01",
			repositoryErr: errors.New("database unavailable"),
			wantErr:       true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := testutil.NewTestDB(t)
			repos := db.Repositories()
			decorated := db.Decorated()
			createCalls := 0
			decorated.Agents.CreateFn = func(ctx context.Context, params agent.CreateAgentParams, credentialHash []byte) (agent.Agent, error) {
				createCalls++
				if tt.repositoryErr != nil {
					return agent.Agent{}, tt.repositoryErr
				}
				return repos.Agents.Create(ctx, params, credentialHash)
			}

			issuer := agent.NewAgentService(decorated.Repositories().Agents, config.DefaultConfig().Agent)

			result, err := issuer.Create(context.Background(), tt.agentName)

			if tt.wantErr {
				if err == nil {
					t.Fatal("expected an error")
				}

				if result.CredentialText != "" {
					t.Fatal("credential returned after failed creation")
				}

				return
			}

			if err != nil {
				t.Fatalf("Create() error = %v", err)
			}
			cleanupCreatedAgent(t, db, result.ID)

			if result.ID == "" {
				t.Fatal("expected generated agent ID")
			}

			if result.Name != tt.agentName {
				t.Fatalf(
					"agent name = %q, want %q",
					result.Name,
					tt.agentName,
				)
			}

			if result.Status != agent.AgentStatusActive {
				t.Fatalf(
					"agent status = %q, want ACTIVE",
					result.Status,
				)
			}

			if result.CredentialText == "" {
				t.Fatal("expected plaintext credential")
			}

			if createCalls != 1 {
				t.Fatalf(
					"repository Create calls = %d, want 1",
					createCalls,
				)
			}

			verifier, err := agent.CredentialHash(result.CredentialText)
			if err != nil {
				t.Fatalf("invalid issued credential: %v", err)
			}

			if !bytes.Equal(result.CredentialHash, verifier) {
				t.Fatal("persisted credential hash does not match credential")
			}

			persisted, err := repos.Agents.GetByID(context.Background(), result.ID)
			if err != nil {
				t.Fatalf("load persisted agent: %v", err)
			}
			if persisted.Name != result.Name || persisted.Status != result.Status ||
				!bytes.Equal(persisted.CredentialHash, verifier) ||
				!persisted.CredentialExpiresAt.Equal(result.CredentialExpiresAt) {
				t.Fatalf("persisted agent = %+v, want the issued agent", persisted)
			}
		})
	}
}

func TestGenerateCredential(t *testing.T) {
	credential, err := agent.GenerateCredential()
	if err != nil {
		t.Fatalf("generate credential: %v", err)
	}

	if credential.Plaintext == "" {
		t.Fatal("expected plaintext credential")
	}

	if len(credential.Hash) != 32 {
		t.Fatalf(
			"expected 32-byte hash, got %d",
			len(credential.Hash),
		)
	}

	hash, err := agent.CredentialHash(credential.Plaintext)
	if err != nil {
		t.Fatalf("calculate hash: %v", err)
	}

	if !bytes.Equal(hash, credential.Hash) {
		t.Fatal("generated hash does not match calculated hash")
	}
}
func TestRotateReplacesCredential(t *testing.T) {
	db := testutil.NewTestDB(t)
	created := db.SeedAgent(t, "office-edge-01")
	issuer := agent.NewAgentService(db.Repositories().Agents, config.DefaultConfig().Agent)

	newCredential, err := issuer.Rotate(t.Context(), created.ID)
	if err != nil {
		t.Fatal(err)
	}

	newVerifier, err := agent.CredentialHash(newCredential)
	if err != nil {
		t.Fatal(err)
	}

	if bytes.Equal(created.CredentialHash, newVerifier) {
		t.Fatal("rotation must generate a new credential")
	}

	if _, err := db.Repositories().Agents.GetByCredentialHash(t.Context(), created.CredentialHash); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("old credential should no longer resolve: %v", err)
	}

	rotated, err := db.Repositories().Agents.GetByCredentialHash(t.Context(), newVerifier)
	if err != nil {
		t.Fatalf("new credential should resolve: %v", err)
	}

	if rotated.ID != created.ID {
		t.Fatal("rotation must preserve agent identity")
	}
}

func TestGenerateUniqueCredential(t *testing.T) {
	first, err := agent.GenerateCredential()
	if err != nil {
		t.Fatal(err)
	}

	second, err := agent.GenerateCredential()
	if err != nil {
		t.Fatal(err)
	}

	if first.Plaintext == second.Plaintext {
		t.Fatal("generated credentials should be unique")
	}

	if !strings.HasPrefix(first.Plaintext, "mgt_") {
		t.Fatalf("unexpected credential prefix: %q", first.Plaintext)
	}

	if string(first.Hash) == "" {
		t.Fatal("expected a verifier")
	}

	if first.Plaintext == string(first.Hash) {
		t.Fatal("plaintext credential must not equal verifier")
	}
}

func cleanupCreatedAgent(t *testing.T, db testutil.TestDB, agentID string) {
	t.Helper()

	postgres, ok := db.(*testutil.Postgres)
	if !ok {
		return
	}
	t.Cleanup(func() {
		if postgres.DB == nil {
			return
		}
		if _, err := postgres.DB.Exec(context.Background(), "DELETE FROM agents WHERE id = $1", agentID); err != nil {
			t.Errorf("clean up created agent: %v", err)
		}
	})
}
