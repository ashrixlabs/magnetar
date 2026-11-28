package agent

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/repository"
)

type fakeAgentRepository struct {
	createdParams repository.CreateAgentParams
	agents        []repository.Agent
	createErr     error
	createCalls   int
}

func (f *fakeAgentRepository) Create(
	_ context.Context,
	params repository.CreateAgentParams,
	credentialHash []byte,
) error {
	f.createCalls++
	f.createdParams = params
	f.agents = append(f.agents, repository.Agent{ID: params.ID, Name: params.Name, CredentialHash: credentialHash, CredentialExpiresAt: params.CredentialExpiresAt, Status: "ACTIVE"})
	return f.createErr
}

func (f *fakeAgentRepository) GetByID(
	ctx context.Context,
	id string,
) (repository.Agent, error) {
	for _, ag := range f.agents {
		if ag.ID == id {
			return ag, nil
		}
	}
	return repository.Agent{}, repository.ErrNotFound
}

func (f *fakeAgentRepository) GetByCredentialHash(
	ctx context.Context,
	hash []byte,
) (repository.Agent, error) {
	for _, ag := range f.agents {
		if string(ag.CredentialHash) == string(hash) {
			return ag, nil
		}
	}
	return repository.Agent{}, repository.ErrNotFound
}

func (f *fakeAgentRepository) UpdateLastSeen(
	context.Context,
	string,
	time.Time,
) error {
	return nil
}

func (f *fakeAgentRepository) SetStatus(
	context.Context,
	string,
	repository.AgentStatus,
) error {
	return nil
}
func (f *fakeAgentRepository) RotateCredential(
	ctx context.Context,
	repo repository.RotateAgentCredentialParams,
) error {
	for i := range f.agents {
		if f.agents[i].ID == repo.ID {
			f.agents[i].CredentialExpiresAt = time.Now().Add(29 * time.Second)
			f.agents[i].CredentialHash = repo.CredentialHash
			return nil
		}
	}
	return errors.New("not found")
}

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
			repo := &fakeAgentRepository{
				createErr: tt.repositoryErr,
			}

			issuer := NewAgentService(repo, config.DefaultConfig().Agent)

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

			if result.Status != repository.AgentStatusActive {
				t.Fatalf(
					"agent status = %q, want ACTIVE",
					result.Status,
				)
			}

			if result.CredentialText == "" {
				t.Fatal("expected plaintext credential")
			}

			if repo.createCalls != 1 {
				t.Fatalf(
					"repository Create calls = %d, want 1",
					repo.createCalls,
				)
			}

			verifier, err := CredentialHash(result.CredentialText)
			if err != nil {
				t.Fatalf("invalid issued credential: %v", err)
			}

			if string(result.CredentialHash) != string(verifier) {
				t.Fatal("persisted credential hash does not match credential")
			}
		})
	}
}

func TestGenerateCredential(t *testing.T) {
	credential, err := GenerateCredential()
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

	hash, err := CredentialHash(credential.Plaintext)
	if err != nil {
		t.Fatalf("calculate hash: %v", err)
	}

	if !bytes.Equal(hash, credential.Hash) {
		t.Fatal("generated hash does not match calculated hash")
	}
}
func TestRotateReplacesCredential(t *testing.T) {
	// Construct a fake repository and issuer.
	repo := &fakeAgentRepository{}

	issuer := NewAgentService(repo, config.DefaultConfig().Agent)

	// Create an agent first.
	created, err := issuer.Create(t.Context(), "office-edge-01")
	if err != nil {
		t.Fatal(err)
	}

	oldVerifier, err := CredentialHash(created.CredentialText)
	if err != nil {
		t.Fatal(err)
	}

	newCredential, err := issuer.Rotate(t.Context(), created.ID)
	if err != nil {
		t.Fatal(err)
	}

	newVerifier, err := CredentialHash(newCredential)
	if err != nil {
		t.Fatal(err)
	}

	if string(oldVerifier) == string(newVerifier) {
		t.Fatal("rotation must generate a new credential")
	}

	t.Log(oldVerifier)
	t.Log(newVerifier)

	if _, err := repo.GetByCredentialHash(t.Context(), oldVerifier); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("old credential should no longer resolve: %v", err)
	}

	agent, err := repo.GetByCredentialHash(t.Context(), newVerifier)
	if err != nil {
		t.Fatalf("new credential should resolve: %v", err)
	}

	if agent.ID != created.ID {
		t.Fatal("rotation must preserve agent identity")
	}
}

func TestGenerateUniqueCredential(t *testing.T) {
	first, err := GenerateCredential()
	if err != nil {
		t.Fatal(err)
	}

	second, err := GenerateCredential()
	if err != nil {
		t.Fatal(err)
	}

	if first.Plaintext == second.Plaintext {
		t.Fatal("generated credentials should be unique")
	}

	if !strings.HasPrefix(first.Plaintext, credentialPrefix) {
		t.Fatalf("unexpected credential prefix: %q", first.Plaintext)
	}

	if string(first.Hash) == "" {
		t.Fatal("expected a verifier")
	}

	if first.Plaintext == string(first.Hash) {
		t.Fatal("plaintext credential must not equal verifier")
	}
}
