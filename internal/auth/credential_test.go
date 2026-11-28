package auth

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/repository"
)

type fakeAgentRepository struct {
	createdParams repository.CreateAgentParams
	createErr     error
	createCalls   int
}

func (f *fakeAgentRepository) Create(
	_ context.Context,
	params repository.CreateAgentParams,
	credentialHash string,
) error {
	f.createCalls++
	f.createdParams = params
	return f.createErr
}

func (f *fakeAgentRepository) GetByID(
	context.Context,
	string,
) (repository.Agent, error) {
	return repository.Agent{}, nil
}

func (f *fakeAgentRepository) GetByCredentialHash(
	context.Context,
	string,
) (repository.Agent, error) {
	return repository.Agent{}, nil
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

func TestCredentialIssuer_Create(t *testing.T) {
	tests := []struct {
		name        string
		agentName   string
		repositoryErr error
		wantErr     bool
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

			issuer := NewCredentialIssuer(repo)

			result, err := issuer.Create(context.Background(),tt.agentName)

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
