package auth

import (
	"context"
	"fmt"

	// "github.com/ashrixlabs/magnetar/internal/auth"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/google/uuid"
)

type CredentialIssuer struct {
	agents repository.AgentRepository
}

type IssuedAgent struct {
	ID         string
	Name       string
	Status     repository.AgentStatus
	CredentialText string
	CredentialHash []byte
}

func NewCredentialIssuer(agents repository.AgentRepository) *CredentialIssuer {
	return &CredentialIssuer{agents: agents}
}

func (i *CredentialIssuer) Create(ctx context.Context, name string) (IssuedAgent, error) {
	if name == "" {
		return IssuedAgent{}, fmt.Errorf("agent name is required")
	}

	issued, err := GenerateCredential()
	if err != nil {
		return IssuedAgent{}, fmt.Errorf("generate agent credential: %w", err)
	}

	agentID := uuid.NewString()

	params := repository.CreateAgentParams{
		ID:             agentID,
		Name:           name,
		// CredentialHash: string(issued.Hash),
	}

	if err := i.agents.Create(ctx, params, string(issued.Hash)); err != nil {
		return IssuedAgent{}, fmt.Errorf("persist agent: %w", err)
	}

	return IssuedAgent{
		ID:         agentID,
		Name:       name,
		Status:     repository.AgentStatusActive,
		CredentialText: issued.Plaintext,
		CredentialHash: issued.Hash,
	}, nil
}
