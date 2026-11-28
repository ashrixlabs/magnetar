package agent

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"time"

	// "github.com/ashrixlabs/magnetar/internal/auth"
	"github.com/ashrixlabs/magnetar/internal/config"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/google/uuid"
)

const credentialPrefix = "mgt_"

const credentialBytes = 32

type IssuedCredential struct {
	Plaintext string
	Hash      []byte
}

type AgentService struct {
	agents  repository.AgentRepository
	credTTL time.Duration
	now     func() time.Time
}

type IssuedAgent struct {
	ID                  string
	Name                string
	Status              repository.AgentStatus
	CredentialText      string
	CredentialHash      []byte
	CredentialExpiresAt time.Time
}

func NewAgentService(agents repository.AgentRepository, cfg config.AgentConfig) *AgentService {
	return &AgentService{agents: agents, credTTL: time.Duration(cfg.CredentialTTL), now: time.Now}
}

func (i *AgentService) Create(ctx context.Context, name string) (IssuedAgent, error) {
	if name == "" {
		return IssuedAgent{}, fmt.Errorf("agent name is required")
	}

	issued, err := GenerateCredential()
	if err != nil {
		return IssuedAgent{}, fmt.Errorf("generate agent credential: %w", err)
	}

	now := i.now().UTC()
	expiresAt := now.Add(i.credTTL)

	agentID := uuid.NewString()

	params := repository.CreateAgentParams{
		ID:                  agentID,
		Name:                name,
		CredentialExpiresAt: expiresAt,
	}

	if err := i.agents.Create(ctx, params, issued.Hash); err != nil {
		return IssuedAgent{}, fmt.Errorf("persist agent: %w", err)
	}

	return IssuedAgent{
		ID:                  agentID,
		Name:                name,
		Status:              repository.AgentStatusActive,
		CredentialText:      issued.Plaintext,
		CredentialHash:      issued.Hash,
		CredentialExpiresAt: expiresAt,
	}, nil
}

func (i *AgentService) GetAgentByCredentialHash(ctx context.Context, hash string) (repository.Agent, error) {
	if ctx.Err() != nil {
		return repository.Agent{}, ctx.Err()
	}
	return i.GetAgentByCredentialHash(ctx, hash)
}

func (i *AgentService) Rotate(ctx context.Context, agentID string) (string, error) {

	if _, err := uuid.Parse(agentID); err != nil {
		return "", fmt.Errorf("invalid agent ID: %w", err)
	}

	// Check that the agent exists and is eligible for rotation.
	agent, err := i.agents.GetByID(ctx, agentID)
	if err != nil {
		return "", fmt.Errorf("get agent: %w", err)
	}

	if agent.Status != repository.AgentStatusActive {
		return "", ErrAgentDisabled
	}

	issued, err := GenerateCredential()
	if err != nil {
		return "", fmt.Errorf("generate agent credential: %w", err)
	}

	expiresAt := i.now().UTC().Add(i.credTTL)

	err = i.agents.RotateCredential(
		ctx,
		repository.RotateAgentCredentialParams{
			ID:                  agentID,
			CredentialHash:      issued.Hash,
			CredentialExpiresAt: expiresAt,
		},
	)
	if err != nil {
		return "", fmt.Errorf("persist rotated credential: %w", err)
	}

	return issued.Plaintext, nil
}

func GenerateCredential() (IssuedCredential, error) {
	var secret [credentialBytes]byte

	if _, err := rand.Read(secret[:]); err != nil {
		return IssuedCredential{}, fmt.Errorf(
			"generate credential: %w",
			err,
		)
	}

	plaintext := credentialPrefix + base64.RawURLEncoding.EncodeToString(secret[:])

	hash := sha256.Sum256([]byte(plaintext))

	return IssuedCredential{
		Plaintext: plaintext,
		Hash:      hash[:],
	}, nil
}

func CredentialHash(plaintext string) ([]byte, error) {
	if len(plaintext) == 0 {
		return nil, ErrInvalidCredential
	}

	if len(plaintext) < len(credentialPrefix) ||
		plaintext[:len(credentialPrefix)] != credentialPrefix {
		return nil, ErrInvalidCredential
	}

	encoded := plaintext[len(credentialPrefix):]

	secret, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return nil, ErrInvalidCredential
	}

	if len(secret) != credentialBytes {
		return nil, ErrInvalidCredential
	}

	hash := sha256.Sum256([]byte(plaintext))

	return hash[:], nil
}
