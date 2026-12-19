package agent

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"github.com/google/uuid"
)

type AgentRepository interface {
	Create(ctx context.Context, params CreateAgentParams, credentialHash []byte) (Agent, error)
	GetByID(ctx context.Context, id string) (Agent, error)
	List(ctx context.Context, filter ListAgentsFilter) (ListAgentsResult, error)
	GetByCredentialHash(ctx context.Context, hash []byte) (Agent, error)
	RotateCredential(ctx context.Context, params RotateAgentCredentialParams) error
	UpdateLastSeen(ctx context.Context, id string, at time.Time) error
	// SetStatus(ctx context.Context, id string, status AgentStatus) error
}



// AgentConfigRepository defines persistence operations for versioned agent configurations.
type AgentConfigRepository interface {
	GetApplied(ctx context.Context, agentID string) (AgentConfig, error)
	GetLatest(ctx context.Context, agentID string) (AgentConfig, error)
	GetRevision(ctx context.Context, agentID string, revision int64) (AgentConfig, error)
	ListRevisions(ctx context.Context, agentID string, limit int, cursor string) (ListConfigRevisionsResult, error)
	CreateRevision(ctx context.Context, agentID string, config json.RawMessage) (AgentConfig, error)
	UpdateAppliedRevision(ctx context.Context, agentID string, appliedRevision int64) error
}

const (
	maxConfigSize = 1 << 20 // 1 MiB
	credentialPrefix = "mgt_"
	credentialBytes = 32
)

type IssuedCredential struct {
	Plaintext string
	Hash      []byte
}

type AgentService struct {
	agentRepo       AgentRepository
	agentConfigRepo AgentConfigRepository
	sourceRepo      SourceRepository
	credTTL         time.Duration
	now             func() time.Time
}

func NewAgentService(
	agentRepo AgentRepository,
	agentConfigRepo AgentConfigRepository,
	credTTL time.Duration,
) *AgentService {
	return &AgentService{
		agentRepo:       agentRepo,
		agentConfigRepo: agentConfigRepo,
		credTTL:         credTTL,
		now:             time.Now,
	}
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

	params := CreateAgentParams{
		ID:                  agentID,
		Name:                name,
		CredentialExpiresAt: expiresAt,
	}

	created, err := i.agentRepo.Create(ctx, params, issued.Hash)
	if err != nil {
		return IssuedAgent{}, fmt.Errorf("persist agent: %w", err)
	}

	return IssuedAgent{
		ID:                  created.ID,
		Name:                created.Name,
		Status:              created.Status,
		CredentialText:      issued.Plaintext,
		CredentialHash:      created.CredentialHash,
		CredentialExpiresAt: created.CredentialExpiresAt,
	}, nil
}

func (i *AgentService) GetAgentByCredentialHash(ctx context.Context, hash string) (Agent, error) {
	if ctx.Err() != nil {
		return Agent{}, ctx.Err()
	}
	if len(hash) == sha256.Size {
		return i.agentRepo.GetByCredentialHash(ctx, []byte(hash))
	}
	rawBytes, err := hex.DecodeString(hash)
	if err != nil {
		return Agent{}, fmt.Errorf("hash conversion: %w", err)
	}
	return i.agentRepo.GetByCredentialHash(ctx, rawBytes)
}

func (i *AgentService) GetByID(ctx context.Context, agentID string) (Agent, error) {
	if _, err := uuid.Parse(agentID); err != nil {
		return Agent{}, fmt.Errorf("invalid agent ID: %w", err)
	}
	return i.agentRepo.GetByID(ctx, agentID)
}

func (i *AgentService) List(ctx context.Context, filter ListAgentsFilter) (ListAgentsResult, error) {
	return i.agentRepo.List(ctx, filter)
}

func (i *AgentService) Rotate(ctx context.Context, agentID string) (string, error) {

	if _, err := uuid.Parse(agentID); err != nil {
		return "", fmt.Errorf("invalid agent ID: %w", err)
	}

	// Check that the agent exists and is eligible for rotation.
	agent, err := i.agentRepo.GetByID(ctx, agentID)
	if err != nil {
		return "", fmt.Errorf("get agent: %w", err)
	}

	if agent.Status != AgentStatusActive {
		return "", ErrAgentDisabled
	}

	issued, err := GenerateCredential()
	if err != nil {
		return "", fmt.Errorf("generate agent credential: %w", err)
	}

	expiresAt := i.now().UTC().Add(i.credTTL)

	err = i.agentRepo.RotateCredential(
		ctx,
		RotateAgentCredentialParams{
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


// Heartbeat records agent liveness and returns the currently assigned
// configuration revision.
func (s *AgentService) Heartbeat(ctx context.Context, agentID string, appliedRevision int64) (HeartbeatResult, error) {
	if agentID == "" {
		return HeartbeatResult{}, errors.New("agent ID cannot be empty")
	}

	now := s.now().UTC()

	if err := s.agentRepo.UpdateLastSeen(ctx, agentID, now); err != nil {
		return HeartbeatResult{}, fmt.Errorf(
			"update agent last seen: %w", err,
		)
	}

	if err := s.agentConfigRepo.UpdateAppliedRevision(ctx, agentID, appliedRevision); err != nil {
		return HeartbeatResult{}, fmt.Errorf("update agent revision: %v", err)
	}

	config, err := s.agentConfigRepo.GetLatest(ctx, agentID)
	if err != nil {
		return HeartbeatResult{}, fmt.Errorf(
			"get current agent config: %w", err,
		)
	}

	return HeartbeatResult{
		ServerTime:           now,
		LatestConfigRevision: config.Revision,
	}, nil
}

// GetConfig returns the assigned snapshot unless the agent already
// has the requested revision.
func (s *AgentService) GetConfig(ctx context.Context, agentID string, knownRevision int64) (ConfigResult, error) {
	if agentID == "" {
		return ConfigResult{}, errors.New("agent ID cannot be empty")
	}
	if knownRevision < 0 {
		return ConfigResult{}, errors.New(
			"known config revision cannot be negative",
		)
	}

	current, err := s.agentConfigRepo.GetLatest(ctx, agentID)
	if err != nil {
		return ConfigResult{}, fmt.Errorf(
			"get current agent config: %w", err,
		)
	}

	if knownRevision == current.Revision {
		return ConfigResult{
			Revision:    current.Revision,
			NotModified: true,
		}, nil
	}

	// A client claiming a revision newer than the server's assigned
	// revision must not cause the server to return an older snapshot.
	if knownRevision > current.Revision {
		return ConfigResult{}, ErrKnownRevisionAhead
	}

	return ConfigResult{
		Revision:  current.Revision,
		Config:    current.Config,
		UpdatedAt: current.CreatedAt,
	}, nil
}

// SetConfig creates and assigns a complete configuration snapshot.
// This is intended for trusted operator-side application code.
func (s *AgentService) SetConfig(ctx context.Context, agentID string, config json.RawMessage) (AgentConfig, error) {
	if agentID == "" {
		return AgentConfig{}, errors.New(
			"agent ID cannot be empty",
		)
	}

	if len(config) == 0 || len(config) > maxConfigSize {
		return AgentConfig{}, fmt.Errorf(
			"configuration size must be between 1 and %d bytes",
			maxConfigSize,
		)
	}

	if !json.Valid(config) {
		return AgentConfig{}, errors.New(
			"invalid configuration JSON",
		)
	}

	var object map[string]json.RawMessage
	if err := json.Unmarshal(config, &object); err != nil || object == nil {
		return AgentConfig{}, errors.New(
			"configuration must be a JSON object",
		)
	}

	result, err := s.agentConfigRepo.CreateRevision(ctx, agentID, config)
	if err != nil {
		return AgentConfig{}, fmt.Errorf(
			"create agent config revision: %w", err,
		)
	}

	return result, nil
}

// GetCurrentConfig returns the latest assigned configuration snapshot for an agent.
func (s *AgentService) GetCurrentConfig(ctx context.Context, agentID string) (AgentConfig, error) {
	if agentID == "" {
		return AgentConfig{}, errors.New("agent ID cannot be empty")
	}

	current, err := s.agentConfigRepo.GetLatest(ctx, agentID)
	if err != nil {
		return AgentConfig{}, fmt.Errorf("get current agent config: %w", err)
	}
	return current, nil
}

// ListConfigRevisions returns paginated configuration revisions for an agent.
func (s *AgentService) ListConfigRevisions(ctx context.Context, agentID string, limit int, cursor string) (ListConfigRevisionsResult, error) {
	if agentID == "" {
		return ListConfigRevisionsResult{}, errors.New("agent ID cannot be empty")
	}
	return s.agentConfigRepo.ListRevisions(ctx, agentID, limit, cursor)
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
