package repotest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/ashrixlabs/magnetar/internal/repository/factory"
	"github.com/google/uuid"
)

func testHash(seed string) []byte {
	sum := sha256.Sum256([]byte(seed))
	return sum[:]
}

func seedAgent(t *testing.T, ctx context.Context, shrepo *SharedRepoForDBBackends, repos *factory.Repositories, name string) (agent.Agent, []byte) {
	t.Helper()

	id := uuid.NewString()
	hash := testHash(uuid.NewString())
	expires := time.Now().UTC().Add(24 * time.Hour).Truncate(time.Microsecond)

	created, err := repos.Agents.Create(ctx, agent.CreateAgentParams{
		ID:                  id,
		Name:                name,
		CredentialExpiresAt: expires,
	}, hash)
	if err != nil {
		t.Fatalf("create test agent: %v", err)
	}

	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(
			context.Background(), 5*time.Second,
		)
		defer cancel()

		if err := shrepo.DeleteSeededAgent(cleanupCtx, id); err != nil {
			t.Errorf("delete test agent: %v", err)
		}
	})

	return created, hash
}

func runAgentSuite(t *testing.T, sharedRepo func(t *testing.T) *SharedRepoForDBBackends) {
	t.Run("CreateAndLookup", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()

		created, hash := seedAgent(t, ctx, h, h.Repos, "edge-1")
		id := created.ID

		if created.Name != "edge-1" ||
			created.Status != agent.AgentStatusActive ||
			!bytes.Equal(created.CredentialHash, hash) ||
			created.CredentialExpiresAt.IsZero() ||
			created.CreatedAt.IsZero() ||
			created.UpdatedAt.IsZero() {
			t.Fatalf("unexpected agent returned by Create: %+v", created)
		}

		byID, err := h.Repos.Agents.GetByID(ctx, id)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		if byID.ID != id || byID.Name != "edge-1" || byID.Status != agent.AgentStatusActive {
			t.Fatalf("unexpected agent: %+v", byID)
		}
		if !bytes.Equal(byID.CredentialHash, hash) {
			t.Fatalf("credential hash mismatch")
		}

		byHash, err := h.Repos.Agents.GetByCredentialHash(ctx, hash)
		if err != nil {
			t.Fatalf("GetByCredentialHash: %v", err)
		}
		if byHash.ID != id {
			t.Fatalf("GetByCredentialHash id = %s, want %s", byHash.ID, id)
		}
	})

	t.Run("NotFound", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()

		if _, err := h.Repos.Agents.GetByID(ctx, uuid.NewString()); !errors.Is(err, repository.ErrNotFound) {
			t.Fatalf("GetByID unknown err = %v, want ErrNotFound", err)
		}
		if _, err := h.Repos.Agents.GetByCredentialHash(ctx, testHash("missing-"+uuid.NewString())); !errors.Is(err, repository.ErrNotFound) {
			t.Fatalf("GetByCredentialHash unknown err = %v, want ErrNotFound", err)
		}
		if err := h.Repos.Agents.UpdateLastSeen(ctx, uuid.NewString(), time.Now().UTC()); !errors.Is(err, repository.ErrNotFound) {
			t.Fatalf("UpdateLastSeen unknown err = %v, want ErrNotFound", err)
		}
		if err := h.Repos.Agents.SetStatus(ctx, uuid.NewString(), agent.AgentStatusDisabled); !errors.Is(err, repository.ErrNotFound) {
			t.Fatalf("SetStatus unknown err = %v, want ErrNotFound", err)
		}
	})

	t.Run("UpdateLastSeenStatusAndRotate", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()

		created, oldHash := seedAgent(t, ctx, h, h.Repos, "edge-2")
		id := created.ID
		seenAt := time.Now().UTC().Truncate(time.Microsecond)

		if err := h.Repos.Agents.UpdateLastSeen(ctx, id, seenAt); err != nil {
			t.Fatalf("UpdateLastSeen: %v", err)
		}

		got, err := h.Repos.Agents.GetByID(ctx, id)
		if err != nil {
			t.Fatalf("GetByID: %v", err)
		}
		if got.LastSeenAt == nil || !got.LastSeenAt.Equal(seenAt) {
			t.Fatalf("LastSeenAt = %v, want %v", got.LastSeenAt, seenAt)
		}

		newHash := testHash("rotated-secret-" + uuid.NewString())
		newExpiry := seenAt.Add(48 * time.Hour)
		if err := h.Repos.Agents.RotateCredential(ctx, agent.RotateAgentCredentialParams{
			ID:                  id,
			CredentialHash:      newHash,
			CredentialExpiresAt: newExpiry,
		}); err != nil {
			t.Fatalf("RotateCredential: %v", err)
		}

		if _, err := h.Repos.Agents.GetByCredentialHash(ctx, oldHash); !errors.Is(err, repository.ErrNotFound) {
			t.Fatalf("old credential still resolves: %v", err)
		}
		if rotated, err := h.Repos.Agents.GetByCredentialHash(ctx, newHash); err != nil || rotated.ID != id {
			t.Fatalf("new credential lookup failed: %+v, err=%v", rotated, err)
		}

		if err := h.Repos.Agents.SetStatus(ctx, id, agent.AgentStatus("BOGUS")); err == nil {
			t.Fatal("expected error for invalid agent status")
		}

		if err := h.Repos.Agents.SetStatus(ctx, id, agent.AgentStatusDisabled); err != nil {
			t.Fatalf("SetStatus disabled: %v", err)
		}

		if err := h.Repos.Agents.UpdateLastSeen(ctx, id, seenAt.Add(time.Minute)); !errors.Is(err, repository.ErrNotFound) {
			t.Fatalf("UpdateLastSeen on disabled agent = %v, want ErrNotFound", err)
		}
		if err := h.Repos.Agents.RotateCredential(ctx, agent.RotateAgentCredentialParams{
			ID:                  id,
			CredentialHash:      testHash("after-disable-" + uuid.NewString()),
			CredentialExpiresAt: newExpiry,
		}); !errors.Is(err, repository.ErrNotFound) {
			t.Fatalf("RotateCredential on disabled agent = %v, want ErrNotFound", err)
		}

		if err := h.Repos.Agents.SetStatus(ctx, id, agent.AgentStatusActive); err != nil {
			t.Fatalf("SetStatus active: %v", err)
		}
	})

	t.Run("List", func(t *testing.T) {
		h := sharedRepo(t)
		ctx := context.Background()

		a1, _ := seedAgent(t, ctx, h, h.Repos, "list-agent-1")
		a2, _ := seedAgent(t, ctx, h, h.Repos, "list-agent-2")
		a3, _ := seedAgent(t, ctx, h, h.Repos, "list-agent-3")

		if _, err := h.Repos.Agents.List(ctx, agent.ListAgentsFilter{
			Limit:  2,
			Cursor: "not-a-valid-cursor",
		}); !errors.Is(err, repository.ErrInvalidCursor) {
			t.Fatalf("List invalid cursor err = %v, want ErrInvalidCursor", err)
		}

		var (
			cursor  string
			seenIDs = make(map[string]int)
			ordered []string
		)
		for page := 0; ; page++ {
			res, err := h.Repos.Agents.List(ctx, agent.ListAgentsFilter{
				Limit:  2,
				Cursor: cursor,
			})
			if err != nil {
				t.Fatalf("List page %d: %v", page, err)
			}
			if len(res.Items) > 2 {
				t.Fatalf("page %d len = %d, want <= 2", page, len(res.Items))
			}
			for _, item := range res.Items {
				if _, dup := seenIDs[item.ID]; dup {
					t.Fatalf("duplicate agent ID %s across pages", item.ID)
				}
				seenIDs[item.ID] = len(ordered)
				ordered = append(ordered, item.ID)
			}
			if res.NextCursor == "" {
				break
			}
			cursor = res.NextCursor
			if page > 100 {
				t.Fatal("pagination did not terminate")
			}
		}

		idx1, ok1 := seenIDs[a1.ID]
		idx2, ok2 := seenIDs[a2.ID]
		idx3, ok3 := seenIDs[a3.ID]
		if !ok1 || !ok2 || !ok3 {
			t.Fatalf("missing seeded agents in List result: ok1=%v ok2=%v ok3=%v", ok1, ok2, ok3)
		}
		if !(idx1 < idx2 && idx2 < idx3) {
			t.Fatalf("unexpected agent order: idx1=%d idx2=%d idx3=%d", idx1, idx2, idx3)
		}
	})
}
