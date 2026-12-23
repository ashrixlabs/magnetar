package agent_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ashrixlabs/magnetar/internal/agent"
	"github.com/ashrixlabs/magnetar/internal/ingestion"
	"github.com/ashrixlabs/magnetar/internal/repository"
	"github.com/ashrixlabs/magnetar/internal/testutil"
	"github.com/google/uuid"
)

func newTestSourceService(t *testing.T) (
	*agent.SourceService,
	*agent.AgentService,
	testutil.TestDB,
	*testutil.DecoratedRepositories,
	string,
) {
	t.Helper()

	db := testutil.NewTestDB(t)
	created := db.SeedAgent(t, "source-service-test-agent")
	decorated := db.Decorated()
	service := agent.NewSourceService(decorated.Sources, decorated.Agents, decorated.AgentConfigs)
	agentSvc := agent.NewAgentService(decorated.Agents, decorated.AgentConfigs, 10*time.Minute)

	return service, agentSvc, db, decorated, created.ID
}

func TestSourceService_Create(t *testing.T) {
	t.Run("generates ID and trims fields", func(t *testing.T) {
		svc, _, _, _, agentID := newTestSourceService(t)
		ctx := context.Background()

		got, err := svc.Create(ctx, agent.CreateSourceParams{
			AgentID:         agentID,
			Name:            "  docs-source  ",
			RootPathLabel:   "  /var/docs  ",
			ScanIntervalSec: 60,
			MaxFileBytes:    1024,
		})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if _, err := uuid.Parse(got.ID); err != nil {
			t.Fatalf("generated ID %q is not a valid UUID: %v", got.ID, err)
		}
		if got.AgentID != agentID {
			t.Fatalf("AgentID = %q, want %q", got.AgentID, agentID)
		}
		if got.Name != "docs-source" {
			t.Fatalf("Name = %q, want %q", got.Name, "docs-source")
		}
		if got.RootPathLabel != "/var/docs" {
			t.Fatalf("RootPathLabel = %q, want %q", got.RootPathLabel, "/var/docs")
		}
		if !got.Enabled || got.ScanIntervalSec != 60 || got.MaxFileBytes != 1024 {
			t.Fatalf("unexpected source fields: %+v", got)
		}
	})

	t.Run("accepts explicit valid ID", func(t *testing.T) {
		svc, _, _, _, agentID := newTestSourceService(t)
		explicitID := uuid.NewString()

		got, err := svc.Create(context.Background(), agent.CreateSourceParams{
			ID:              explicitID,
			AgentID:         agentID,
			Name:            "explicit",
			RootPathLabel:   "/data",
			ScanIntervalSec: 120,
			MaxFileBytes:    2048,
		})
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if got.ID != explicitID {
			t.Fatalf("ID = %q, want %q", got.ID, explicitID)
		}
	})

	t.Run("validation errors", func(t *testing.T) {
		svc, _, _, _, agentID := newTestSourceService(t)
		ctx := context.Background()

		tests := []struct {
			name   string
			params agent.CreateSourceParams
		}{
			{
				name: "invalid agent_id",
				params: agent.CreateSourceParams{
					AgentID:         "not-a-uuid",
					Name:            "docs",
					RootPathLabel:   "/docs",
					ScanIntervalSec: 60,
					MaxFileBytes:    1024,
				},
			},
			{
				name: "empty name",
				params: agent.CreateSourceParams{
					AgentID:         agentID,
					Name:            "   ",
					RootPathLabel:   "/docs",
					ScanIntervalSec: 60,
					MaxFileBytes:    1024,
				},
			},
			{
				name: "empty root_path_label",
				params: agent.CreateSourceParams{
					AgentID:         agentID,
					Name:            "docs",
					RootPathLabel:   " \t ",
					ScanIntervalSec: 60,
					MaxFileBytes:    1024,
				},
			},
			{
				name: "non-positive scan_interval_sec",
				params: agent.CreateSourceParams{
					AgentID:         agentID,
					Name:            "docs",
					RootPathLabel:   "/docs",
					ScanIntervalSec: 0,
					MaxFileBytes:    1024,
				},
			},
			{
				name: "non-positive max_file_bytes",
				params: agent.CreateSourceParams{
					AgentID:         agentID,
					Name:            "docs",
					RootPathLabel:   "/docs",
					ScanIntervalSec: 60,
					MaxFileBytes:    -1,
				},
			},
			{
				name: "invalid explicit source id",
				params: agent.CreateSourceParams{
					ID:              "bad-id",
					AgentID:         agentID,
					Name:            "docs",
					RootPathLabel:   "/docs",
					ScanIntervalSec: 60,
					MaxFileBytes:    1024,
				},
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				_, err := svc.Create(ctx, tt.params)
				if !errors.Is(err, agent.ErrInvalidSourceConfig) {
					t.Fatalf("Create(%s) err = %v, want ErrInvalidSourceConfig", tt.name, err)
				}
			})
		}
	})

	t.Run("unknown agent returns ErrNotFound", func(t *testing.T) {
		svc, _, _, decorated, _ := newTestSourceService(t)
		createCalled := false
		decorated.Sources.CreateFn = func(ctx context.Context, params agent.CreateSourceParams) error {
			createCalled = true
			return nil
		}

		_, err := svc.Create(context.Background(), agent.CreateSourceParams{
			AgentID:         uuid.NewString(),
			Name:            "docs",
			RootPathLabel:   "/docs",
			ScanIntervalSec: 60,
			MaxFileBytes:    1024,
		})
		if !errors.Is(err, repository.ErrNotFound) {
			t.Fatalf("Create unknown agent err = %v, want ErrNotFound", err)
		}
		if createCalled {
			t.Fatal("sources.Create should not be called when agent does not exist")
		}
	})

	t.Run("propagates repository Create error", func(t *testing.T) {
		svc, _, _, decorated, agentID := newTestSourceService(t)
		repoErr := errors.New("insert failed")
		decorated.Sources.CreateFn = func(ctx context.Context, params agent.CreateSourceParams) error {
			return repoErr
		}

		_, err := svc.Create(context.Background(), agent.CreateSourceParams{
			AgentID:         agentID,
			Name:            "docs",
			RootPathLabel:   "/docs",
			ScanIntervalSec: 60,
			MaxFileBytes:    1024,
		})
		if !errors.Is(err, repoErr) {
			t.Fatalf("Create err = %v, want %v", err, repoErr)
		}
	})
}

func TestSourceService_GetByID(t *testing.T) {
	svc, _, db, _, agentID := newTestSourceService(t)
	ctx := context.Background()

	seeded := db.SeedSource(t, agentID, 4096)

	got, err := svc.GetByID(ctx, seeded.ID)
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if got.ID != seeded.ID || got.AgentID != agentID {
		t.Fatalf("unexpected source: %+v", got)
	}

	if _, err := svc.GetByID(ctx, "not-a-uuid"); !errors.Is(err, agent.ErrInvalidSourceConfig) {
		t.Fatalf("GetByID invalid id err = %v, want ErrInvalidSourceConfig", err)
	}

	if _, err := svc.GetByID(ctx, uuid.NewString()); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("GetByID unknown id err = %v, want ErrNotFound", err)
	}
}

func TestSourceService_ListAndListByAgent(t *testing.T) {
	svc, _, db, _, agentID := newTestSourceService(t)
	ctx := context.Background()

	otherAgent := db.SeedAgent(t, "other-source-agent")
	s1 := db.SeedSource(t, agentID, 1024)
	s2 := db.SeedSource(t, agentID, 2048)
	s3 := db.SeedSource(t, agentID, 4096)
	_ = db.SeedSource(t, otherAgent.ID, 8192)

	disabled := false
	if _, err := svc.Update(ctx, agent.UpdateSourceParams{
		ID:       s2.ID,
		IsActive: &disabled,
	}); err != nil {
		t.Fatalf("disable s2: %v", err)
	}

	if _, err := svc.List(ctx, agent.ListSourcesFilter{AgentID: "bad-uuid"}); !errors.Is(err, agent.ErrInvalidSourceConfig) {
		t.Fatalf("List invalid agent_id err = %v, want ErrInvalidSourceConfig", err)
	}
	if _, err := svc.List(ctx, agent.ListSourcesFilter{Cursor: "bad-cursor"}); !errors.Is(err, repository.ErrInvalidCursor) {
		t.Fatalf("List invalid cursor err = %v, want ErrInvalidCursor", err)
	}

	page1, err := svc.List(ctx, agent.ListSourcesFilter{
		AgentID: agentID,
		Limit:   2,
	})
	if err != nil {
		t.Fatalf("List page 1: %v", err)
	}
	if len(page1.Items) != 2 || page1.NextCursor == "" {
		t.Fatalf("unexpected page 1: %+v", page1)
	}

	page2, err := svc.List(ctx, agent.ListSourcesFilter{
		AgentID: agentID,
		Limit:   2,
		Cursor:  page1.NextCursor,
	})
	if err != nil {
		t.Fatalf("List page 2: %v", err)
	}
	if len(page2.Items) != 1 || page2.NextCursor != "" {
		t.Fatalf("unexpected page 2: %+v", page2)
	}

	activeTrue := true
	activeOnly, err := svc.List(ctx, agent.ListSourcesFilter{
		AgentID:  agentID,
		IsActive: &activeTrue,
	})
	if err != nil {
		t.Fatalf("List active=true: %v", err)
	}
	if len(activeOnly.Items) != 2 || activeOnly.Items[0].ID != s1.ID || activeOnly.Items[1].ID != s3.ID {
		t.Fatalf("unexpected activeOnly items: %+v", activeOnly.Items)
	}

	if _, err := svc.ListByAgent(ctx, "bad-uuid"); !errors.Is(err, agent.ErrInvalidSourceConfig) {
		t.Fatalf("ListByAgent invalid id err = %v, want ErrInvalidSourceConfig", err)
	}
	byAgent, err := svc.ListByAgent(ctx, agentID)
	if err != nil {
		t.Fatalf("ListByAgent: %v", err)
	}
	if len(byAgent) != 3 {
		t.Fatalf("ListByAgent len = %d, want 3", len(byAgent))
	}
}

func TestSourceService_Update(t *testing.T) {
	svc, _, db, _, agentID := newTestSourceService(t)
	ctx := context.Background()

	seeded := db.SeedSource(t, agentID, 1024)

	newName := "  trimmed-name  "
	newRoot := "  /srv/data  "
	newActive := false
	newInterval := int32(600)
	newMaxBytes := int64(8192)

	updated, err := svc.Update(ctx, agent.UpdateSourceParams{
		ID:              seeded.ID,
		Name:            &newName,
		RootPathLabel:   &newRoot,
		IsActive:        &newActive,
		ScanIntervalSec: &newInterval,
		MaxFileBytes:    &newMaxBytes,
	})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if updated.Name != "trimmed-name" ||
		updated.RootPathLabel != "/srv/data" ||
		updated.Enabled != newActive ||
		updated.ScanIntervalSec != newInterval ||
		updated.MaxFileBytes != newMaxBytes {
		t.Fatalf("unexpected updated source: %+v", updated)
	}

	empty := "   "
	zeroInterval := int32(0)
	zeroBytes := int64(0)
	tests := []struct {
		name   string
		params agent.UpdateSourceParams
	}{
		{name: "invalid id", params: agent.UpdateSourceParams{ID: "bad-id"}},
		{name: "empty name", params: agent.UpdateSourceParams{ID: seeded.ID, Name: &empty}},
		{name: "empty root_path_label", params: agent.UpdateSourceParams{ID: seeded.ID, RootPathLabel: &empty}},
		{name: "non-positive scan_interval_sec", params: agent.UpdateSourceParams{ID: seeded.ID, ScanIntervalSec: &zeroInterval}},
		{name: "non-positive max_file_bytes", params: agent.UpdateSourceParams{ID: seeded.ID, MaxFileBytes: &zeroBytes}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := svc.Update(ctx, tt.params)
			if !errors.Is(err, agent.ErrInvalidSourceConfig) {
				t.Fatalf("Update(%s) err = %v, want ErrInvalidSourceConfig", tt.name, err)
			}
		})
	}

	if _, err := svc.Update(ctx, agent.UpdateSourceParams{
		ID:   uuid.NewString(),
		Name: &newName,
	}); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("Update unknown id err = %v, want ErrNotFound", err)
	}
}

func TestSourceService_Delete(t *testing.T) {
	svc, _, db, _, agentID := newTestSourceService(t)
	ctx := context.Background()

	if err := svc.Delete(ctx, "not-a-uuid"); !errors.Is(err, agent.ErrInvalidSourceConfig) {
		t.Fatalf("Delete invalid id err = %v, want ErrInvalidSourceConfig", err)
	}

	if err := svc.Delete(ctx, uuid.NewString()); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("Delete unknown id err = %v, want ErrNotFound", err)
	}

	unused := db.SeedSource(t, agentID, 1024)
	if err := svc.Delete(ctx, unused.ID); err != nil {
		t.Fatalf("Delete unused source: %v", err)
	}
	if _, err := svc.GetByID(ctx, unused.ID); !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("GetByID after Delete err = %v, want ErrNotFound", err)
	}

	inUse := db.SeedSource(t, agentID, 1024)
	if _, err := db.Repositories().UploadSessions.InitUpload(ctx, ingestion.InitUploadRequest{
		AgentID:               agentID,
		SourceID:              inUse.ID,
		RelativePath:          "file.txt",
		ObservationGeneration: 1,
		ExpectedSize:          5,
		ExpectedSHA256:        make([]byte, 32),
		SourceMtimeNS:         1,
		SourceCtimeNS:         1,
	}, time.Now().UTC(), time.Hour); err != nil {
		t.Fatalf("InitUpload: %v", err)
	}

	if err := svc.Delete(ctx, inUse.ID); !errors.Is(err, agent.ErrSourceInUse) {
		t.Fatalf("Delete in-use source err = %v, want ErrSourceInUse", err)
	}
}

func TestCreateSourceCreatesConfigRevision(t *testing.T) {
	svc, agentConfigSvc, _, _, agentID := newTestSourceService(t)

	// Create a source and verify the service.
	got, err := svc.Create(context.Background(), agent.CreateSourceParams{
		Name:            "test",
		AgentID:         agentID,
		RootPathLabel:   "/test",
		ScanIntervalSec: 40,
		MaxFileBytes:    100000,
	})
	if err != nil {
		t.Fatal(err)
	}

	result, err := agentConfigSvc.GetConfig(context.Background(), agentID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if result.NotModified {
		t.Fatal("unexpected not_modified")
	}

	if len(result.Config.Sources) != 1 {
		t.Fatalf("expected 1 source, got %d", len(result.Config.Sources))
	}

	if result.Config.Sources[0].Name != "test" {
		t.Fatalf("expected name 'test', got %q", result.Config.Sources[0].Name)
	}

	config, err := svc.GetByID(context.Background(), got.ID)
	if err != nil {
		t.Fatal(err)
	}
	if config.Name != "test" {
		t.Fatalf("expected name 'test', got %q", config.Name)
	}
}

func TestCreatesMultipleSourcesAndConfigRevision(t *testing.T) {
	svc, agentConfigSvc, _, _, agentID := newTestSourceService(t)
	ctx := context.Background()

	// Create a source
	_, err := svc.Create(ctx, agent.CreateSourceParams{
		Name:            "test",
		AgentID:         agentID,
		RootPathLabel:   "/test",
		ScanIntervalSec: 40,
		MaxFileBytes:    100000,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Check Config
	result, err := agentConfigSvc.GetConfig(context.Background(), agentID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if result.NotModified {
		t.Fatal("unexpected not_modified")
	}

	if len(result.Config.Sources) != 1 {
		t.Fatalf("expected 1 source, got %d", len(result.Config.Sources))
	}

	if result.Config.Sources[0].Name != "test" {
		t.Fatalf("expected name 'test', got %q", result.Config.Sources[0].Name)
	}

	// Create another source
	_, err = svc.Create(ctx, agent.CreateSourceParams{
		Name:            "test2",
		AgentID:         agentID,
		RootPathLabel:   "/test2",
		ScanIntervalSec: 40,
		MaxFileBytes:    100000,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Check Config
	result, err = agentConfigSvc.GetConfig(context.Background(), agentID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if result.NotModified {
		t.Fatal("unexpected not_modified")
	}

	if len(result.Config.Sources) != 2 {
		t.Fatalf("expected 2 sources, got %d", len(result.Config.Sources))
	}

	if result.Config.Sources[0].Name != "test" {
		t.Fatalf("expected name 'test', got %q", result.Config.Sources[0].Name)
	}

	if result.Config.Sources[1].Name != "test2" {
		t.Fatalf("expected name 'test2', got %q", result.Config.Sources[1].Name)
	}

	// Delete the first one
	if err := svc.Delete(ctx, result.Config.Sources[0].ID); err != nil {
		t.Fatal(err)
	}

	// Check Config
	result, err = agentConfigSvc.GetConfig(context.Background(), agentID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if result.NotModified {
		t.Fatal("unexpected not_modified")
	}

	if len(result.Config.Sources) != 1 {
		t.Fatalf("expected 1 source, got %d", len(result.Config.Sources))
	}

	if result.Config.Sources[0].Name != "test2" {
		t.Fatalf("expected name 'test2', got %q", result.Config.Sources[0].Name)
	}
}


func TestUpdateSourceAndConfigRevision(t *testing.T) {
	svc, agentConfigSvc, _, _, agentID := newTestSourceService(t)
	ctx := context.Background()

	// Create a source
	_, err := svc.Create(ctx, agent.CreateSourceParams{
		Name:            "test",
		AgentID:         agentID,
		RootPathLabel:   "/test",
		ScanIntervalSec: 40,
		MaxFileBytes:    100000,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Check Config
	result, err := agentConfigSvc.GetCurrentConfig(context.Background(), agentID)
	if err != nil {
		t.Fatal(err)
	}
	if result.Revision != 1 {
		t.Fatalf("unexpected revision %d", result.Revision)
	}

	if len(result.Config.Sources) != 1 {
		t.Fatalf("expected 1 source, got %d", len(result.Config.Sources))
	}

	if result.Config.Sources[0].Name != "test" {
		t.Fatalf("expected name 'test', got %q", result.Config.Sources[0].Name)
	}

	// Update the source
	newName := "test-updated"
	newRoot := "/test-updated"
	newScanIntervalSec := int32(60)
	newMaxFileBytes := int64(100000)

	_, err = svc.Update(ctx, agent.UpdateSourceParams{
		ID:              result.Config.Sources[0].ID,
		Name:            &newName,
		RootPathLabel:   &newRoot,
		ScanIntervalSec: &newScanIntervalSec,
		MaxFileBytes:    &newMaxFileBytes,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Check Config
	result2, err := agentConfigSvc.GetConfig(ctx, agentID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if result2.NotModified {
		t.Fatal("unexpected not_modified")
	}

	if len(result2.Config.Sources) != 1 {
		t.Fatalf("expected 1 source, got %d", len(result2.Config.Sources))
	}

	if result2.Config.Sources[0].Name != "test-updated" {
		t.Fatalf("expected name 'test-updated', got %q", result2.Config.Sources[0].Name)
	}
}