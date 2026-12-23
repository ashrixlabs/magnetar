package heartbeat

// import (
// 	"context"
// 	"errors"
// 	"testing"
// 	"time"

// 	"github.com/ashrixlabs/magnetar/internal/edge/transport"
// )

// type fakeManagementClient struct {
// 	reply transport.HeartbeatReply
// 	err   error

// 	calls    int
// 	revisions []int64
// }

// func (f *fakeManagementClient) Heartbeat(
// 	_ context.Context,
// 	revision int64,
// ) (transport.HeartbeatReply, error) {
// 	f.calls++
// 	f.revisions = append(f.revisions, revision)
// 	return f.reply, f.err
// }

// type fakeRevisionStore struct {
// 	revision int64
// 	err      error
// }

// func (f *fakeRevisionStore) GetConfigRevision(
// 	context.Context,
// ) (int64, error) {
// 	return f.revision, f.err
// }

// type fakeConfigSyncer struct {
// 	applied bool
// 	err     error

// 	calls    int
// 	revisions []int64
// }

// func (f *fakeConfigSyncer) Sync(
// 	_ context.Context,
// 	expectedRevision int64,
// ) (bool, error) {
// 	f.calls++
// 	f.revisions = append(f.revisions, expectedRevision)
// 	return f.applied, f.err
// }

// type fakeRuntimeReloader struct {
// 	calls int
// 	err   error
// }

// func (f *fakeRuntimeReloader) Reload(context.Context) error {
// 	f.calls++
// 	return f.err
// }

// func newTestHeartbeat(
// 	client *fakeManagementClient,
// 	store *fakeRevisionStore,
// 	syncer *fakeConfigSyncer,
// 	runtime *fakeRuntimeReloader,
// ) *Heartbeat {
// 	return &Heartbeat{
// 		client:  client,
// 		store:   store,
// 		syncer:  syncer,
// 		runtime: runtime,
// 		cfg: Config{
// 			Interval:       time.Second,
// 			RPCTimeout:     time.Second,
// 			InitialBackoff: time.Second,
// 			MaxBackoff:     time.Minute,
// 		},
// 	}
// }

// func TestSend_ConfigurationAlreadyCurrent(t *testing.T) {
// 	client := &fakeManagementClient{
// 		reply: transport.HeartbeatReply{
// 			LatestConfigRevision: 5,
// 		},
// 	}
// 	store := &fakeRevisionStore{revision: 5}
// 	syncer := &fakeConfigSyncer{}
// 	runtime := &fakeRuntimeReloader{}

// 	h := newTestHeartbeat(client, store, syncer, runtime)

// 	if err := h.send(context.Background()); err != nil {
// 		t.Fatalf("send returned error: %v", err)
// 	}

// 	if client.calls != 1 {
// 		t.Fatalf("expected 1 heartbeat call, got %d", client.calls)
// 	}

// 	if syncer.calls != 0 {
// 		t.Fatalf("expected no config sync, got %d", syncer.calls)
// 	}

// 	if runtime.calls != 1 {
// 		t.Fatalf("expected runtime reload check, got %d", runtime.calls)
// 	}

// 	if client.revisions[0] != 5 {
// 		t.Fatalf("expected heartbeat revision 5, got %d", client.revisions[0])
// 	}
// }

// func TestSend_SynchronizesNewConfiguration(t *testing.T) {
// 	client := &fakeManagementClient{
// 		reply: transport.HeartbeatReply{
// 			LatestConfigRevision: 6,
// 		},
// 	}
// 	store := &fakeRevisionStore{revision: 5}
// 	syncer := &fakeConfigSyncer{applied: true}
// 	runtime := &fakeRuntimeReloader{}

// 	h := newTestHeartbeat(client, store, syncer, runtime)

// 	if err := h.send(context.Background()); err != nil {
// 		t.Fatalf("send returned error: %v", err)
// 	}

// 	if syncer.calls != 1 {
// 		t.Fatalf("expected 1 sync call, got %d", syncer.calls)
// 	}

// 	if syncer.revisions[0] != 6 {
// 		t.Fatalf("expected sync revision 6, got %d", syncer.revisions[0])
// 	}

// 	if runtime.calls != 1 {
// 		t.Fatalf("expected 1 runtime reload, got %d", runtime.calls)
// 	}
// }

// func TestSend_SyncFailureDoesNotReload(t *testing.T) {
// 	client := &fakeManagementClient{
// 		reply: transport.HeartbeatReply{
// 			LatestConfigRevision: 6,
// 		},
// 	}
// 	store := &fakeRevisionStore{revision: 5}
// 	syncer := &fakeConfigSyncer{
// 		err: errors.New("server unavailable"),
// 	}
// 	runtime := &fakeRuntimeReloader{}

// 	h := newTestHeartbeat(client, store, syncer, runtime)

// 	err := h.send(context.Background())
// 	if err == nil {
// 		t.Fatal("expected sync error")
// 	}

// 	if runtime.calls != 0 {
// 		t.Fatalf("runtime must not reload after failed sync, got %d calls", runtime.calls)
// 	}
// }

// func TestSend_RuntimeReloadFailureIsReturned(t *testing.T) {
// 	client := &fakeManagementClient{
// 		reply: transport.HeartbeatReply{
// 			LatestConfigRevision: 5,
// 		},
// 	}
// 	store := &fakeRevisionStore{revision: 5}
// 	syncer := &fakeConfigSyncer{}
// 	runtime := &fakeRuntimeReloader{
// 		err: errors.New("runtime reload failed"),
// 	}

// 	h := newTestHeartbeat(client, store, syncer, runtime)

// 	err := h.send(context.Background())
// 	if err == nil {
// 		t.Fatal("expected runtime reload error")
// 	}

// 	if runtime.calls != 1 {
// 		t.Fatalf("expected 1 runtime reload, got %d", runtime.calls)
// 	}
// }

// func TestSend_HeartbeatFailureStopsCycle(t *testing.T) {
// 	client := &fakeManagementClient{
// 		err: errors.New("connection refused"),
// 	}
// 	store := &fakeRevisionStore{revision: 5}
// 	syncer := &fakeConfigSyncer{}
// 	runtime := &fakeRuntimeReloader{}

// 	h := newTestHeartbeat(client, store, syncer, runtime)

// 	err := h.send(context.Background())
// 	if err == nil {
// 		t.Fatal("expected heartbeat error")
// 	}

// 	if syncer.calls != 0 {
// 		t.Fatalf("sync should not run, got %d calls", syncer.calls)
// 	}

// 	if runtime.calls != 0 {
// 		t.Fatalf("runtime reload should not run, got %d calls", runtime.calls)
// 	}
// }

// func TestSend_RejectsServerRevisionBehindLocal(t *testing.T) {
// 	client := &fakeManagementClient{
// 		reply: transport.HeartbeatReply{
// 			LatestConfigRevision: 4,
// 		},
// 	}
// 	store := &fakeRevisionStore{revision: 5}
// 	syncer := &fakeConfigSyncer{}
// 	runtime := &fakeRuntimeReloader{}

// 	h := newTestHeartbeat(client, store, syncer, runtime)

// 	err := h.send(context.Background())
// 	if err == nil {
// 		t.Fatal("expected stale server revision error")
// 	}

// 	if syncer.calls != 0 {
// 		t.Fatalf("sync should not run, got %d calls", syncer.calls)
// 	}

// 	if runtime.calls != 0 {
// 		t.Fatalf("runtime reload should not run, got %d calls", runtime.calls)
// 	}
// }

// func TestSend_StoreFailureStopsCycle(t *testing.T) {
// 	client := &fakeManagementClient{}
// 	store := &fakeRevisionStore{
// 		err: errors.New("database unavailable"),
// 	}
// 	syncer := &fakeConfigSyncer{}
// 	runtime := &fakeRuntimeReloader{}

// 	h := newTestHeartbeat(client, store, syncer, runtime)

// 	err := h.send(context.Background())
// 	if err == nil {
// 		t.Fatal("expected store error")
// 	}

// 	if client.calls != 0 {
// 		t.Fatalf("heartbeat should not run, got %d calls", client.calls)
// 	}
// }
