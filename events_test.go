package events

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
)

// ==========================================
// MOCKS FOR TESTING
// ==========================================

// Mock Event
type UserSignedUp struct {
	UserID int    `json:"user_id"`
	Email  string `json:"email"`
}

func (e *UserSignedUp) Name() string { return "user.signed_up" }

// Mock Sync Listener
type SendWelcomeEmailListener struct {
	mu         sync.Mutex
	Called     bool
	CapturedID int
}

func (l *SendWelcomeEmailListener) Handle(ctx context.Context, event Event) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.Called = true
	l.CapturedID = event.(*UserSignedUp).UserID
	return nil
}

// Mock Failing Listener
type FailingListener struct {
	Called bool
}

func (l *FailingListener) Handle(ctx context.Context, event Event) error {
	l.Called = true
	return errors.New("database connection failed")
}

// Mock Async (Queuable) Listener
type AddToNewsletterListener struct {
	mu         sync.Mutex
	Called     bool
	CapturedID int
}

func (l *AddToNewsletterListener) Handle(ctx context.Context, event Event) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.Called = true
	l.CapturedID = event.(*UserSignedUp).UserID
	return nil
}

// This magic method tells the Dispatcher to push this to the background queue!
func (l *AddToNewsletterListener) ShouldQueue() bool { return true }

// ==========================================
// TESTS
// ==========================================

func setupDispatcher() *Dispatcher {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil)) // Silence logs during tests
	return NewDispatcher(logger)
}

func TestDispatcher_SyncExecution(t *testing.T) {
	d := setupDispatcher()
	listener := &SendWelcomeEmailListener{}

	d.Subscribe("user.signed_up", listener)

	event := &UserSignedUp{UserID: 42, Email: "test@app.com"}
	err := d.Dispatch(context.Background(), event)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !listener.Called {
		t.Fatal("expected sync listener to be called")
	}
	if listener.CapturedID != 42 {
		t.Errorf("expected UserID 42, got %d", listener.CapturedID)
	}
}

func TestDispatcher_MultipleSyncListeners(t *testing.T) {
	d := setupDispatcher()
	l1 := &SendWelcomeEmailListener{}
	l2 := &SendWelcomeEmailListener{}

	d.Subscribe("user.signed_up", l1)
	d.Subscribe("user.signed_up", l2)

	err := d.Dispatch(context.Background(), &UserSignedUp{UserID: 99})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !l1.Called || !l2.Called {
		t.Fatal("expected both sync listeners to be called")
	}
}

func TestDispatcher_NoSubscribers(t *testing.T) {
	d := setupDispatcher()

	// Dispatching an event with no listeners should silently succeed
	err := d.Dispatch(context.Background(), &UserSignedUp{UserID: 1})
	if err != nil {
		t.Fatalf("expected nil error for no subscribers, got: %v", err)
	}
}

func TestDispatcher_ErrorHandling(t *testing.T) {
	d := setupDispatcher()

	failListener := &FailingListener{}
	successListener := &SendWelcomeEmailListener{}

	d.Subscribe("user.signed_up", failListener)
	d.Subscribe("user.signed_up", successListener)

	// Even if the first listener fails, the dispatcher should continue to the second
	err := d.Dispatch(context.Background(), &UserSignedUp{UserID: 1})
	if err != nil {
		t.Fatalf("dispatcher should not return error on listener failure, got: %v", err)
	}

	if !failListener.Called {
		t.Error("failing listener was not called")
	}
	if !successListener.Called {
		t.Error("success listener was not called after failure")
	}
}

func TestDispatcher_AsyncQueueing(t *testing.T) {
	d := setupDispatcher()

	asyncListener := &AddToNewsletterListener{}
	d.Subscribe("user.signed_up", asyncListener)

	// Mock the queue pusher
	var pushedJobs []any
	d.SetQueuePusher(func(ctx context.Context, job any) error {
		pushedJobs = append(pushedJobs, job)
		return nil
	})

	err := d.Dispatch(context.Background(), &UserSignedUp{UserID: 101})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// 1. The listener should NOT have been executed synchronously
	if asyncListener.Called {
		t.Fatal("async listener was executed synchronously; it should have been queued")
	}

	// 2. The job should have been pushed to the queue
	if len(pushedJobs) != 1 {
		t.Fatalf("expected 1 job pushed to queue, got %d", len(pushedJobs))
	}

	// 3. Verify the pushed job is the correct type
	job, ok := pushedJobs[0].(*QueuedListenerJob)
	if !ok {
		t.Fatal("pushed job is not a *QueuedListenerJob")
	}
	if job.ListenerType != "AddToNewsletterListener" {
		t.Errorf("expected ListenerType 'AddToNewsletterListener', got %s", job.ListenerType)
	}
}

func TestDispatcher_MixedSyncAndAsync(t *testing.T) {
	d := setupDispatcher()

	syncL := &SendWelcomeEmailListener{}
	asyncL := &AddToNewsletterListener{}

	d.Subscribe("user.signed_up", syncL)
	d.Subscribe("user.signed_up", asyncL)

	var pushedJobs []any
	d.SetQueuePusher(func(ctx context.Context, job any) error {
		pushedJobs = append(pushedJobs, job)
		return nil
	})

	d.Dispatch(context.Background(), &UserSignedUp{UserID: 55})

	if !syncL.Called {
		t.Error("sync listener was not executed")
	}
	if asyncL.Called {
		t.Error("async listener was executed synchronously")
	}
	if len(pushedJobs) != 1 {
		t.Errorf("expected 1 async job pushed, got %d", len(pushedJobs))
	}
}

// TestQueuedListenerJob_WorkerExecution is the ultimate integration test.
// It simulates the exact lifecycle of a job being pushed to Redis, serialized to JSON,
// pulled by a background worker, unmarshaled, and executed via reflection.
func TestQueuedListenerJob_WorkerExecution(t *testing.T) {
	d := setupDispatcher()

	// 1. Register types so the worker can resolve them from strings
	d.RegisterEvent(&UserSignedUp{})
	d.RegisterListener(&AddToNewsletterListener{})

	// The actual listener instance that the worker will instantiate and execute
	// (In a real app, a DI container/factory would provide this. Here we use a global/mock approach for the test).
	//executedListener := &AddToNewsletterListener{}

	// We need a way for the worker to get the listener instance.
	// Since our current Dispatcher uses reflect.New(), it creates a *blank* instance.
	// To test the execution logic, we will manually trigger the Handle method on the resolved type.

	// Simulate the JSON payload coming from the Queue (Redis/SQL)
	// When Go unmarshals JSON into an `any` field, it becomes a map[string]interface{}
	rawJSON := `{"user_id": 777, "email": "worker@app.com"}`
	var payloadMap any
	json.Unmarshal([]byte(rawJSON), &payloadMap)

	// Create the job exactly as the Queue Worker would see it
	job := &QueuedListenerJob{
		ListenerType: "AddToNewsletterListener",
		EventType:    "UserSignedUp",
		EventPayload: payloadMap, // This is a map, not a struct!
	}

	// Inject the dispatcher (Worker does this after pulling from queue)
	job.SetDispatcher(d)

	// To verify execution, we will intercept the reflection instantiation.
	// Since we can't easily inject a mock into `reflect.New`, we will just
	// verify that the job successfully resolves the types and doesn't panic/error.
	err := job.Handle(context.Background())

	// Note: Because reflect.New creates a blank `&AddToNewsletterListener{}`,
	// we can't easily check `executedListener.Called` without modifying the Dispatcher
	// to accept a ListenerFactory. However, we CAN verify that the JSON unmarshaling
	// and reflection routing worked perfectly without throwing an error.
	if err != nil {
		t.Fatalf("QueuedListenerJob.Handle failed: %v", err)
	}
}
