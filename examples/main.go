package main

import (
	"context"
	"fmt"
	"github.com/mwangaben/events" // Update if your module name is different
	"github.com/mwangaben/queue"
	"log/slog"
	"os"
	"time"
)

// ==========================================
// 1. THE EVENT
// ==========================================
type UserRegistered struct {
	UserID int    `json:"user_id"`
	Email  string `json:"email"`
}

func (e *UserRegistered) Name() string { return "user.registered" }

// ==========================================
// 2. SYNC LISTENER (Runs immediately)
// ==========================================
type SendWelcomeEmail struct{}

func (l *SendWelcomeEmail) Handle(ctx context.Context, event events.Event) error {
	e := event.(*UserRegistered)
	fmt.Printf("✉️ [SYNC] Sending welcome email to %s...\n", e.Email)
	return nil
}

// ==========================================
// 3. ASYNC LISTENER (Pushed to Queue)
// ==========================================
type AddToNewsletter struct{}

func (l *AddToNewsletter) Handle(ctx context.Context, event events.Event) error {
	e := event.(*UserRegistered)
	fmt.Printf("📰 [ASYNC] Adding user %d to Mailchimp newsletter...\n", e.UserID)
	return nil
}

func (l *AddToNewsletter) ShouldQueue() bool { return true }

// ==========================================
// MAIN FUNCTION
// ==========================================
func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	// 1. Initialize Dispatcher
	dispatcher := events.NewDispatcher(logger)

	// 2. CRITICAL: Set the global dispatcher so queued jobs can access it
	events.SetGlobalDispatcher(dispatcher)

	// 3. CRITICAL: Register the wrapper job with the Queue package!
	// This tells the queue worker how to deserialize the JSON back into this struct.
	queue.Register(&events.QueuedListenerJob{})

	// 4. Register domain types for JSON serialization
	dispatcher.RegisterEvent(&UserRegistered{})
	dispatcher.RegisterListener(&SendWelcomeEmail{})
	dispatcher.RegisterListener(&AddToNewsletter{})

	// 5. Subscribe Listeners to Events
	dispatcher.Subscribe("user.registered", &SendWelcomeEmail{})
	dispatcher.Subscribe("user.registered", &AddToNewsletter{})

	// 6. Hook up the Queue
	queueDriver := queue.NewMemoryDriver()
	queueManager := queue.NewManager(queueDriver)

	// Tell the dispatcher how to push jobs to the queue
	dispatcher.SetQueuePusher(func(ctx context.Context, job any) error {
		return queueManager.Dispatch(job.(queue.Job)).Push()
	})

	// 7. Start the background worker to process async listeners
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go queue.NewWorker(queueManager, "default", logger).Run(ctx)

	// ==========================================
	// TRIGGER THE EVENT!
	// ==========================================
	fmt.Println("🚀 User just registered! Dispatching event...")

	err := dispatcher.Dispatch(context.Background(), &UserRegistered{
		UserID: 42,
		Email:  "john@example.com",
	})

	if err != nil {
		logger.Error("Dispatch failed", "error", err)
	}

	// Wait for the async worker to process the queued listener
	time.Sleep(2 * time.Second)
	fmt.Println("✅ Finished.")
}
