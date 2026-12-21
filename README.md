# 📡 Go Events

A lightweight, expressive, and strictly-typed Event and Listener (Observer/Pub-Sub) system for Go, heavily inspired by Laravel's Event API.

Instead of tightly coupling your core business logic to side effects (like sending emails, updating analytics, or calling external APIs), `events` allows you to dispatch domain events and let multiple listeners react to them independently. Listeners can run **synchronously** in the current request, or be automatically pushed to a **background queue** for asynchronous processing.

## ✨ Features

- **Laravel-Style API:** Clean `Subscribe()` and `Dispatch()` methods.
- **Sync & Async Execution:** Implement `ShouldQueue() bool` on any listener to automatically push it to your Redis/SQL background queue.
- **Strictly Typed:** Uses Go's type system to ensure the correct Event struct is passed to the correct Listener, catching bugs at compile time.
- **Reflection Registry:** Safely serializes and deserializes Event payloads to JSON for background queue processing.
- **Error Isolation:** If one listener fails, the dispatcher logs the error and continues executing the remaining listeners.
- **Context-Aware:** Every listener receives a `context.Context` for timeouts, cancellations, and database transactions.

## 📦 Installation

```bash
go get github.com/mwangaben/events
```

*Note: To use asynchronous queued listeners, you will also need the companion `queue` package.*

## 🚀 Quick Start

### 1. Define an Event
Create a struct that implements the `Event` interface (just a `Name()` method).

```go
package events

type UserRegistered struct {
    UserID int    `json:"user_id"`
    Email  string `json:"email"`
}

func (e *UserRegistered) Name() string { 
    return "user.registered" 
}
```

### 2. Define Listeners
Create structs that implement the `Listener` interface.

**Synchronous Listener (Runs immediately):**
```go
type SendWelcomeEmail struct{}

func (l *SendWelcomeEmail) Handle(ctx context.Context, event events.Event) error {
    e := event.(*UserRegistered) // Type-assert to your specific struct
    fmt.Printf("Sending welcome email to %s...\n", e.Email)
    return nil
}
```

**Asynchronous Listener (Pushed to Queue):**
```go
type AddToNewsletter struct{}

func (l *AddToNewsletter) Handle(ctx context.Context, event events.Event) error {
    e := event.(*UserRegistered)
    fmt.Printf("Adding user %d to Mailchimp...\n", e.UserID)
    return nil
}

// This magic method tells the Dispatcher to push this to the background queue!
func (l *AddToNewsletter) ShouldQueue() bool { 
    return true 
}
```

### 3. Wire it up in `main.go`

```go
package main

import (
    "context"
    "log/slog"
    "os"

    "github.com/mwangaben/events"
    "github.com/mwangaben/queue" // Your background queue package
)

func main() {
    logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
    
    // 1. Initialize Dispatcher
    dispatcher := events.NewDispatcher(logger)

    // 2. CRITICAL: Set the global dispatcher so queued jobs can access it
    events.SetGlobalDispatcher(dispatcher)

    // 3. CRITICAL: Register the wrapper job with the Queue package
    queue.Register(&events.QueuedListenerJob{})

    // 4. Register domain types for JSON serialization
    dispatcher.RegisterEvent(&UserRegistered{})
    dispatcher.RegisterListener(&SendWelcomeEmail{})
    dispatcher.RegisterListener(&AddToNewsletter{})

    // 5. Subscribe Listeners to Events
    dispatcher.Subscribe("user.registered", &SendWelcomeEmail{})
    dispatcher.Subscribe("user.registered", &AddToNewsletter{})

    // 6. Hook up the Queue 
    queueDriver := queue.NewMemoryDriver() // Or Redis/SQL in production
    queueManager := queue.NewManager(queueDriver)
    
    // Tell the dispatcher how to push async jobs to the queue
    dispatcher.SetQueuePusher(func(ctx context.Context, job any) error {
        return queueManager.Dispatch(job.(queue.Job)).Push()
    })

    // 7. Start the background worker
    ctx, cancel := context.WithCancel(context.Background())
    defer cancel()
    go queue.NewWorker(queueManager, "default", logger).Run(ctx)

    // ==========================================
    // TRIGGER THE EVENT!
    // ==========================================
    
    // When this runs:
    // 1. SendWelcomeEmail executes immediately in this goroutine.
    // 2. AddToNewsletter is serialized to JSON and pushed to the queue.
    dispatcher.Dispatch(context.Background(), &UserRegistered{
        UserID: 42,
        Email:  "john@example.com",
    })
}
```

## 🧰 API Reference

### The Dispatcher

| Method | Description |
| :--- | :--- |
| `NewDispatcher(logger)` | Creates a new event dispatcher instance. |
| `SetGlobalDispatcher(d)` | Registers the dispatcher globally so background queue workers can resolve listeners. |
| `RegisterEvent(e)` | Registers an Event struct for JSON serialization (required for async queueing). |
| `RegisterListener(l)` | Registers a Listener struct for JSON deserialization (required for async queueing). |
| `Subscribe(name, listener)` | Attaches a listener to a specific event name. |
| `Dispatch(ctx, event)` | Triggers all listeners for the given event. |
| `SetQueuePusher(func)` | Injects the queue manager so the dispatcher can push async listeners. |

### Interfaces

Your structs must implement these interfaces to participate in the event system:

```go
// Event is a marker interface. All your domain events must implement this.
type Event interface {
    Name() string
}

// Listener defines the contract for handling an event.
type Listener interface {
    Handle(ctx context.Context, event Event) error
}

// QueuableListener is optional. If implemented and returns true, 
// the dispatcher will push the listener to the background queue.
type QueuableListener interface {
    Listener
    ShouldQueue() bool
}
```

## 🔄 How Async Queueing Works

When you dispatch an event, the Dispatcher checks if any subscribed listeners implement `ShouldQueue() bool`.

1. **Sync Listeners:** Executed immediately in the current goroutine.
2. **Async Listeners:** The Dispatcher wraps the listener and the event payload into a `QueuedListenerJob` struct, serializes it to JSON, and pushes it to your configured Queue driver (Memory, Redis, or SQL).
3. **Background Worker:** The queue worker pulls the JSON payload, uses the **Reflection Registry** to reconstruct the exact Go structs, and executes the `Handle()` method in the background.

This perfectly mirrors Laravel's `ShouldQueue` contract, allowing you to decide on a per-listener basis whether it should block the HTTP request or run asynchronously.

## 🛡️ Error Handling

The Dispatcher is designed to be resilient. If a synchronous listener throws an error (e.g., a database connection failure), the Dispatcher logs the error via `slog` and **continues** to execute the next listener in the chain. One broken side-effect will not crash your entire event dispatch.

```go
// Listener 1 fails -> Logged, but execution continues
// Listener 2 succeeds -> Executes normally
dispatcher.Dispatch(ctx, myEvent) 
```

## 🧪 Testing

Because the package relies on interfaces, testing your event logic is trivial. You don't need a running queue or database; just mock the `QueuePusher` function.

```go
func TestAsyncQueueing(t *testing.T) {
    d := events.NewDispatcher(slog.Default())
    
    asyncListener := &AddToNewsletter{}
    d.Subscribe("user.registered", asyncListener)

    // Mock the queue pusher to capture pushed jobs
    var pushedJobs []any
    d.SetQueuePusher(func(ctx context.Context, job any) error {
        pushedJobs = append(pushedJobs, job)
        return nil
    })

    d.Dispatch(context.Background(), &UserRegistered{UserID: 101})

    // Verify the listener was NOT executed synchronously
    // Verify the job WAS pushed to the queue
    if len(pushedJobs) != 1 {
        t.Fatalf("expected 1 job pushed to queue, got %d", len(pushedJobs))
    }
}
```

## 📄 License

MIT License. Feel free to use, modify, and distribute in your personal and commercial projects.