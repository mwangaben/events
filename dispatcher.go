package events

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"sync"
)

// globalDispatcher holds the active dispatcher instance so that
// jobs pulled from the queue can access it to resolve listeners.
var globalDispatcher *Dispatcher

// SetGlobalDispatcher must be called in main() after creating the dispatcher.
func SetGlobalDispatcher(d *Dispatcher) {
	globalDispatcher = d
}

// Event is a marker interface. All your domain events must implement this.
type Event interface {
	Name() string
}

// Listener defines the contract for handling an event synchronously.
type Listener interface {
	Handle(ctx context.Context, event Event) error
}

// QueuableListener is an optional interface.
// If a listener implements this and returns true, the dispatcher will
// automatically push it to the background queue instead of running it immediately.
type QueuableListener interface {
	Listener
	ShouldQueue() bool
}

// Dispatcher manages event subscriptions and dispatching.
type Dispatcher struct {
	mu               sync.RWMutex
	listeners        map[string][]Listener // EventName -> Listeners
	eventRegistry    map[string]reflect.Type
	listenerRegistry map[string]reflect.Type
	logger           *slog.Logger

	// Queue integration (optional)
	queuePusher func(ctx context.Context, job any) error
}

// NewDispatcher creates a new event dispatcher.
func NewDispatcher(logger *slog.Logger) *Dispatcher {
	return &Dispatcher{
		listeners:        make(map[string][]Listener),
		eventRegistry:    make(map[string]reflect.Type),
		listenerRegistry: make(map[string]reflect.Type),
		logger:           logger,
	}
}

// RegisterEvent registers an Event struct for JSON serialization (needed for async queueing).
func (d *Dispatcher) RegisterEvent(e Event) {
	t := reflect.TypeOf(e)
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	d.eventRegistry[t.Name()] = t
}

// RegisterListener registers a Listener struct for JSON deserialization (needed for async queueing).
func (d *Dispatcher) RegisterListener(l Listener) {
	t := reflect.TypeOf(l)
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	d.listenerRegistry[t.Name()] = t
}

// Subscribe attaches a listener to a specific event.
func (d *Dispatcher) Subscribe(eventName string, listener Listener) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.listeners[eventName] = append(d.listeners[eventName], listener)
}

// SetQueuePusher injects the queue manager so the dispatcher can push async listeners.
func (d *Dispatcher) SetQueuePusher(pusher func(ctx context.Context, job any) error) {
	d.queuePusher = pusher
}

// Dispatch triggers all listeners for a given event.
func (d *Dispatcher) Dispatch(ctx context.Context, event Event) error {
	d.mu.RLock()
	listeners, ok := d.listeners[event.Name()]
	d.mu.RUnlock()

	if !ok {
		return nil // No listeners registered, silently succeed
	}

	for _, listener := range listeners {
		// Check if the listener should be queued
		if ql, isQueuable := listener.(QueuableListener); isQueuable && ql.ShouldQueue() {
			if d.queuePusher == nil {
				d.logger.Error("Listener requested queue, but no queue pusher is configured",
					"listener", reflect.TypeOf(listener).Name())
				continue
			}

			// Push to background queue!
			job := &QueuedListenerJob{
				ListenerType: reflect.TypeOf(listener).Elem().Name(),
				EventType:    reflect.TypeOf(event).Elem().Name(),
				EventPayload: event,
			}

			if err := d.queuePusher(ctx, job); err != nil {
				d.logger.Error("Failed to queue listener", "error", err)
			}
			continue
		}

		// Run synchronously
		d.logger.Info("Executing sync listener",
			"event", event.Name(),
			"listener", reflect.TypeOf(listener).Name())

		if err := listener.Handle(ctx, event); err != nil {
			d.logger.Error("Sync listener failed",
				"event", event.Name(),
				"listener", reflect.TypeOf(listener).Name(),
				"error", err)
			// Depending on your needs, you might want to return the error here
			// or continue to the next listener. We'll log and continue.
		}
	}

	return nil
}

// --- Queue Integration Job ---

// QueuedListenerJob is the payload that gets pushed to Redis/SQL.
type QueuedListenerJob struct {
	ListenerType string `json:"listener_type"`
	EventType    string `json:"event_type"`
	EventPayload any    `json:"event_payload"`

	// Injected at runtime by the worker (not serialized)
	dispatcher *Dispatcher `json:"-"`
}

// SetDispatcher is called by the worker after deserializing the job from JSON.
func (j *QueuedListenerJob) SetDispatcher(d *Dispatcher) {
	j.dispatcher = d
}

// Handle executes the listener when the background worker picks up the job.
func (j *QueuedListenerJob) Handle(ctx context.Context) error {
	// Inject the dispatcher from the global scope
	if globalDispatcher == nil {
		return fmt.Errorf("events: global dispatcher not initialized. Call events.SetGlobalDispatcher() in main.go")
	}
	j.dispatcher = globalDispatcher

	// 1. Resolve the Event struct from JSON
	eventType, ok := j.dispatcher.eventRegistry[j.EventType]
	if !ok {
		return fmt.Errorf("unregistered event type: %s", j.EventType)
	}
	eventInstance := reflect.New(eventType).Interface().(Event)

	// Re-marshal and unmarshal to safely cast the payload into the strict struct
	payloadBytes, _ := json.Marshal(j.EventPayload)
	if err := json.Unmarshal(payloadBytes, eventInstance); err != nil {
		return fmt.Errorf("failed to unmarshal event payload: %w", err)
	}

	// 2. Resolve the Listener struct
	listenerType, ok := j.dispatcher.listenerRegistry[j.ListenerType]
	if !ok {
		return fmt.Errorf("unregistered listener type: %s", j.ListenerType)
	}

	// Note: In a real app, you'd want a factory function here to inject dependencies
	// (like DB or Mailer) into the listener. For this example, we instantiate it directly.
	listenerInstance := reflect.New(listenerType).Interface().(Listener)

	// 3. Execute!
	j.dispatcher.logger.Info("Executing async listener from queue",
		"event", j.EventType,
		"listener", j.ListenerType)

	return listenerInstance.Handle(ctx, eventInstance)
}

// Required methods to satisfy the queue.Job interface from our previous package
func (j *QueuedListenerJob) MaxTries() int { return 3 }
