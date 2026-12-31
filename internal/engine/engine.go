// Package engine orchestrates the queue, registry, storage and worker pool.
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"workstream/internal/queue"
	"workstream/internal/task"
	"workstream/internal/worker"
)

var ErrStopped = errors.New("engine is not accepting tasks")
var ErrInvalidPayload = errors.New("payload must be valid JSON")

type Config struct {
	Workers       int
	QueueCapacity int
}

func DefaultConfig() Config { return Config{Workers: 3, QueueCapacity: 100} }

type Engine struct {
	mu        sync.Mutex // serializes submission and the shutdown boundary
	accepting bool
	registry  *task.Registry
	store     *task.Store
	queue     queue.Queue
	pool      *worker.Pool
	root      context.Context
	cancel    context.CancelFunc
}

func New(cfg Config, registry *task.Registry) (*Engine, error) {
	if cfg.Workers < 1 || cfg.QueueCapacity < 1 {
		return nil, errors.New("workers and queue capacity must be positive")
	}
	if registry == nil {
		return nil, errors.New("handler registry is required")
	}
	root, cancel := context.WithCancel(context.Background())
	e := &Engine{accepting: true, registry: registry, store: task.NewStore(), queue: queue.NewMemory(cfg.QueueCapacity), root: root, cancel: cancel}
	e.pool = worker.Start(cfg.Workers, e.queue.Jobs(), e.execute)
	return e, nil
}

// Submit either accepts a task exactly once into the process-local queue or
// returns an error. It never waits for a worker or for queue space.
func (e *Engine) Submit(kind string, payload json.RawMessage) (task.Task, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.accepting {
		return task.Task{}, ErrStopped
	}
	if _, ok := e.registry.Get(kind); !ok {
		return task.Task{}, task.ErrUnknownHandler
	}
	if !json.Valid(payload) {
		return task.Task{}, ErrInvalidPayload
	}
	t, err := task.New(kind, payload)
	if err != nil {
		return task.Task{}, err
	}
	if err = e.store.Add(t); err != nil {
		return task.Task{}, err
	}
	if err = e.queue.Push(t.ID); err != nil {
		e.store.RemovePending(t.ID)
		return task.Task{}, err
	}
	return t.Clone(), nil
}
func (e *Engine) Get(id string) (task.Task, error) { return e.store.Get(id) }
func (e *Engine) Wait(ctx context.Context, id string) (task.Task, error) {
	return e.store.Wait(ctx, id)
}
func (e *Engine) Cancel(id string) error { return e.store.CancelRunning(id) }

func (e *Engine) execute(id string) {
	t, ctx, ok := e.store.Start(e.root, id)
	if !ok {
		return
	}
	h, exists := e.registry.Get(t.Type)
	if !exists {
		e.store.Finish(id, nil, task.ErrUnknownHandler)
		return
	}
	result, err := invoke(ctx, h, t.Payload)
	e.store.Finish(id, result, err)
}

// Recover handler panics within the worker goroutine so later tasks still run.
func invoke(ctx context.Context, h task.Handler, payload json.RawMessage) (result json.RawMessage, err error) {
	defer func() {
		if p := recover(); p != nil {
			result = nil
			err = fmt.Errorf("handler panic: %v", p)
		}
	}()
	return h.Execute(ctx, payload)
}

// Shutdown stops new submissions and drains accepted work. If ctx expires,
// it signals running handlers and marks pending tasks cancelled. It returns
// ctx.Err without pretending non-cooperative handlers have stopped.
func (e *Engine) Shutdown(ctx context.Context) error {
	e.mu.Lock()
	if e.accepting {
		e.accepting = false
		e.queue.Close()
	}
	e.mu.Unlock()
	select {
	case <-e.pool.Done():
		e.cancel()
		return nil
	case <-ctx.Done():
		select {
		case <-e.pool.Done():
			e.cancel()
			return nil
		default:
		}
		e.cancel()
		e.store.CancelPending(ctx.Err().Error())
		return ctx.Err()
	}
}

// Done lets callers observe actual worker termination after a timed-out shutdown.
func (e *Engine) Done() <-chan struct{} { return e.pool.Done() }
