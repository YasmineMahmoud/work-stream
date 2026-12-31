package task

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"
)

var (
	ErrNotFound      = errors.New("task not found")
	ErrNotRunning    = errors.New("task is not running")
	ErrDuplicateTask = errors.New("duplicate task ID")
)

type record struct {
	task   Task
	done   chan struct{}
	ctx    context.Context
	cancel context.CancelFunc
}

// Store owns task records and serializes lifecycle transitions.
type Store struct {
	mu      sync.RWMutex
	records map[string]*record
}

func NewStore() *Store { return &Store{records: make(map[string]*record)} }

func (s *Store) Add(t Task) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.records[t.ID]; exists {
		return ErrDuplicateTask
	}
	s.records[t.ID] = &record{task: t.Clone(), done: make(chan struct{})}
	return nil
}

// RemovePending rolls back a rejected submission.
func (s *Store) RemovePending(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.records[id]; ok && r.task.Status == Pending {
		delete(s.records, id)
		close(r.done)
	}
}

func (s *Store) Get(id string) (Task, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.records[id]
	if !ok {
		return Task{}, ErrNotFound
	}
	return r.task.Clone(), nil
}

func (s *Store) Wait(ctx context.Context, id string) (Task, error) {
	s.mu.RLock()
	r, ok := s.records[id]
	if !ok {
		s.mu.RUnlock()
		return Task{}, ErrNotFound
	}
	done := r.done
	s.mu.RUnlock()
	select {
	case <-done:
		return s.Get(id)
	case <-ctx.Done():
		return Task{}, ctx.Err()
	}
}

// Start is the only transition from pending to running. No task is started
// after forced shutdown: already-pending tasks are marked cancelled instead.
func (s *Store) Start(parent context.Context, id string) (Task, context.Context, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[id]
	if !ok || r.task.Status != Pending {
		return Task{}, nil, false
	}
	if parent.Err() != nil {
		s.finishLocked(r, Cancelled, nil, parent.Err().Error())
		return Task{}, nil, false
	}
	ctx, cancel := context.WithCancel(parent)
	r.ctx, r.cancel = ctx, cancel
	now := time.Now().UTC()
	r.task.StartedAt = &now
	r.task.Status = Running
	return r.task.Clone(), ctx, true
}

// CancelRunning signals cancellation. The task remains RUNNING until its
// handler returns; a handler which ignores ctx cannot be forcibly stopped.
func (s *Store) CancelRunning(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[id]
	if !ok {
		return ErrNotFound
	}
	if r.task.Status != Running {
		return ErrNotRunning
	}
	r.cancel()
	return nil
}

// Finish makes a running task terminal exactly once. Cancellation wins over
// a result/error if observed before this transition.
func (s *Store) Finish(id string, result json.RawMessage, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[id]
	if !ok || r.task.Status != Running {
		return
	}
	switch {
	case r.ctx.Err() != nil:
		s.finishLocked(r, Cancelled, nil, r.ctx.Err().Error())
	case err != nil:
		s.finishLocked(r, Failed, nil, err.Error())
	case len(result) != 0 && !json.Valid(result):
		s.finishLocked(r, Failed, nil, "handler returned invalid JSON")
	default:
		s.finishLocked(r, Completed, result, "")
	}
	r.cancel()
	r.cancel, r.ctx = nil, nil
}

// CancelPending is reserved for forced engine shutdown (not a public
// per-task cancellation operation).
func (s *Store) CancelPending(reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.records {
		if r.task.Status == Pending {
			s.finishLocked(r, Cancelled, nil, reason)
		}
	}
}

func (s *Store) finishLocked(r *record, status Status, result json.RawMessage, message string) {
	now := time.Now().UTC()
	r.task.Status, r.task.CompletedAt = status, &now
	r.task.Result = append(json.RawMessage(nil), result...)
	r.task.Error = message
	close(r.done)
}
