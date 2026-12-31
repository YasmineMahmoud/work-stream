package queue

import "sync"

// Memory is a bounded FIFO queue backed by a buffered channel. The mutex
// protects the send/close boundary; Push never blocks while holding it.
type Memory struct {
	mu     sync.Mutex
	jobs   chan string
	closed bool
}

func NewMemory(capacity int) *Memory  { return &Memory{jobs: make(chan string, capacity)} }
func (q *Memory) Jobs() <-chan string { return q.jobs }

func (q *Memory) Push(id string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return ErrClosed
	}
	select {
	case q.jobs <- id:
		return nil
	default:
		return ErrFull
	}
}

func (q *Memory) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.closed {
		q.closed = true
		close(q.jobs)
	}
}
