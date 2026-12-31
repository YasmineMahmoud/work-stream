package queue

import "errors"

var (
	ErrFull   = errors.New("task queue is full")
	ErrClosed = errors.New("task queue is closed")
)

// Queue communicates pending task IDs to competing consumers.
type Queue interface {
	Push(id string) error
	Jobs() <-chan string
	Close()
}
