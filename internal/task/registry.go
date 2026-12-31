package task

import (
	"errors"
	"strings"
	"sync"
)

var ErrUnknownHandler = errors.New("unknown task type")
var ErrDuplicateHandler = errors.New("handler already registered")

type Registry struct {
	mu       sync.RWMutex
	handlers map[string]Handler
}

func NewRegistry() *Registry { return &Registry{handlers: make(map[string]Handler)} }

func (r *Registry) Register(kind string, handler Handler) error {
	if strings.TrimSpace(kind) == "" || handler == nil {
		return errors.New("task type and handler are required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.handlers[kind]; exists {
		return ErrDuplicateHandler
	}
	r.handlers[kind] = handler
	return nil
}

func (r *Registry) Get(kind string) (Handler, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	h, ok := r.handlers[kind]
	return h, ok
}
