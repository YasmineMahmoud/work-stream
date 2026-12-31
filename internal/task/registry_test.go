package task

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func TestRegistry(t *testing.T) {
	r := NewRegistry()
	f := HandlerFunc(func(context.Context, json.RawMessage) (json.RawMessage, error) { return nil, nil })
	if err := r.Register("test", f); err != nil {
		t.Fatal(err)
	}
	if err := r.Register("test", f); !errors.Is(err, ErrDuplicateHandler) {
		t.Fatal(err)
	}
	if h, ok := r.Get("test"); !ok || h == nil {
		t.Fatal("handler missing")
	}
	if _, ok := r.Get("missing"); ok {
		t.Fatal("unexpected handler")
	}
}
