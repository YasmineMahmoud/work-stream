// Package task defines the task lifecycle and handler contract.
package task

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"time"
)

type Task struct {
	ID          string          `json:"id"`
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	Status      Status          `json:"status"`
	Result      json.RawMessage `json:"result,omitempty"`
	Error       string          `json:"error,omitempty"`
	CreatedAt   time.Time       `json:"createdAt"`
	StartedAt   *time.Time      `json:"startedAt,omitempty"`
	CompletedAt *time.Time      `json:"completedAt,omitempty"`
}

func New(kind string, payload json.RawMessage) (Task, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return Task{}, err
	}
	// RFC 4122 version 4 UUID, generated without external dependencies.
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	s := hex.EncodeToString(b[:])
	return Task{ID: s[:8] + "-" + s[8:12] + "-" + s[12:16] + "-" + s[16:20] + "-" + s[20:],
		Type: kind, Payload: append(json.RawMessage(nil), payload...), Status: Pending, CreatedAt: time.Now().UTC()}, nil
}

// Clone prevents callers and handlers from modifying shared task memory.
func (t Task) Clone() Task {
	t.Payload = append(json.RawMessage(nil), t.Payload...)
	t.Result = append(json.RawMessage(nil), t.Result...)
	if t.StartedAt != nil {
		v := *t.StartedAt
		t.StartedAt = &v
	}
	if t.CompletedAt != nil {
		v := *t.CompletedAt
		t.CompletedAt = &v
	}
	return t
}
