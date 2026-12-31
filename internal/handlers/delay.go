package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

type Delay struct{}

func (Delay) Execute(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	var input struct {
		Milliseconds *int64 `json:"milliseconds"`
	}
	if err := json.Unmarshal(payload, &input); err != nil {
		return nil, err
	}
	if input.Milliseconds == nil || *input.Milliseconds < 0 || *input.Milliseconds > 60000 {
		return nil, errors.New("milliseconds must be between 0 and 60000")
	}
	timer := time.NewTimer(time.Duration(*input.Milliseconds) * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return json.Marshal(struct {
			Waited int64 `json:"waited_ms"`
		}{*input.Milliseconds})
	}
}
