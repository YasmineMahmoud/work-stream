package handlers

import (
	"context"
	"encoding/json"
	"errors"
)

type Failure struct{}

func (Failure) Execute(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, errors.New("intentional demonstration failure")
}
