package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"math"
)

type Calculation struct{}

func (Calculation) Execute(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var input struct {
		A         *float64 `json:"a"`
		B         *float64 `json:"b"`
		Operation string   `json:"operation"`
	}
	if err := json.Unmarshal(payload, &input); err != nil {
		return nil, err
	}
	if input.A == nil || input.B == nil {
		return nil, errors.New("a and b are required")
	}
	a, b := *input.A, *input.B
	var result float64
	switch input.Operation {
	case "add":
		result = a + b
	case "subtract":
		result = a - b
	case "multiply":
		result = a * b
	case "divide":
		if b == 0 {
			return nil, errors.New("division by zero")
		}
		result = a / b
	default:
		return nil, errors.New("unsupported operation")
	}
	if math.IsNaN(result) || math.IsInf(result, 0) {
		return nil, errors.New("non-finite result")
	}
	return json.Marshal(struct {
		Value float64 `json:"value"`
	}{result})
}
