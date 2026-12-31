package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func TestCalculation(t *testing.T) {
	got, err := (Calculation{}).Execute(context.Background(), json.RawMessage(`{"a":7,"b":6,"operation":"multiply"}`))
	if err != nil || string(got) != `{"value":42}` {
		t.Fatalf("%s %v", got, err)
	}
	if _, err = (Calculation{}).Execute(context.Background(), json.RawMessage(`{"a":7,"b":0,"operation":"divide"}`)); err == nil {
		t.Fatal("expected error")
	}
}
func TestDelay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := (Delay{}).Execute(ctx, json.RawMessage(`{"milliseconds":1000}`)); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
func TestFailure(t *testing.T) {
	if _, err := (Failure{}).Execute(context.Background(), json.RawMessage(`{}`)); err == nil {
		t.Fatal("expected failure")
	}
}
