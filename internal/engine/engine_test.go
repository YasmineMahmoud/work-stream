package engine

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"workstream/internal/queue"
	"workstream/internal/task"
)

var payload = json.RawMessage(`{}`)

func setup(t *testing.T, cfg Config, fn task.HandlerFunc) *Engine {
	t.Helper()
	r := task.NewRegistry()
	if err := r.Register("test", fn); err != nil {
		t.Fatal(err)
	}
	e, err := New(cfg, r)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := e.Shutdown(ctx); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	})
	return e
}
func submit(t *testing.T, e *Engine) task.Task {
	t.Helper()
	v, err := e.Submit("test", payload)
	if err != nil {
		t.Fatal(err)
	}
	return v
}
func wait(t *testing.T, e *Engine, id string) task.Task {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	v, err := e.Wait(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	return v
}
func receive(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out")
	}
}
func TestSuccessFailurePanicAndInvalidOutput(t *testing.T) {
	e := setup(t, Config{1, 10}, func(_ context.Context, p json.RawMessage) (json.RawMessage, error) {
		switch string(p) {
		case `"fail"`:
			return nil, errors.New("failure")
		case `"panic"`:
			panic("boom")
		case `"invalid"`:
			return json.RawMessage("oops"), nil
		default:
			return json.RawMessage(`{"ok":true}`), nil
		}
	})
	cases := []struct {
		p       string
		status  task.Status
		message string
	}{{`"fail"`, task.Failed, "failure"}, {`"panic"`, task.Failed, "panic"}, {`"invalid"`, task.Failed, "invalid JSON"}, {`{}`, task.Completed, ""}}
	for _, c := range cases {
		v, err := e.Submit("test", json.RawMessage(c.p))
		if err != nil {
			t.Fatal(err)
		}
		final := wait(t, e, v.ID)
		if final.Status != c.status || !strings.Contains(final.Error, c.message) || final.StartedAt == nil || final.CompletedAt == nil || final.CompletedAt.Before(*final.StartedAt) {
			t.Fatalf("unexpected task %+v", final)
		}
	}
}
func TestParallelWorkersAndQueueBackpressure(t *testing.T) {
	started := make(chan struct{}, 3)
	release := make(chan struct{})
	e := setup(t, Config{3, 1}, func(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
		started <- struct{}{}
		select {
		case <-release:
			return payload, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	var ids []string
	// Wait for each worker to start before submitting another task.
	for i := 0; i < 3; i++ {
		v := submit(t, e)
		ids = append(ids, v.ID)
		receive(t, started)
	}
	pending := submit(t, e)
	ids = append(ids, pending.ID)
	v, err := e.Get(pending.ID)
	if err != nil || v.Status != task.Pending {
		t.Fatalf("want pending: %+v %v", v, err)
	}
	if _, err = e.Submit("test", payload); !errors.Is(err, queue.ErrFull) {
		t.Fatalf("want full: %v", err)
	}
	if err = e.Cancel(pending.ID); !errors.Is(err, task.ErrNotRunning) {
		t.Fatalf("pending cancel: %v", err)
	}
	close(release)
	for _, id := range ids {
		if v := wait(t, e, id); v.Status != task.Completed {
			t.Fatal(v)
		}
	}
}
func TestCancellation(t *testing.T) {
	started := make(chan struct{})
	e := setup(t, Config{1, 2}, func(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	v := submit(t, e)
	receive(t, started)
	if err := e.Cancel(v.ID); err != nil {
		t.Fatal(err)
	}
	if final := wait(t, e, v.ID); final.Status != task.Cancelled {
		t.Fatal(final)
	}
	if err := e.Cancel(v.ID); !errors.Is(err, task.ErrNotRunning) {
		t.Fatal(err)
	}
}
func TestGracefulShutdown(t *testing.T) {
	e := setup(t, Config{2, 10}, func(_ context.Context, _ json.RawMessage) (json.RawMessage, error) { return payload, nil })
	var ids []string
	for i := 0; i < 10; i++ {
		ids = append(ids, submit(t, e).ID)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := e.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if final := wait(t, e, id); final.Status != task.Completed {
			t.Fatal(final)
		}
	}
	if _, err := e.Submit("test", payload); !errors.Is(err, ErrStopped) {
		t.Fatal(err)
	}
	receive(t, e.Done())
}
func TestForcedShutdown(t *testing.T) {
	started := make(chan struct{})
	e := setup(t, Config{1, 2}, func(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	running := submit(t, e)
	receive(t, started)
	pending := submit(t, e)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := e.Shutdown(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for _, id := range []string{running.ID, pending.ID} {
		if final := wait(t, e, id); final.Status != task.Cancelled {
			t.Fatal(final)
		}
	}
	receive(t, e.Done())
}
func TestConcurrentSubmitAndShutdown(t *testing.T) {
	var executed atomic.Int64
	e := setup(t, Config{4, 1000}, func(_ context.Context, _ json.RawMessage) (json.RawMessage, error) {
		executed.Add(1)
		return payload, nil
	})
	var wg sync.WaitGroup
	var accepted atomic.Int64
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				v, err := e.Submit("test", payload)
				if err == nil {
					accepted.Add(1)
					_, _ = e.Get(v.ID)
				} else if !errors.Is(err, ErrStopped) {
					t.Errorf("submission: %v", err)
				}
			}
		}()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := e.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if accepted.Load() != executed.Load() {
		t.Fatalf("accepted %d executed %d", accepted.Load(), executed.Load())
	}
}
func TestValidationAndSnapshots(t *testing.T) {
	e := setup(t, Config{1, 5}, func(_ context.Context, p json.RawMessage) (json.RawMessage, error) { return p, nil })
	if _, err := e.Submit("unknown", payload); !errors.Is(err, task.ErrUnknownHandler) {
		t.Fatal(err)
	}
	if _, err := e.Submit("test", json.RawMessage("broken")); !errors.Is(err, ErrInvalidPayload) {
		t.Fatal(err)
	}
	if _, err := e.Get("missing"); !errors.Is(err, task.ErrNotFound) {
		t.Fatal(err)
	}
	raw := json.RawMessage(`{"a":1}`)
	v, err := e.Submit("test", raw)
	if err != nil {
		t.Fatal(err)
	}
	raw[0] = 'X'
	v.Payload[0] = 'Y'
	final := wait(t, e, v.ID)
	if string(final.Payload) != `{"a":1}` || string(final.Result) != `{"a":1}` {
		t.Fatal(final)
	}
	final.Result[0] = 'Z'
	*final.CompletedAt = time.Time{}
	again, err := e.Get(v.ID)
	if err != nil || string(again.Result) != `{"a":1}` || again.CompletedAt.IsZero() {
		t.Fatal(again, err)
	}
}

func TestShutdownDoesNotPretendNoncooperativeTaskStopped(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	e := setup(t, Config{1, 2}, func(_ context.Context, _ json.RawMessage) (json.RawMessage, error) {
		close(started)
		<-release // Intentionally ignores ctx to prove shutdown cannot kill it.
		return payload, nil
	})
	// Guarantee release even if an assertion fails.
	defer close(release)
	v := submit(t, e)
	receive(t, started)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := e.Shutdown(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	select {
	case <-e.Done():
		t.Fatal("worker cannot have exited before handler returns")
	default:
	}
	state, err := e.Get(v.ID)
	if err != nil || state.Status != task.Running {
		t.Fatal(state, err)
	}
}
