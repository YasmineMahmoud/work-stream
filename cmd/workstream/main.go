package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"time"
	"workstream/internal/engine"
	"workstream/internal/handlers"
	"workstream/internal/task"
)

func main() {
	if err := run(); err != nil {
		slog.Error("workstream stopped", "error", err)
		os.Exit(1)
	}
}
func run() error {
	cfg := engine.DefaultConfig()
	workers := flag.Int("workers", cfg.Workers, "number of concurrent workers")
	capacity := flag.Int("queue", cfg.QueueCapacity, "maximum queued tasks")
	demo := flag.String("demo", "all", "all, concurrency, cancellation, or shutdown")
	grace := flag.Duration("grace", 5*time.Second, "graceful shutdown timeout")
	flag.Parse()
	if *grace <= 0 {
		return errors.New("grace must be positive")
	}
	registry := task.NewRegistry()
	for kind, h := range map[string]task.Handler{"calculation": handlers.Calculation{}, "delay": handlers.Delay{}, "failure": handlers.Failure{}} {
		if err := registry.Register(kind, h); err != nil {
			return err
		}
	}
	e, err := engine.New(engine.Config{Workers: *workers, QueueCapacity: *capacity}, registry)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), *grace)
		defer cancel()
		if err := e.Shutdown(shutdownCtx); err != nil {
			slog.Warn("shutdown deadline exceeded", "error", err)
		}
	}()
	fmt.Printf("WorkStream | workers=%d queue=%d demo=%s\n", *workers, *capacity, *demo)
	switch *demo {
	case "all":
		if err = concurrency(ctx, e); err != nil {
			break
		}
		if err = submitAndPrint(ctx, e, "calculation", `{"a":7,"b":6,"operation":"multiply"}`); err != nil {
			break
		}
		if err = submitAndPrint(ctx, e, "failure", `{}`); err != nil {
			break
		}
		err = cancellation(ctx, e)
	case "concurrency":
		err = concurrency(ctx, e)
	case "cancellation":
		err = cancellation(ctx, e)
	case "shutdown":
		t, submitErr := e.Submit("delay", json.RawMessage(`{"milliseconds":2000}`))
		if submitErr != nil {
			return submitErr
		}
		fmt.Println("Submitted task; stopping acceptance and draining queue.")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), *grace)
		err = e.Shutdown(shutdownCtx)
		cancel()
		if err == nil {
			final, getErr := e.Get(t.ID)
			if getErr != nil {
				return getErr
			}
			printTask(final)
			_, submitErr = e.Submit("failure", json.RawMessage(`{}`))
			fmt.Println("Submission after shutdown:", submitErr)
		}
	default:
		return errors.New("unknown demo")
	}
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		fmt.Println("Interrupt received; gracefully shutting down.")
		return nil
	}
	return err
}
func printTask(t task.Task) {
	fmt.Printf("%-12s %-11s id=%s result=%s error=%s\n", t.Type, t.Status, t.ID, t.Result, t.Error)
}
func submitAndPrint(ctx context.Context, e *engine.Engine, kind, payload string) error {
	t, err := e.Submit(kind, json.RawMessage(payload))
	if err != nil {
		return err
	}
	final, err := e.Wait(ctx, t.ID)
	if err != nil {
		return err
	}
	printTask(final)
	return nil
}
func concurrency(ctx context.Context, e *engine.Engine) error {
	start := time.Now()
	var ids []string
	for i := 0; i < 6; i++ {
		t, err := e.Submit("delay", json.RawMessage(`{"milliseconds":2000}`))
		if err != nil {
			return err
		}
		ids = append(ids, t.ID)
	}
	for _, id := range ids {
		t, err := e.Wait(ctx, id)
		if err != nil {
			return err
		}
		printTask(t)
	}
	fmt.Printf("Six 2-second tasks finished in %s\n", time.Since(start).Round(time.Millisecond))
	return nil
}
func cancellation(ctx context.Context, e *engine.Engine) error {
	t, err := e.Submit("delay", json.RawMessage(`{"milliseconds":10000}`))
	if err != nil {
		return err
	}
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		current, err := e.Get(t.ID)
		if err != nil {
			return err
		}
		if current.Status == task.Running {
			break
		}
		if current.Status.Terminal() {
			return fmt.Errorf("unexpected terminal state: %s", current.Status)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
	fmt.Println("Cancelling running task...")
	if err = e.Cancel(t.ID); err != nil {
		return err
	}
	final, err := e.Wait(ctx, t.ID)
	if err != nil {
		return err
	}
	printTask(final)
	return nil
}
