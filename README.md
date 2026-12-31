# WorkStream — Phase 1: Core Go Engine

WorkStream is a single-process concurrent task-processing engine. This first milestone is a learning-oriented Go project: it uses only the standard library, no HTTP server, database, external queue, framework, or network service.

## Prerequisites

- Go 1.22 or newer (a currently supported release is recommended): https://go.dev/dl/
- A terminal (PowerShell, Windows Terminal, Git Bash, macOS/Linux shell) or an IDE with Go support.
- No database, Docker, API keys, or additional modules are required.
- The race detector on Windows also requires a supported 64-bit architecture and a compatible C compiler (e.g. recent GCC/MinGW-w64) on PATH. Normal building and testing do not require GCC.

Extract the ZIP, open PowerShell in the extracted **work-stream** directory (the directory containing go.mod), and run:

    go version
    go test ./...
    go run ./cmd/workstream

The module requires no downloads. There is no go.sum because there are no third-party modules.

## Run the demos

Run commands from the project root. The default demo executes six delay tasks, a calculation, an intentional failure, and a cancelled task.

| Command | Expected behavior |
| --- | --- |
| go run ./cmd/workstream | Six 2-second jobs complete in roughly 4 seconds with 3 workers, calculation returns 42, failure is FAILED, cancellation is CANCELLED |
| go run ./cmd/workstream -demo concurrency -workers 1 | Six jobs complete in roughly 12 seconds |
| go run ./cmd/workstream -demo concurrency -workers 3 | Six jobs complete in roughly 4 seconds |
| go run ./cmd/workstream -demo cancellation | A running delay task becomes CANCELLED |
| go run ./cmd/workstream -demo shutdown | Stops accepting submissions, drains the accepted task, rejects later submission |
| go run ./cmd/workstream -demo shutdown -grace 100ms | Demonstrates a shutdown deadline: the process reports the deadline error and exits nonzero (intentional) |
| go run ./cmd/workstream -demo concurrency -workers 1 -queue 1 | Queue may fill; submission returns a clear error and accepted work is drained |
| go run ./cmd/workstream -h | All demo options |

Timing varies with the machine. A FAILED status in the failure demo is expected and does not mean the engine crashed. Use Ctrl+C during the concurrency demo to test interrupt-triggered shutdown: the process stops accepting submissions and attempts to drain the tasks within the grace period. On timeout it signals cancellation; this is cooperative.

Build a standalone Windows executable (PowerShell):

    go build -o workstream.exe ./cmd/workstream
    .\workstream.exe -demo all

Clean the executable (PowerShell): Remove-Item .\workstream.exe

## Automated tests

    go test -v ./...
    go vet ./...
    go build ./...
    go test -race ./...
    go test -race -count=10 ./...
    go test -cover ./...

The verbose tests show the individual scenarios. "[no test files]" on the CLI and worker packages is normal: the worker pool is exercised through the engine tests.

Tests cover:
- FIFO consumption, capacity and close/send safety.
- Handler success, failure, panic recovery, invalid output, calculation and cancellation.
- Concurrent worker execution and deterministic queue backpressure.
- Shutdown draining, cancellation on forced shutdown, rejection after shutdown.
- Concurrent submit/shutdown and immutable task snapshots.
- Registry validation and duplicate handler rejection.

## Architecture and source walkthrough

    cmd/workstream/main.go (example client / CLI)
                 |
                 v
    internal/engine (orchestration / task manager)
       |             |                 |
       v             v                 v
    task.Store    queue.Memory      task.Registry
       ^             |                 |
       |             v                 |
       +-------- worker.Pool ----------+
                    goroutines

The queue contains task IDs, not entire mutable task objects. The store owns task records and the registry maps type names to handler implementations. Engine starts a fixed number of worker goroutines; every worker reads from the same buffered channel. Each task is claimed once per accepted enqueue inside the running process. Start/completion order across workers is not guaranteed, even though the queue is FIFO.

Suggested code-reading order:

1. internal/task/model.go and status.go: Go structs and constants.
2. internal/task/handler.go and registry.go: interface and function adapter.
3. internal/queue/memory.go: buffered channel, select, mutex-protected close.
4. internal/worker/worker.go and pool.go: goroutines, channel range and WaitGroup.
5. internal/task/store.go: synchronized state, defensive copying, context and completion channels.
6. internal/engine/engine.go: admission, execution, panic recovery, cancellation and shutdown.
7. internal/handlers: sample task types.
8. cmd/workstream/main.go: CLI demonstrating all Phase 1 behavior.

## Lifecycle

    PENDING -> RUNNING -> COMPLETED
                       -> FAILED
                       -> CANCELLED

During forced shutdown only, PENDING can also transition directly to CANCELLED. A user-requested Cancel works only on RUNNING tasks in Phase 1. Cancellation signals a context; the record remains RUNNING until the handler returns. A terminal state cannot be changed. CompletedAt represents termination time for all terminal states.

## Engine contract (in-process; not a REST API)

- New(Config, Registry) starts workers immediately; both worker count and queue capacity must be positive.
- Submit(type, payload) validates JSON and the registered handler, then returns the initial PENDING snapshot, or rejects the submission. Queue-full is nonblocking, and rejected submissions do not leave retained task records.
- Get(id) retrieves a defensive copy of the current task.
- Wait(ctx, id) waits for the terminal state or until the caller's context expires. Expiring the wait does not cancel the task itself.
- Cancel(id) signals a running task's handler.
- Shutdown(ctx) stops new submissions, closes the queue, then waits for workers to drain it. On deadline it signals running tasks, marks pending tasks CANCELLED and returns a context error. Done() closes once workers actually exit.
- Register(type, handler) adds a task handler; duplicate types are rejected. Handlers must be concurrency-safe and respect context cancellation.

Default worker count is 3, default queue capacity is 100 (pending only, excluding running tasks), and default CLI shutdown grace is 5 seconds. Handler output must be valid JSON or nil. IDs are randomly generated UUID v4 values. The engine has no external runtime dependencies.

## Scope and design trade-offs

This is a single-node, in-memory foundation. It is not yet a durable/fault-tolerant distributed scheduler. Tasks and execution history are lost when the process exits. Terminal records remain in memory for the lifetime of the engine, so memory use grows with submissions. No retries, priority, recurrences, HTTP APIs, persistence, metrics infrastructure, or production deployment are included. The queue bounds pending work but does not bound retained history.

Handlers must cooperate with context cancellation; Go cannot safely kill a noncooperative goroutine. Panic recovery isolates normal handler panics, not fatal runtime failures or a handler calling os.Exit. No exactly-once side-effect guarantee is provided. The single-process worker limit comes from pool size, not a separate rate limiter.

Future phases can introduce API, repository interfaces and PostgreSQL, retries and distributed execution without including those systems prematurely.
