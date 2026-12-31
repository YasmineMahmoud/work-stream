package worker

// run consumes IDs from a shared channel until it is closed and drained.
// Each goroutine executes at most one task at a time.
func run(jobs <-chan string, execute func(string)) {
	for id := range jobs {
		execute(id)
	}
}
