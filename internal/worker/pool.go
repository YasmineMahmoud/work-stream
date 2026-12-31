package worker

import "sync"

// Pool starts a fixed number of worker goroutines and exposes a completion
// channel that closes only after all workers have returned.
type Pool struct{ done chan struct{} }

func Start(count int, jobs <-chan string, execute func(string)) *Pool {
	p := &Pool{done: make(chan struct{})}
	var wg sync.WaitGroup
	wg.Add(count)
	for i := 0; i < count; i++ {
		go func() { defer wg.Done(); run(jobs, execute) }()
	}
	go func() { wg.Wait(); close(p.done) }()
	return p
}
func (p *Pool) Done() <-chan struct{} { return p.done }
