package queue

import (
	"errors"
	"sync"
	"testing"
)

func TestFIFOAndFull(t *testing.T) {
	q := NewMemory(2)
	if err := q.Push("first"); err != nil {
		t.Fatal(err)
	}
	if err := q.Push("second"); err != nil {
		t.Fatal(err)
	}
	if err := q.Push("third"); !errors.Is(err, ErrFull) {
		t.Fatalf("want full: %v", err)
	}
	q.Close()
	q.Close()
	if got := <-q.Jobs(); got != "first" {
		t.Fatal(got)
	}
	if got := <-q.Jobs(); got != "second" {
		t.Fatal(got)
	}
	if _, ok := <-q.Jobs(); ok {
		t.Fatal("not closed")
	}
	if err := q.Push("late"); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}
func TestConcurrentPushAndClose(t *testing.T) {
	q := NewMemory(100)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				_ = q.Push("id")
			}
		}()
	}
	q.Close()
	wg.Wait()
	for range q.Jobs() {
	}
}
