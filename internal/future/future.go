// Package future is a promise for a value that isn't here yet.
//
// DDIA ch. 4 lists futures as one answer to RPC pretending to be a function
// call: a network request can fail or take forever, and a future makes that
// visible in the type instead of hiding it behind a call that just blocks.
package future

import (
	"context"
	"sync"
)

// Future is resolved exactly once, with a value or an error.
type Future[T any] struct {
	done chan struct{}
	once sync.Once
	val  T
	err  error
}

func New[T any]() *Future[T] { return &Future[T]{done: make(chan struct{})} }

// Go runs fn in the background and resolves the future with its result.
func Go[T any](fn func() (T, error)) *Future[T] {
	f := New[T]()
	go func() { f.Resolve(fn()) }()
	return f
}

// Resolve sets the result. Only the first call counts.
func (f *Future[T]) Resolve(v T, err error) {
	f.once.Do(func() {
		f.val, f.err = v, err
		close(f.done)
	})
}

// Wait blocks until the future resolves or ctx ends. Giving up only stops
// the waiting: the work behind the future may still happen.
func (f *Future[T]) Wait(ctx context.Context) (T, error) {
	select {
	case <-f.done:
		return f.val, f.err
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	}
}

// All waits for every future, in order, and stops at the first error.
func All[T any](ctx context.Context, fs []*Future[T]) ([]T, error) {
	out := make([]T, 0, len(fs))
	for _, f := range fs {
		v, err := f.Wait(ctx)
		if err != nil {
			return out, err
		}
		out = append(out, v)
	}
	return out, nil
}
