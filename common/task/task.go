package task

import (
	"context"
	"errors"
)

var ErrNilCallback = errors.New("nil task callback")

// OnSuccess executes g() after f() returns nil.
func OnSuccess(f func() error, g func() error) func() error {
	return func() error {
		if f == nil || g == nil {
			return ErrNilCallback
		}
		if err := f(); err != nil {
			return err
		}
		return g()
	}
}

// Run executes tasks in parallel until an error, cancellation, or all tasks
// finish. Tasks already running must observe cancellation themselves.
func Run(ctx context.Context, tasks ...func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, f := range tasks {
		if f == nil {
			return ErrNilCallback
		}
	}

	// Each worker can report once even after Run returns early.
	results := make(chan error, len(tasks))
	for _, f := range tasks {
		if err := ctx.Err(); err != nil {
			return err
		}
		go func() {
			if ctx.Err() == nil {
				results <- f()
			}
		}()
	}
	for range tasks {
		select {
		case err := <-results:
			if err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return ctx.Err()
}
