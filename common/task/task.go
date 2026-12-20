package task

import "context"

// OnSuccess executes g() after f() returns nil.
func OnSuccess(f func() error, g func() error) func() error {
	return func() error {
		if err := f(); err != nil {
			return err
		}
		return g()
	}
}

// Run executes tasks in parallel and returns on the first error or cancellation.
// Tasks already running must observe cancellation themselves if they need to stop.
func Run(ctx context.Context, tasks ...func() error) error {
	if len(tasks) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, task := range tasks {
		if task == nil {
			return ErrNilCallback
		}
	}

	// Each worker can report once, even after Run has returned.
	results := make(chan error, len(tasks))
	for _, task := range tasks {
		if err := ctx.Err(); err != nil {
			return err
		}
		go func() {
			// Cancellation may have happened while this worker was waiting to run.
			if ctx.Err() == nil {
				results <- task()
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
	// The last success and cancellation can become ready together.
	return ctx.Err()
}
