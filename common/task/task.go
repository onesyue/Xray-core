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

// Run returns on cancellation, the first error, or completion of all tasks.
// Tasks already started must observe cancellation themselves.
func Run(ctx context.Context, tasks ...func() error) error {
	if len(tasks) == 0 {
		return nil
	}
	// Each task can report once, even after Run has returned.
	results := make(chan error, len(tasks))
	for _, run := range tasks {
		if err := ctx.Err(); err != nil {
			return err
		}
		go func() { results <- run() }()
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
