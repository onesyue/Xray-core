package platform

import (
	"errors"
	"sync"
)

type envReloadRegistry struct {
	reloadMu sync.Mutex
	mu       sync.Mutex
	handlers []func() error
}

var envReloads envReloadRegistry

// RegisterEnvReload registers an environment reload handler and runs it once
// immediately so package defaults keep the same behavior as init-time reads.
func RegisterEnvReload(handler func() error) {
	envReloads.register(handler)
}

func (r *envReloadRegistry) register(handler func() error) {
	if handler == nil {
		return
	}
	// Publish only after initialization so a reload cannot race the first call.
	if err := handler(); err != nil {
		panic(err)
	}
	r.mu.Lock()
	r.handlers = append(r.handlers, handler)
	r.mu.Unlock()
}

// ReloadEnvSettings refreshes all registered environment-backed package state.
// Concurrent passes run sequentially. Handlers may register other handlers,
// but must not call ReloadEnvSettings recursively.
func ReloadEnvSettings() error {
	return envReloads.reload()
}

func (r *envReloadRegistry) reload() error {
	r.reloadMu.Lock()
	defer r.reloadMu.Unlock()

	// Registration only appends, so the current prefix stays immutable.
	r.mu.Lock()
	handlers := r.handlers
	r.mu.Unlock()

	var errs []error
	for _, handler := range handlers {
		if err := handler(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
