package burst

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/xtls/xray-core/common/dice"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/features/routing"
)

// HealthPingSettings holds settings for health Checker
type HealthPingSettings struct {
	Destination   string        `json:"destination"`
	Connectivity  string        `json:"connectivity"`
	Interval      time.Duration `json:"interval"`
	SamplingCount int           `json:"sampling"`
	Timeout       time.Duration `json:"timeout"`
	HttpMethod    string        `json:"httpMethod"`
}

// HealthPing is the health checker for balancers
type HealthPing struct {
	ctx        context.Context
	dispatcher routing.Dispatcher

	lifecycle sync.Mutex
	running   bool
	runCtx    context.Context
	cancelCtx context.CancelFunc
	workers   sync.WaitGroup

	access   sync.Mutex
	Settings *HealthPingSettings
	Results  map[string]*HealthPingRTTS
}

// NewHealthPing creates a new HealthPing with settings
func NewHealthPing(ctx context.Context, dispatcher routing.Dispatcher, config *HealthPingConfig) *HealthPing {
	settings := &HealthPingSettings{}
	if config != nil {

		var httpMethod string
		if config.HttpMethod == "" {
			httpMethod = "HEAD"
		} else {
			httpMethod = strings.TrimSpace(config.HttpMethod)
		}

		settings = &HealthPingSettings{
			Connectivity:  strings.TrimSpace(config.Connectivity),
			Destination:   strings.TrimSpace(config.Destination),
			Interval:      time.Duration(config.Interval),
			SamplingCount: int(config.SamplingCount),
			Timeout:       time.Duration(config.Timeout),
			HttpMethod:    httpMethod,
		}
	}
	if settings.Destination == "" {
		// Destination URL, need 204 for success return default to chromium
		// https://github.com/chromium/chromium/blob/main/components/safety_check/url_constants.cc#L10
		// https://chromium.googlesource.com/chromium/src/+/refs/heads/main/components/safety_check/url_constants.cc#10
		settings.Destination = "https://connectivitycheck.gstatic.com/generate_204"
	}
	if settings.Interval == 0 {
		settings.Interval = 1 * time.Minute
	} else if settings.Interval < 10*time.Second {
		errors.LogWarning(ctx, "health check interval is too small, 10s is applied")
		settings.Interval = 10 * time.Second
	}
	if settings.SamplingCount <= 0 {
		settings.SamplingCount = 10
	}
	if settings.Timeout <= 0 {
		// results are saved after all health pings finish,
		// a larger timeout could possibly makes checks run longer
		settings.Timeout = 5 * time.Second
	}
	runCtx, cancel := context.WithCancel(ctx)
	return &HealthPing{
		ctx:        ctx,
		runCtx:     runCtx,
		cancelCtx:  cancel,
		dispatcher: dispatcher,
		Settings:   settings,
		Results:    nil,
	}
}

// StartScheduler implements the HealthChecker
func (h *HealthPing) StartScheduler(selector func() ([]string, error)) {
	h.lifecycle.Lock()
	defer h.lifecycle.Unlock()
	if h.running {
		return
	}
	if h.cancelCtx == nil {
		h.runCtx, h.cancelCtx = context.WithCancel(h.ctx)
	}
	h.running = true
	ctx := h.runCtx
	interval := h.Settings.Interval * time.Duration(h.Settings.SamplingCount)

	// Keep the initial one-shot probe independent of the first sampling window.
	h.workers.Go(func() {
		tags, err := selector()
		if err != nil {
			errors.LogWarning(ctx, "error select outbounds for initial health check: ", err)
			return
		}
		h.doCheck(ctx, tags, 0, 1)
	})
	h.workers.Go(func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		var cancelPending context.CancelFunc
		for ctx.Err() == nil {
			tags, err := selector()
			if err != nil {
				errors.LogWarning(ctx, "error select outbounds for scheduled health check: ", err)
			} else {
				if cancelPending != nil {
					// Serialize retirement with result publication and cleanup.
					h.access.Lock()
					cancelPending()
					h.access.Unlock()
				}
				round, cancel := context.WithCancel(ctx)
				cancelPending = cancel
				h.workers.Go(func() {
					defer cancel()
					h.doCheck(round, tags, interval, h.Settings.SamplingCount)
					h.cleanup(round, tags)
				})
			}
			select {
			case <-ticker.C:
			case <-ctx.Done():
				return
			}
		}
	})
}

// StopScheduler implements the HealthChecker.
func (h *HealthPing) StopScheduler() {
	h.lifecycle.Lock()
	defer h.lifecycle.Unlock()
	if h.cancelCtx != nil {
		h.cancelCtx()
		h.workers.Wait()
		h.cancelCtx = nil
		h.running = false
	}
}

// Check implements the HealthChecker.
func (h *HealthPing) Check(tags []string) error {
	h.lifecycle.Lock()
	ctx := h.runCtx
	if len(tags) == 0 || ctx.Err() != nil {
		h.lifecycle.Unlock()
		return nil
	}
	h.workers.Add(1)
	h.lifecycle.Unlock()
	defer h.workers.Done()
	errors.LogInfo(ctx, "perform one-time health check for tags ", tags)
	h.doCheck(ctx, tags, 0, 1)
	return nil
}

type rtt struct {
	handler string
	value   time.Duration
}

// doCheck performs the 'rounds' amount checks in given 'duration'. You should make
// sure all tags are valid for current balancer
// cancel ctx will stop all pending checks
func (h *HealthPing) doCheck(ctx context.Context, tags []string, duration time.Duration, rounds int) {
	count := len(tags) * rounds
	if count == 0 || ctx.Err() != nil {
		return
	}
	ch := make(chan *rtt, count)
	timers := make([]*time.Timer, 0, count)
	var pending sync.WaitGroup
	pending.Add(count)
	defer pending.Wait()
	for _, tag := range tags {
		handler := tag
		client := newPingClient(
			ctx,
			h.dispatcher,
			h.Settings.Destination,
			h.Settings.Timeout,
			handler,
		)
		for i := 0; i < rounds; i++ {
			delay := time.Duration(0)
			if duration > 0 {
				delay = time.Duration(dice.RollInt63n(int64(duration)))
			}
			timers = append(timers, time.AfterFunc(delay, func() {
				defer pending.Done()
				if ctx.Err() != nil {
					return
				}
				errors.LogDebug(ctx, "checking ", handler)
				delay, err := client.MeasureDelay(ctx, h.Settings.HttpMethod)
				if err == nil {
					ch <- &rtt{
						handler: handler,
						value:   delay,
					}
					return
				}
				if ctx.Err() != nil {
					return
				}
				if !h.checkConnectivity(ctx) {
					errors.LogWarning(ctx, "network is down")
					ch <- &rtt{
						handler: handler,
						value:   0,
					}
					return
				}
				errors.LogWarning(ctx, fmt.Sprintf(
					"error ping %s with %s: %s",
					h.Settings.Destination,
					handler,
					err,
				))
				ch <- &rtt{
					handler: handler,
					value:   rttFailed,
				}
			}))
		}
	}
	for i := 0; i < count; i++ {
		select {
		case rtt := <-ch:
			if rtt.value > 0 {
				// should not put results when network is down
				h.putResult(ctx, rtt.handler, rtt.value)
			}
		case <-ctx.Done():
			for _, timer := range timers {
				if timer.Stop() {
					pending.Done()
				}
			}
			return
		}
	}
}

// PutResult put a ping rtt to results
func (h *HealthPing) PutResult(tag string, rtt time.Duration) {
	h.putResult(context.Background(), tag, rtt)
}

func (h *HealthPing) putResult(ctx context.Context, tag string, rtt time.Duration) {
	h.access.Lock()
	defer h.access.Unlock()
	if ctx.Err() != nil {
		return
	}
	if h.Results == nil {
		h.Results = make(map[string]*HealthPingRTTS)
	}
	r, ok := h.Results[tag]
	if !ok {
		// validity is 2 times to sampling period, since the check are
		// distributed in the time line randomly, in extreme cases,
		// Previous checks are distributed on the left, and later ones
		// on the right
		validity := h.Settings.Interval * time.Duration(h.Settings.SamplingCount) * 2
		r = NewHealthPingResult(h.Settings.SamplingCount, validity)
		h.Results[tag] = r
	}
	r.Put(rtt)
}

// Cleanup removes results of removed handlers,
// tags should be all valid tags of the Balancer now
func (h *HealthPing) Cleanup(tags []string) {
	h.cleanup(context.Background(), tags)
}

func (h *HealthPing) cleanup(ctx context.Context, tags []string) {
	h.access.Lock()
	defer h.access.Unlock()
	if ctx.Err() != nil {
		return
	}
	for tag := range h.Results {
		found := false
		for _, v := range tags {
			if tag == v {
				found = true
				break
			}
		}
		if !found {
			delete(h.Results, tag)
		}
	}
}

// checkConnectivity checks the network connectivity, it returns
// true if network is good or "connectivity check url" not set
func (h *HealthPing) checkConnectivity(ctx context.Context) bool {
	if h.Settings.Connectivity == "" {
		return true
	}
	tester := newDirectPingClient(
		h.Settings.Connectivity,
		h.Settings.Timeout,
	)
	if _, err := tester.MeasureDelay(ctx, h.Settings.HttpMethod); err != nil {
		return false
	}
	return true
}
