package burst

import (
	"context"
	stderrors "errors"
	"math"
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
	ctx         context.Context
	cancelCtx   context.CancelFunc
	dispatcher  routing.Dispatcher
	access      sync.Mutex
	done        chan struct{}
	diagnostics *diagnostics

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
	ctx, cancel := context.WithCancel(ctx)
	d, _ := ctx.Value(diagnosticsKey{}).(*diagnostics)
	return &HealthPing{
		ctx:         ctx,
		cancelCtx:   cancel,
		dispatcher:  dispatcher,
		diagnostics: d,
		Settings:    settings,
		Results:     nil,
	}
}

// Avoid wrapping a valid positive duration into a negative ticker interval.
func samplingPeriod(interval time.Duration, count int) time.Duration {
	if count <= 0 || interval <= 0 {
		return 0
	}
	if interval > math.MaxInt64/time.Duration(count) {
		return math.MaxInt64
	}
	return interval * time.Duration(count)
}

// StartScheduler implements the HealthChecker
func (h *HealthPing) StartScheduler(selector func() ([]string, error)) {
	h.access.Lock()
	defer h.access.Unlock()
	if h.done != nil || h.ctx.Err() != nil {
		return
	}
	interval := samplingPeriod(h.Settings.Interval, h.Settings.SamplingCount)
	if interval == 0 {
		return
	}
	h.done = make(chan struct{})
	go func() {
		defer close(h.done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		initial := true
		for h.ctx.Err() == nil {
			// The fast initial check also belongs to the first interval.
			// Neither of its selectors may publish into the next interval.
			ctx, cancel := context.WithCancel(h.ctx)
			window := &pingWindow{ctx: ctx}
			if initial {
				go h.runRound(window, selector, 0, 1)
				initial = false
			}
			go h.runRound(window, selector, interval, h.Settings.SamplingCount)
			select {
			case <-ticker.C:
			case <-h.ctx.Done():
			}
			h.access.Lock()
			cancel()
			h.access.Unlock()
		}
	}()
}

// StopScheduler implements the HealthChecker
func (h *HealthPing) StopScheduler() {
	h.access.Lock()
	h.cancelCtx()
	done := h.done
	h.access.Unlock()
	if done != nil {
		<-done
	}
}

// Check implements the HealthChecker
func (h *HealthPing) Check(tags []string) error {
	h.runRound(&pingWindow{ctx: h.ctx}, func() ([]string, error) { return tags, nil }, 0, 1)
	return nil
}

// The initial and scheduled rounds share a window. Once the scheduled
// selection is known, even a late initial ping must respect it.
type pingWindow struct {
	ctx      context.Context
	selected map[string]bool // protected by HealthPing.access; nil until selection
}

func (h *HealthPing) runRound(window *pingWindow, selector func() ([]string, error), duration time.Duration, rounds int) {
	ctx := window.ctx
	if ctx.Err() != nil {
		return
	}
	h.diagnostics.record(func(s *DiagnosticSnapshot) { s.Rounds++ })
	tags, err := selector()
	if ctx.Err() != nil {
		h.diagnostics.record(func(s *DiagnosticSnapshot) { s.CanceledRounds++ })
		return
	}
	if err != nil {
		h.diagnostics.record(func(s *DiagnosticSnapshot) { s.SelectionFailures++ })
		errors.LogWarning(ctx, "failed to select outbounds for health check")
		return
	}
	// Only the scheduled selector is authoritative, including an empty list.
	if duration > 0 {
		h.cleanup(window, tags)
	}
	if len(tags) == 0 {
		h.diagnostics.record(func(s *DiagnosticSnapshot) { s.EmptyRounds++ })
		return
	}
	h.doCheck(window, tags, duration, rounds)
}

type rtt struct {
	handler  string
	value    time.Duration
	timedOut bool
}

// doCheck schedules one sample per tag per round, spread over duration.
func (h *HealthPing) doCheck(window *pingWindow, tags []string, duration time.Duration, rounds int) {
	if rounds <= 0 || len(tags) == 0 || rounds > math.MaxInt/len(tags) {
		return
	}
	ctx := window.ctx
	pending := len(tags) * rounds
	ch := make(chan rtt, len(tags))
	timers := make([]*time.Timer, 0, len(tags))
schedule:
	for _, tag := range tags {
		client := newPingClient(ctx, h.dispatcher, h.Settings.Destination, h.Settings.Timeout, tag)
		for range rounds {
			if ctx.Err() != nil {
				break schedule
			}
			delay := time.Duration(0)
			if duration > 0 {
				delay = time.Duration(dice.RollInt63n(int64(duration)))
			}
			timers = append(timers, time.AfterFunc(delay, func() {
				if ctx.Err() != nil {
					return
				}
				result := h.ping(ctx, tag, client)
				select {
				case ch <- result:
				case <-ctx.Done():
				}
			}))
		}
	}
	discarded := 0
	for pending > 0 && ctx.Err() == nil {
		select {
		case result := <-ch:
			pending--
			if !h.accept(window, result) {
				discarded++
			}
		case <-ctx.Done():
		}
	}
	if pending+discarded > 0 {
		for _, timer := range timers {
			timer.Stop()
		}
		h.diagnostics.record(func(s *DiagnosticSnapshot) {
			s.CanceledRounds++
			s.CanceledPings += uint64(pending + discarded)
		})
	}
}

func (h *HealthPing) ping(ctx context.Context, tag string, client *pingClient) rtt {
	delay, err := client.MeasureDelay(ctx, h.Settings.HttpMethod)
	if err == nil {
		return rtt{handler: tag, value: delay}
	}
	if ctx.Err() == nil && !h.checkConnectivity(ctx) {
		return rtt{handler: tag, value: rttUnqualified}
	}
	return rtt{handler: tag, value: rttFailed, timedOut: stderrors.Is(err, context.DeadlineExceeded)}
}

func (h *HealthPing) accept(window *pingWindow, result rtt) bool {
	ctx := window.ctx
	if result.value == rttUnqualified {
		if ctx.Err() != nil {
			return false
		}
		errors.LogWarning(ctx, "network is down")
	} else if !h.putResult(window, result.handler, result.value) {
		return false
	} else if result.value == rttFailed {
		errors.LogWarning(ctx, "health check ping failed")
	}
	h.diagnostics.record(func(s *DiagnosticSnapshot) {
		switch {
		case result.value == rttUnqualified:
			s.ConnectivityFailures++
		case result.timedOut:
			s.PingTimeouts++
		case result.value == rttFailed:
			s.PingFailures++
		default:
			s.PingSuccesses++
		}
	})
	return true
}

// PutResult put a ping rtt to results
func (h *HealthPing) PutResult(tag string, rtt time.Duration) {
	h.putResult(&pingWindow{ctx: h.ctx}, tag, rtt)
}

func (h *HealthPing) putResult(window *pingWindow, tag string, rtt time.Duration) bool {
	h.access.Lock()
	defer h.access.Unlock()
	if window.ctx != nil && window.ctx.Err() != nil {
		return false
	}
	if window.selected != nil && !window.selected[tag] {
		return false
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
		validity := samplingPeriod(samplingPeriod(h.Settings.Interval, h.Settings.SamplingCount), 2)
		r = NewHealthPingResult(h.Settings.SamplingCount, validity)
		h.Results[tag] = r
	}
	if r.put(rtt) {
		h.diagnostics.record(func(s *DiagnosticSnapshot) { s.SampleOverwrites++ })
	}
	return true
}

// Cleanup removes results of removed handlers,
// tags should be all valid tags of the Balancer now
func (h *HealthPing) Cleanup(tags []string) {
	h.cleanup(&pingWindow{ctx: h.ctx}, tags)
}

func (h *HealthPing) cleanup(window *pingWindow, tags []string) {
	selected := make(map[string]bool, len(tags))
	for _, tag := range tags {
		selected[tag] = true
	}
	h.access.Lock()
	defer h.access.Unlock()
	if window.ctx != nil && window.ctx.Err() != nil {
		return
	}
	window.selected = selected
	for tag := range h.Results {
		if !selected[tag] {
			delete(h.Results, tag)
			h.diagnostics.record(func(s *DiagnosticSnapshot) { s.ResultEvictions++ })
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
