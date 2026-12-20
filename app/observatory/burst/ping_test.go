package burst

import (
	"context"
	"errors"
	"io"
	"net/http"
	"testing"
)

type probeTransport func(*http.Request) (*http.Response, error)

func (f probeTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

type failedBody struct{ closed bool }

func (*failedBody) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func (b *failedBody) Close() error           { b.closed = true; return nil }

func TestMeasureDelayClosesFailedRead(t *testing.T) {
	body := new(failedBody)
	client := &pingClient{destination: "http://sample.invalid", httpClient: &http.Client{
		Transport: probeTransport(func(*http.Request) (*http.Response, error) {
			return &http.Response{Body: body, StatusCode: http.StatusOK}, nil
		}),
	}}
	delay, err := client.MeasureDelay(t.Context(), http.MethodGet)
	if delay != rttFailed || !errors.Is(err, io.ErrUnexpectedEOF) || !body.closed {
		t.Fatal("failed read did not return failure and close body")
	}
}

func TestMeasureDelayPropagatesCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := &pingClient{destination: "http://sample.invalid", httpClient: &http.Client{
		Transport: probeTransport(func(r *http.Request) (*http.Response, error) {
			cancel()
			return nil, r.Context().Err()
		}),
	}}
	if _, err := client.MeasureDelay(ctx, http.MethodHead); !errors.Is(err, context.Canceled) {
		t.Fatal("request did not inherit cancellation")
	}
}
