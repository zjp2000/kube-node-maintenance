package controller

import (
	"net/http"
	"strconv"
	"time"
)

type evictionRetryAfterKey struct{}

type evictionTransport struct{ http.RoundTripper }

// Hand Retry-After back to the next reconcile instead of letting client-go
// sleep/retry inside Evict or lose the header when decoding a Status body.
func (t evictionTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.RoundTripper.RoundTrip(req)
	retryAt, ok := req.Context().Value(evictionRetryAfterKey{}).(*time.Time)
	if !ok || err != nil || resp == nil {
		return resp, err
	}
	value := resp.Header.Get("Retry-After")
	if value == "" {
		return resp, nil
	}
	if seconds, err := strconv.ParseUint(value, 10, 32); err == nil {
		*retryAt = time.Now().Add(time.Duration(seconds) * time.Second)
	} else if date, err := http.ParseTime(value); err == nil {
		*retryAt = date
	}
	copy := *resp
	copy.Header = resp.Header.Clone()
	copy.Header.Del("Retry-After")
	return &copy, nil
}
