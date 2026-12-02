//go:build js

package space

import (
	"net/http"
	"time"
)

type jsNoRedirectTransport struct {
	base http.RoundTripper
}

func (t jsNoRedirectTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	// Instruct Go's net/http js/wasm fetch transport not to follow redirects
	// automatically in the browser.
	clone.Header.Set("js.fetch:redirect", "manual")
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(clone)
}

func newSafeHTTPClient(allowLoopback bool, timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	var tr http.RoundTripper
	if !allowLoopback {
		tr = jsNoRedirectTransport{base: http.DefaultTransport}
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: tr,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
