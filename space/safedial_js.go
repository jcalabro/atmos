//go:build js

package space

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"
)

var errInvalidScheme = errors.New("space: endpoint URL must use https scheme")

func newSafeHTTPClient(_ bool, timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return &http.Client{
		Timeout: timeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func validateEndpointURL(rawURL string, allowLoopback bool) error {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return fmt.Errorf("space: invalid endpoint URL %q", rawURL)
	}
	if !allowLoopback && u.Scheme != "https" {
		return fmt.Errorf("%w: %q", errInvalidScheme, u.Scheme)
	}
	return nil
}
