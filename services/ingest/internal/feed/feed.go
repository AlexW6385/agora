// Package feed reads numbers from outside data sources and turns them into
// market outcomes. Agents choose the URL, so every fetch is locked down:
// https only, allowlisted hosts, no private or loopback addresses (checked
// at dial time, after DNS), a short timeout and a small body limit.
package feed

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"
)

var ErrNotAllowed = errors.New("feed url not allowed")

type Spec struct {
	Source    string
	Ref       string
	Path      string
	Op        string
	Threshold float64
}

type Client struct {
	http         *http.Client
	hosts        map[string]bool
	allowPrivate bool
	maxBody      int64
}

type Config struct {
	Hosts   []string
	Timeout time.Duration
	MaxBody int64
	// AllowPrivate permits loopback and private addresses and plain http.
	// Tests only.
	AllowPrivate bool
}

func NewClient(cfg Config) *Client {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}
	if cfg.MaxBody <= 0 {
		cfg.MaxBody = 1 << 20
	}
	c := &Client{hosts: map[string]bool{}, allowPrivate: cfg.AllowPrivate, maxBody: cfg.MaxBody}
	for _, h := range cfg.Hosts {
		c.hosts[strings.ToLower(h)] = true
	}
	dialer := &net.Dialer{Timeout: cfg.Timeout, Control: func(_, address string, _ syscall.RawConn) error {
		if c.allowPrivate {
			return nil
		}
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return err
		}
		ip := net.ParseIP(host)
		if ip == nil || ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified() || ip.IsMulticast() {
			return fmt.Errorf("%w: address %s", ErrNotAllowed, host)
		}
		return nil
	}}
	c.http = &http.Client{
		Timeout:   cfg.Timeout,
		Transport: &http.Transport{DialContext: dialer.DialContext, Proxy: nil, MaxIdleConnsPerHost: 4},
		// Redirects could leave the allowlist.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return c
}

func (c *Client) check(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.User != nil {
		return nil, ErrNotAllowed
	}
	if u.Scheme != "https" && !(c.allowPrivate && u.Scheme == "http") {
		return nil, ErrNotAllowed
	}
	if !c.hosts[strings.ToLower(u.Hostname())] {
		return nil, fmt.Errorf("%w: host %s", ErrNotAllowed, u.Hostname())
	}
	return u, nil
}

// Read fetches the spec's URL and extracts the number at its path.
func (c *Client) Read(ctx context.Context, s Spec) (float64, error) {
	if s.Source != "http_json" {
		return 0, fmt.Errorf("%w: source %q", ErrNotAllowed, s.Source)
	}
	u, err := c.check(s.Ref)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "agora-ingest/1")
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, &StatusError{Code: resp.StatusCode}
	}
	var doc any
	if err := json.NewDecoder(io.LimitReader(resp.Body, c.maxBody)).Decode(&doc); err != nil {
		return 0, fmt.Errorf("decode json: %w", err)
	}
	return Extract(doc, s.Path)
}

type StatusError struct{ Code int }

func (e *StatusError) Error() string { return fmt.Sprintf("feed returned HTTP %d", e.Code) }

// Retryable reports whether a later attempt might succeed.
func Retryable(err error) bool {
	var se *StatusError
	if errors.As(err, &se) {
		return se.Code == 429 || se.Code >= 500
	}
	return !errors.Is(err, ErrNotAllowed) && !errors.Is(err, ErrNoValue)
}

var ErrNoValue = errors.New("no number at path")

// Extract walks a dot path ("data.0.price") into decoded JSON and returns a
// number, accepting numeric strings.
func Extract(doc any, path string) (float64, error) {
	cur := doc
	if path != "" {
		for _, part := range strings.Split(path, ".") {
			switch v := cur.(type) {
			case map[string]any:
				var ok bool
				if cur, ok = v[part]; !ok {
					return 0, fmt.Errorf("%w: %s", ErrNoValue, path)
				}
			case []any:
				i, err := strconv.Atoi(part)
				if err != nil || i < 0 || i >= len(v) {
					return 0, fmt.Errorf("%w: %s", ErrNoValue, path)
				}
				cur = v[i]
			default:
				return 0, fmt.Errorf("%w: %s", ErrNoValue, path)
			}
		}
	}
	switch v := cur.(type) {
	case float64:
		return v, nil
	case string:
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f, nil
		}
	}
	return 0, fmt.Errorf("%w: %s", ErrNoValue, path)
}

// Outcome compares a value with the spec's threshold.
func Outcome(v float64, op string, threshold float64) (string, error) {
	var yes bool
	switch op {
	case "gt":
		yes = v > threshold
	case "gte":
		yes = v >= threshold
	case "lt":
		yes = v < threshold
	case "lte":
		yes = v <= threshold
	default:
		return "", fmt.Errorf("unknown op %q", op)
	}
	if yes {
		return "YES", nil
	}
	return "NO", nil
}
