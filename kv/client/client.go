// Package client is a Go client for raftkv. It follows leader redirects,
// retries across nodes, and uses (client ID, sequence) pairs so a retried
// write is applied exactly once. A Client is safe for sequential use only
// (one outstanding request), which is what makes the dedup scheme sound.
package client

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

var ErrNotFound = errors.New("raftkv: key not found")

// ErrConflict is returned by CAS when the precondition fails; the current
// value is available via ConflictError.
type ConflictError struct{ Current string }

func (e *ConflictError) Error() string { return "raftkv: cas conflict, current value " + e.Current }

type Client struct {
	mu        sync.Mutex
	endpoints []string // host:port
	cur       int
	id        string
	seq       uint64
	hc        *http.Client
	Timeout   time.Duration // overall per-operation budget (default 15s)
}

func New(endpoints ...string) *Client {
	b := make([]byte, 8)
	rand.Read(b)
	return &Client{
		endpoints: endpoints,
		id:        hex.EncodeToString(b),
		Timeout:   15 * time.Second,
		hc: &http.Client{
			Timeout:       5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (c *Client) Get(key string) (string, error) {
	st, body, err := c.do(http.MethodGet, key, nil, "", false)
	return resolve(st, body, err)
}

func (c *Client) Put(key, value string) error {
	_, _, err := c.do(http.MethodPut, key, &value, "", true)
	return err
}

// Append atomically appends to the value and returns the new value.
func (c *Client) Append(key, value string) (string, error) {
	_, body, err := c.do(http.MethodPut, key, &value, "append=1", true)
	return body, err
}

func (c *Client) Delete(key string) error {
	st, _, err := c.do(http.MethodDelete, key, nil, "", true)
	if err == nil && st == http.StatusNotFound {
		return ErrNotFound
	}
	return err
}

// CompareAndSwap sets key=value iff its current value is expect.
func (c *Client) CompareAndSwap(key, expect, value string) error {
	return c.cas(key, "expect="+url.QueryEscape(expect), value)
}

// PutIfAbsent sets key=value iff the key does not exist.
func (c *Client) PutIfAbsent(key, value string) error { return c.cas(key, "absent=1", value) }

func (c *Client) cas(key, q, value string) error {
	st, body, err := c.do(http.MethodPut, key, &value, q, true)
	if err == nil && st == http.StatusConflict {
		return &ConflictError{Current: body}
	}
	return err
}

func resolve(st int, body string, err error) (string, error) {
	if err != nil {
		return "", err
	}
	if st == http.StatusNotFound {
		return "", ErrNotFound
	}
	return body, nil
}

// do performs one logical operation, retrying until it gets a definitive
// answer from a leader or the budget expires. Retries reuse the same Seq.
func (c *Client) do(method, key string, body *string, query string, write bool) (int, string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	seq := c.seq
	deadline := time.Now().Add(c.Timeout)
	var lastErr error
	backoff := 20 * time.Millisecond
	for attempt := 0; time.Now().Before(deadline); attempt++ {
		u := "http://" + c.endpoints[c.cur] + "/v1/kv/" + escapeKey(key)
		if query != "" {
			u += "?" + query
		}
		var rd io.Reader
		if body != nil {
			rd = strings.NewReader(*body)
		}
		req, _ := http.NewRequest(method, u, rd)
		req.Header.Set("X-Client-ID", c.id)
		req.Header.Set("X-Seq", fmt.Sprint(seq))
		resp, err := c.hc.Do(req)
		if err != nil {
			lastErr = err
			c.rotate()
			time.Sleep(backoff)
			backoff = min(backoff*2, 300*time.Millisecond)
			continue
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		switch {
		case resp.StatusCode == http.StatusTemporaryRedirect:
			if loc, err := url.Parse(resp.Header.Get("Location")); err == nil && loc.Host != "" {
				c.pin(loc.Host)
				lastErr = errors.New("redirected")
				continue
			}
			c.rotate()
		case resp.StatusCode == http.StatusServiceUnavailable, resp.StatusCode == http.StatusGatewayTimeout:
			lastErr = fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(b)))
			c.rotate()
			time.Sleep(backoff)
			backoff = min(backoff*2, 300*time.Millisecond)
		case resp.StatusCode >= 400 && resp.StatusCode != 404 && resp.StatusCode != 409:
			return resp.StatusCode, "", fmt.Errorf("raftkv: %s: %s", resp.Status, strings.TrimSpace(string(b)))
		default:
			return resp.StatusCode, string(b), nil
		}
	}
	if lastErr == nil {
		lastErr = errors.New("timeout")
	}
	return 0, "", fmt.Errorf("raftkv: giving up after %v: %w", c.Timeout, lastErr)
}

func (c *Client) rotate() { c.cur = (c.cur + 1) % len(c.endpoints) }

func (c *Client) pin(host string) {
	for i, e := range c.endpoints {
		if e == host {
			c.cur = i
			return
		}
	}
	c.endpoints = append(c.endpoints, host)
	c.cur = len(c.endpoints) - 1
}

func escapeKey(k string) string {
	parts := strings.Split(k, "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return strings.Join(parts, "/")
}
