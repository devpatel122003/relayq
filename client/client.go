// Package client is a small Go client for the RelayQ HTTP API.
//
// Submit retries connection failures and 502/503/504 responses with the same
// idempotency key, so a retry after a lost response returns the original job
// instead of creating a second one.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"time"
)

// Error is a typed API error. Code is one of: invalid_request,
// payload_too_large, conflict, not_found, already_finished, not_dead,
// confirmation_required, unavailable, internal.
type Error struct {
	Status  int
	Code    string
	Message string
}

func (e *Error) Error() string { return fmt.Sprintf("relayq: %d %s: %s", e.Status, e.Code, e.Message) }

// ErrTimeout is returned by Wait when the job is not finished in time.
var ErrTimeout = errors.New("relayq: timed out waiting for job")

// IsCode reports whether err is an *Error with the given code.
func IsCode(err error, code string) bool {
	var e *Error
	return errors.As(err, &e) && e.Code == code
}

// Client talks to one RelayQ API.
type Client struct {
	BaseURL    string
	HTTP       *http.Client
	MaxRetries int // for Submit; default 4
}

// New returns a client with a 10 s per-request timeout.
func New(baseURL string) *Client {
	return &Client{BaseURL: baseURL, HTTP: &http.Client{Timeout: 10 * time.Second}, MaxRetries: 4}
}

// SubmitRequest is a new job. Key is the idempotency key: derive it from the
// business operation (for example "order-42"), never from a random value per
// attempt.
type SubmitRequest struct {
	Queue       string          `json:"queue"`
	Key         string          `json:"key"`
	Payload     json.RawMessage `json:"payload"`
	Priority    int             `json:"priority,omitempty"`
	DelayMS     int64           `json:"delay_ms,omitempty"`
	MaxAttempts int             `json:"max_attempts,omitempty"`
}

// SubmitResult is the job ID; Created is false when the key already existed.
type SubmitResult struct {
	ID      int64  `json:"id"`
	Created bool   `json:"created"`
	Status  string `json:"status"`
}

// Job is the subset of job fields clients usually need.
type Job struct {
	ID              int64           `json:"id"`
	Queue           string          `json:"queue"`
	Key             string          `json:"key"`
	Status          string          `json:"status"`
	Attempts        int             `json:"attempts"`
	AttemptSeq      int             `json:"attempt_seq"`
	MaxAttempts     int             `json:"max_attempts"`
	CancelRequested bool            `json:"cancel_requested"`
	LastError       *string         `json:"last_error,omitempty"`
	Progress        json.RawMessage `json:"progress,omitempty"`
}

// Terminal reports whether the job is finished.
func (j Job) Terminal() bool {
	return j.Status == "succeeded" || j.Status == "dead" || j.Status == "cancelled"
}

func (c *Client) do(ctx context.Context, method, path string, body any, out any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, rd)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	if err != nil {
		return err
	}
	if res.StatusCode >= 300 {
		var e struct {
			Error struct{ Code, Message string } `json:"error"`
		}
		_ = json.Unmarshal(data, &e)
		if e.Error.Code == "" {
			e.Error.Code = map[int]string{404: "not_found", 413: "payload_too_large", 502: "unavailable", 503: "unavailable", 504: "unavailable"}[res.StatusCode]
			if e.Error.Code == "" {
				e.Error.Code = "http_" + strconv.Itoa(res.StatusCode)
			}
			e.Error.Message = http.StatusText(res.StatusCode)
		}
		return &Error{Status: res.StatusCode, Code: e.Error.Code, Message: e.Error.Message}
	}
	if out != nil {
		return json.Unmarshal(data, out)
	}
	return nil
}

func retryable(err error) bool {
	var e *Error
	if errors.As(err, &e) {
		return e.Status == 502 || e.Status == 503 || e.Status == 504
	}
	return err != nil && !errors.Is(err, context.Canceled)
}

// Submit enqueues a job, retrying transient failures with the same key.
func (c *Client) Submit(ctx context.Context, r SubmitRequest) (SubmitResult, error) {
	var out SubmitResult
	var err error
	for try := 0; ; try++ {
		err = c.do(ctx, http.MethodPost, "/jobs", r, &out)
		if err == nil || !retryable(err) || try >= c.MaxRetries || ctx.Err() != nil {
			return out, err
		}
		d := time.Duration(100<<try) * time.Millisecond
		d = d/2 + time.Duration(rand.Int64N(int64(d/2)+1))
		select {
		case <-ctx.Done():
			return out, ctx.Err()
		case <-time.After(d):
		}
	}
}

// Get returns a job.
func (c *Client) Get(ctx context.Context, id int64) (Job, error) {
	var j Job
	err := c.do(ctx, http.MethodGet, "/jobs/"+strconv.FormatInt(id, 10), nil, &j)
	return j, err
}

// Cancel cancels a queued job or asks a running one to stop. A finished job
// returns an *Error with code already_finished.
func (c *Client) Cancel(ctx context.Context, id int64) (string, error) {
	var out struct{ Status string }
	err := c.do(ctx, http.MethodPost, "/jobs/"+strconv.FormatInt(id, 10)+"/cancel", nil, &out)
	return out.Status, err
}

// Wait polls until the job is terminal or timeout passes (ErrTimeout).
func (c *Client) Wait(ctx context.Context, id int64, timeout time.Duration) (Job, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	delay := 100 * time.Millisecond
	for {
		j, err := c.Get(ctx, id)
		if err == nil && j.Terminal() {
			return j, nil
		}
		if err != nil && !retryable(err) {
			return j, err
		}
		select {
		case <-ctx.Done():
			return j, ErrTimeout
		case <-time.After(delay):
		}
		delay = min(delay*2, 2*time.Second)
	}
}
