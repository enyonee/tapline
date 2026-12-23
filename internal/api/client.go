package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// ErrStaleRev is the API's 409 `stale_rev`: the connection changed or was removed; the listener closes it.
var ErrStaleRev = errors.New("stale_rev")

// HTTPError is a non-2xx answer; Retryable is true for 5xx, 429 and transport failures.
type HTTPError struct {
	Status    int
	Code      string
	Retryable bool
}

func (e *HTTPError) Error() string { return fmt.Sprintf("api answered %d %s", e.Status, e.Code) }

// Retryable reports whether a call may be repeated later.
func Retryable(err error) bool {
	var he *HTTPError
	if errors.As(err, &he) {
		return he.Retryable
	}
	return !errors.Is(err, ErrStaleRev) && !errors.Is(err, context.Canceled)
}

// Client signs and sends the listener's calls to the API.
type Client struct {
	base   *url.URL
	secret []byte
	http   *http.Client
	now    func() time.Time
}

// NewClient builds a client for the API base URL (inside the cluster, not through the guard).
func NewClient(base string, secret []byte) (*Client, error) {
	u, err := url.Parse(base)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("api base url %q is not absolute", base)
	}
	if len(secret) < MinSecretBytes {
		return nil, fmt.Errorf("the API signing secret must be at least %d bytes", MinSecretBytes)
	}
	return &Client{base: u, secret: secret, http: &http.Client{Timeout: 60 * time.Second, Transport: transport()}, now: time.Now}, nil
}

// apiConnections bounds the client's connections to the API and keeps as many idle: a call waits for a free
// connection instead of opening (and then closing into TIME_WAIT) a new one per event batch.
const apiConnections = 256

func transport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxConnsPerHost = apiConnections
	t.MaxIdleConns = apiConnections
	t.MaxIdleConnsPerHost = apiConnections
	t.IdleConnTimeout = 90 * time.Second
	return t
}

func (c *Client) call(ctx context.Context, method, path string, query url.Values, in, out any) error {
	var body []byte
	if in != nil {
		var err error
		if body, err = json.Marshal(in); err != nil {
			return err
		}
	}
	target := c.base.JoinPath(path)
	target.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, method, target.String(), bytes.NewReader(body))
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	Sign(c.secret, APIDomain, req, body, c.now())
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer closeBody(resp.Body)
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusNotModified {
		return errNoChange
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return answerError(resp.StatusCode, raw)
	}
	if out == nil || len(raw) == 0 {
		return nil
	}
	return json.Unmarshal(raw, out)
}

var errNoChange = errors.New("no change")

// closeBody reads what is left of an answer, so the connection goes back to the pool instead of being closed.
func closeBody(body io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(body, 1<<20))
	_ = body.Close()
}

func answerError(status int, raw []byte) error {
	var refusal struct {
		Code   string `json:"code"`
		Reason string `json:"reason"`
		Error  string `json:"error"`
	}
	_ = json.Unmarshal(raw, &refusal)
	code := refusal.Code
	if code == "" {
		code = refusal.Reason
	}
	if code == "" {
		code = refusal.Error
	}
	if status == http.StatusConflict && code == "stale_rev" {
		return ErrStaleRev
	}
	return &HTTPError{Status: status, Code: code, Retryable: status >= 500 || status == http.StatusTooManyRequests}
}

// Desired waits for a revision newer than rev; changed is false when the wait ended without one.
func (c *Client) Desired(ctx context.Context, rev int64) (state DesiredState, changed bool, err error) {
	query := url.Values{"rev": {strconv.FormatInt(rev, 10)}}
	err = c.call(ctx, http.MethodGet, DesiredPath, query, nil, &state)
	if errors.Is(err, errNoChange) {
		return DesiredState{}, false, nil
	}
	if err != nil {
		return DesiredState{}, false, err
	}
	return state, state.Rev != rev, nil
}

// Secrets reads the values of a live connection; never cached.
func (c *Client) Secrets(ctx context.Context, connection string, rev int64) (SecretsAnswer, error) {
	var out SecretsAnswer
	err := c.call(ctx, http.MethodPost, SecretsPath, nil, map[string]any{"connection": connection, "rev": rev}, &out)
	return out, err
}

// Events stores a batch with its state in one transaction.
func (c *Client) Events(ctx context.Context, req EventsRequest) (EventsAnswer, error) {
	var out EventsAnswer
	err := c.call(ctx, http.MethodPost, EventsPath, nil, req, &out)
	return out, err
}

// State persists state without events.
func (c *Client) State(ctx context.Context, req StateRequest) error {
	return accepted(c.call(ctx, http.MethodPost, StatePath, nil, req, nil))
}

// Status reports connection states.
func (c *Client) Status(ctx context.Context, req StatusRequest) error {
	return accepted(c.call(ctx, http.MethodPost, StatusPath, nil, req, nil))
}

// accepted takes 204 as success for a write: only the desired-state wait answers "no change".
func accepted(err error) error {
	if errors.Is(err, errNoChange) {
		return nil
	}
	return err
}
