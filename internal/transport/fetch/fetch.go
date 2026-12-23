// Package fetch sends the description's HTTP requests through the guard and maps answers and dial errors to
// connection failures; the websocket bootstrap, the poll and SSE share it.
package fetch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/desc"
	"github.com/enyonee/tapline/internal/expr"
	"github.com/enyonee/tapline/internal/netguard"
)

// Request sends a description's HTTP request through the guard and decodes the JSON answer.
func Request(ctx context.Context, env *conn.Env, r desc.Request, vars expr.Vars) (any, error) {
	req, err := BuildRequest(ctx, env, r, vars)
	if err != nil {
		return nil, err
	}
	resp, err := env.Guard.HTTPClient(timeoutOf(ctx)).Do(req)
	if err != nil {
		return nil, DialFailure(env, err, conn.CodeBootstrapFailed)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, desc.MessageLimitBytes+1))
	if err != nil {
		return nil, conn.Fail(conn.CodeBootstrapFailed, "reading the answer: %s", env.Redact(err.Error()))
	}
	if f := StatusFailure(resp); f != nil {
		return nil, f
	}
	if len(raw) > desc.MessageLimitBytes {
		return nil, conn.Fail(conn.CodeMessageTooLarge, "the answer is larger than %d bytes", desc.MessageLimitBytes)
	}
	out, err := expr.DecodeJSON(raw)
	if err != nil {
		return nil, conn.Fail(conn.CodeBootstrapFailed, "the answer is not JSON")
	}
	return out, nil
}

// BuildRequest renders the address, headers and body; the address is checked by the guard.
func BuildRequest(ctx context.Context, env *conn.Env, r desc.Request, vars expr.Vars) (*http.Request, error) {
	address, err := r.URL.String(vars)
	if err != nil {
		return nil, conn.Fatal(conn.CodeCELRuntime, "request.url: %s", env.Redact(err.Error()))
	}
	var body io.Reader
	if r.Body != nil {
		value, err := r.Body.Render(vars)
		if err != nil {
			return nil, conn.Fail(conn.CodeCELRuntime, "request.body: %s", env.Redact(err.Error()))
		}
		raw, _ := json.Marshal(value)
		body = strings.NewReader(string(raw))
	}
	req, err := http.NewRequestWithContext(ctx, r.Method, address, body)
	if err != nil {
		return nil, conn.Fatal(conn.CodeNotPublic, "request.url is not an address")
	}
	if err := env.Guard.CheckURL(req.URL, "https"); err != nil {
		return nil, DialFailure(env, err, conn.CodeClosedBySource)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for name, t := range r.Headers {
		value, err := t.String(vars)
		if err != nil {
			return nil, conn.Fail(conn.CodeCELRuntime, "request.headers.%s: %s", name, env.Redact(err.Error()))
		}
		req.Header.Set(name, value)
	}
	return req, nil
}

// StatusFailure maps an HTTP answer to a failure: 401/403 stop reconnecting, 429 waits.
func StatusFailure(resp *http.Response) *conn.Failure {
	switch {
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		return conn.Fatal(conn.CodeAuthRejected, "the source answered %d", resp.StatusCode)
	case resp.StatusCode == http.StatusTooManyRequests:
		f := conn.Fail(conn.CodeRateLimited, "the source answered 429")
		f.RetryAfterSeconds = retryAfter(resp.Header.Get("Retry-After"))
		return f
	case resp.StatusCode >= 300:
		return conn.Fail(conn.CodeClosedBySource, "the source answered %d", resp.StatusCode)
	}
	return nil
}

// DialFailure maps a dial error; a refused address stops reconnecting until the description changes.
func DialFailure(env *conn.Env, err error, fallback string) *conn.Failure {
	if ge, ok := netguard.AsError(err); ok {
		if ge.Code == netguard.CodeDNSFailed {
			return conn.Fail(conn.CodeDNSFailed, "%s", env.Redact(ge.Detail))
		}
		return conn.Fatal(conn.CodeNotPublic, "%s: %s", ge.Code, env.Redact(ge.Detail))
	}
	var f *conn.Failure
	if errors.As(err, &f) {
		return f
	}
	text := env.Redact(err.Error())
	if strings.Contains(text, "tls:") || strings.Contains(text, "x509:") {
		return conn.Fail(conn.CodeTLSFailed, "%s", text)
	}
	return conn.Fail(fallback, "%s", text)
}

func retryAfter(header string) int {
	var n int
	if _, err := fmt.Sscanf(header, "%d", &n); err != nil || n < 0 {
		return 0
	}
	return n
}

func timeoutOf(ctx context.Context) time.Duration {
	if deadline, ok := ctx.Deadline(); ok {
		return time.Until(deadline)
	}
	return 60 * time.Second
}
