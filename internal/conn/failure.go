// Package conn holds what every transport of one connection shares: its description, secrets, state, the sink that
// stores events in the API, the status it reports and the failures it ends with.
package conn

import (
	"errors"
	"fmt"
)

// Error codes of the receiver protocol.
const (
	CodeDNSFailed       = "dns_failed"
	CodeNotPublic       = "url_not_public"
	CodeTLSFailed       = "tls_failed"
	CodeAuthRejected    = "auth_rejected"
	CodeClosedBySource  = "closed_by_source"
	CodeBootstrapFailed = "bootstrap_failed"
	CodeCELRuntime      = "cel_runtime_error"
	CodeRateLimited     = "rate_limited_by_source"
	CodeHeartbeatMissed = "heartbeat_missed"
	CodeMessageTooLarge = "message_too_large"
	CodeBufferFull      = "buffer_full"
	CodeUIDValidity     = "uidvalidity_changed"
	CodeConnectionLimit = "connection_limit"
)

// Failure ends a connection attempt; a fatal one stops reconnecting until the description or secrets change.
type Failure struct {
	Code    string
	Message string
	Fatal   bool
	// RetryAfter is the source's own wait (429 Retry-After), zero when it gave none.
	RetryAfterSeconds int
}

func (f *Failure) Error() string { return f.Code + ": " + f.Message }

// Fail builds a retryable failure.
func Fail(code, format string, args ...any) *Failure {
	return &Failure{Code: code, Message: fmt.Sprintf(format, args...)}
}

// Fatal builds a failure that stops reconnecting.
func Fatal(code, format string, args ...any) *Failure {
	return &Failure{Code: code, Message: fmt.Sprintf(format, args...), Fatal: true}
}

// AsFailure extracts a failure; any other error becomes a retryable `closed_by_source`.
func AsFailure(err error) *Failure {
	var f *Failure
	if errors.As(err, &f) {
		return f
	}
	return &Failure{Code: CodeClosedBySource, Message: err.Error()}
}
