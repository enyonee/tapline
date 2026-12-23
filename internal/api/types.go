// Package api is the listener's side of the receiver protocol: the client the
// listener calls and the HMAC scheme both directions share.
package api

import "encoding/json"

// Paths (relative to TAPLINE_API_URL) and signature domains of the receiver protocol.
const (
	APIDomain     = "tapline:v1"
	CommandDomain = "tapline-command:v1"
	DesiredPath   = "/desired"
	SecretsPath   = "/secrets"
	EventsPath    = "/events"
	StatePath     = "/state"
	StatusPath    = "/status"
	ValidatePath  = "/v1/validate"
	TestPath      = "/v1/test"
	SendPath      = "/v1/send"

	DesiredWaitSeconds = 30
	EventsBatchLimit   = 100
	EventsBatchBytes   = 1024 * 1024
	// EventMaxBytes is the API's limit of one event (the serialised CloudEvent).
	EventMaxBytes    = 1024 * 1024
	StatusMinSeconds = 5
)

// Event is a CloudEvents 1.0 event.
type Event struct {
	SpecVersion     string         `json:"specversion"`
	ID              string         `json:"id"`
	Source          string         `json:"source"`
	Type            string         `json:"type"`
	Subject         string         `json:"subject,omitempty"`
	Time            string         `json:"time"`
	DataContentType string         `json:"datacontenttype,omitempty"`
	Data            map[string]any `json:"data"`
	// Files are the event's attachments; the receiver decides how to store them.
	Files []File `json:"files,omitempty"`
}

// File is one attachment of an event: the content as base64, or only its metadata and why.
type File struct {
	Name        string `json:"name"`
	ContentType string `json:"contentType"`
	Bytes       int64  `json:"bytes"`
	Content     string `json:"content,omitempty"`
	Omitted     string `json:"omitted,omitempty"`
}

// DesiredConnection is one connection the listener must hold.
type DesiredConnection struct {
	ID          string          `json:"id"`
	TenantID    string          `json:"tenantId"`
	Rev         int64           `json:"rev"`
	Description json.RawMessage `json:"description"`
	SecretNames []string        `json:"secretNames"`
	State       map[string]any  `json:"state"`
	// CreatedAt is when the owner created the connection (RFC 3339); empty from an older API.
	CreatedAt string `json:"createdAt,omitempty"`
	// TenantListenerLimit is how many live listener connections the API lets the tenant have; nil (an older API)
	// falls back to TAPLINE_CONNECTIONS_PER_TENANT.
	TenantListenerLimit *int `json:"tenantListenerLimit,omitempty"`
}

// DesiredState is the answer of the desired-state long poll.
type DesiredState struct {
	Rev         int64               `json:"rev"`
	Connections []DesiredConnection `json:"connections"`
}

// SecretsAnswer carries the values of one live connection.
type SecretsAnswer struct {
	Secrets map[string]string `json:"secrets"`
}

// EventsRequest is a batch with the state after it.
type EventsRequest struct {
	Connection string         `json:"connection"`
	Rev        int64          `json:"rev"`
	Events     []Event        `json:"events"`
	StateAfter map[string]any `json:"stateAfter"`
}

// EventsAnswer counts what the API did with the batch.
type EventsAnswer struct {
	Stored    int `json:"stored"`
	Duplicate int `json:"duplicate"`
	Deferred  int `json:"deferred"`
}

// StateRequest persists state without events.
type StateRequest struct {
	Connection string         `json:"connection"`
	Rev        int64          `json:"rev"`
	State      map[string]any `json:"state"`
}

// LastError is the latest failure of a connection.
type LastError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	At      string `json:"at"`
}

// Status is one connection's state as the listener reports it.
type Status struct {
	Connection         string     `json:"connection"`
	Status             string     `json:"status"`
	Since              string     `json:"since"`
	LastEventAt        *string    `json:"lastEventAt"`
	LastError          *LastError `json:"lastError"`
	ReconnectsLastHour int        `json:"reconnectsLastHour"`
	EventsLastHour     int        `json:"eventsLastHour"`
}

// StatusRequest reports several connections at once.
type StatusRequest struct {
	Statuses []Status `json:"statuses"`
}

// Send is a frame through a held session.
type Send struct {
	JSON  any    `json:"json,omitempty"`
	Text  string `json:"text,omitempty"`
	Topic string `json:"topic,omitempty"`
}

// SendRequest is `/v1/send`.
type SendRequest struct {
	Connection string `json:"connection"`
	Rev        int64  `json:"rev"`
	RequestID  string `json:"requestId"`
	Payload    Send   `json:"payload"`
}

// SendAnswer is the outcome of a send.
type SendAnswer struct {
	Outcome string `json:"outcome"`
	Detail  string `json:"detail,omitempty"`
}

// ValidateRequest is `/v1/validate`.
type ValidateRequest struct {
	Description json.RawMessage `json:"description"`
	SecretNames []string        `json:"secretNames"`
}

// TestRequest is `/v1/test`.
type TestRequest struct {
	Description json.RawMessage   `json:"description"`
	Secrets     map[string]string `json:"secrets"`
}

// TestStep is one step of a dry run.
type TestStep struct {
	Step   string `json:"step"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
}

// TestAnswer is the dry run's result.
type TestAnswer struct {
	OK     bool       `json:"ok"`
	Steps  []TestStep `json:"steps"`
	Sample []Event    `json:"sample"`
}
