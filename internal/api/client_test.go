package api

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

var testSecret = []byte("0123456789abcdef0123456789abcdef")

// The vector is an independent HMAC over domain, seconds, nonce, method, path, body hash (see README, receiver
// protocol).
func TestSignatureMatchesTheAPI(t *testing.T) {
	body := []byte(`{"connection":"c1","rev":3}`)
	req := httptest.NewRequest(http.MethodPost, "http://api/secrets?x=1", bytes.NewReader(body))
	got := signature(testSecret, APIDomain, "1766000000", "AAAAAAAAAAAAAAAAAAAAAA", req.Method, req.URL.Path, body)
	if hex.EncodeToString(got) != "1468fae27171e1661de54290473c754aceab7acd63d507337ec1376113589149" {
		t.Fatalf("signature %x", got)
	}
	Sign(testSecret, APIDomain, req, body, time.Unix(1766000000, 0))
	if !Valid(testSecret, APIDomain, req, body, time.Unix(1766000100, 0)) {
		t.Fatal("own signature refused")
	}
	if Valid(testSecret, CommandDomain, req, body, time.Unix(1766000100, 0)) {
		t.Fatal("other domain accepted")
	}
	if Valid(testSecret, APIDomain, req, body, time.Unix(1766000301, 0)) {
		t.Fatal("outside the clock window accepted")
	}
	if Valid(testSecret, APIDomain, req, []byte(`{"connection":"c2","rev":3}`), time.Unix(1766000100, 0)) {
		t.Fatal("changed body accepted")
	}
}

// stubAPI answers like the API and checks every request's signature.
func stubAPI(t *testing.T, handle func(path string, body []byte) (int, any)) *Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !Valid(testSecret, APIDomain, r, body, time.Now()) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		status, out := handle(r.URL.Path+"?"+r.URL.RawQuery, body)
		w.WriteHeader(status)
		if out != nil {
			_ = json.NewEncoder(w).Encode(out)
		}
	}))
	t.Cleanup(srv.Close)
	c, err := NewClient(srv.URL, testSecret)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestClientCalls(t *testing.T) {
	c := stubAPI(t, func(path string, body []byte) (int, any) {
		switch path {
		case DesiredPath + "?rev=0":
			return 200, DesiredState{Rev: 2, Connections: []DesiredConnection{{ID: "c1", Rev: 1, Description: json.RawMessage(`{"transport":"sse"}`)}}}
		case DesiredPath + "?rev=2":
			return 204, nil
		case EventsPath + "?":
			var req EventsRequest
			_ = json.Unmarshal(body, &req)
			if req.Rev == 9 {
				return 409, map[string]string{"code": "stale_rev"}
			}
			if req.Rev == 5 {
				return 503, map[string]string{"code": "unavailable"}
			}
			return 200, EventsAnswer{Stored: len(req.Events)}
		}
		return 404, nil
	})
	ctx := context.Background()
	state, changed, err := c.Desired(ctx, 0)
	if err != nil || !changed || state.Connections[0].ID != "c1" {
		t.Fatalf("desired: %+v %v %v", state, changed, err)
	}
	if _, changed, err := c.Desired(ctx, 2); err != nil || changed {
		t.Fatalf("unchanged desired: %v %v", changed, err)
	}
	answer, err := c.Events(ctx, EventsRequest{Connection: "c1", Rev: 1, Events: []Event{{ID: "e1"}}})
	if err != nil || answer.Stored != 1 {
		t.Fatalf("events: %+v %v", answer, err)
	}
	if _, err := c.Events(ctx, EventsRequest{Connection: "c1", Rev: 9}); !errors.Is(err, ErrStaleRev) || Retryable(err) {
		t.Fatalf("stale rev: %v", err)
	}
	if _, err := c.Events(ctx, EventsRequest{Connection: "c1", Rev: 5}); err == nil || !Retryable(err) {
		t.Fatalf("5xx must be retryable: %v", err)
	}
}

func TestClientRefusesShortSecret(t *testing.T) {
	if _, err := NewClient("http://api", []byte("short")); err == nil {
		t.Fatal("short secret accepted")
	}
}

// The nonce is signed; a missing, malformed or swapped nonce fails.
func TestSignatureCoversNonce(t *testing.T) {
	body := []byte(`{"connection":"c1","rev":3}`)
	at := time.Unix(1766000000, 0)
	req, _ := http.NewRequest(http.MethodPost, "http://api/v1/x", bytes.NewReader(body))
	Sign(testSecret, APIDomain, req, body, at)
	nonce := req.Header.Get(NonceHeader)
	if len(nonce) != 22 {
		t.Fatalf("nonce %q", nonce)
	}
	other, _ := http.NewRequest(http.MethodPost, "http://api/v1/x", bytes.NewReader(body))
	Sign(testSecret, APIDomain, other, body, at)
	if other.Header.Get(NonceHeader) == nonce {
		t.Fatal("a nonce repeated")
	}
	swapped := req.Clone(context.Background())
	swapped.Header.Set(NonceHeader, other.Header.Get(NonceHeader))
	missing := req.Clone(context.Background())
	missing.Header.Del(NonceHeader)
	for name, r := range map[string]*http.Request{"swapped": swapped, "missing": missing} {
		if Valid(testSecret, APIDomain, r, body, at) {
			t.Fatalf("%s nonce accepted", name)
		}
	}
	if !Valid(testSecret, APIDomain, req, body, at) {
		t.Fatal("the signed request must pass")
	}
}
