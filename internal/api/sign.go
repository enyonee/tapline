package api

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Headers and clock window of the signature scheme shared with the receiver.
const (
	TimestampHeader  = "x-tapline-timestamp"
	SignatureHeader  = "x-tapline-signature"
	NonceHeader      = "x-tapline-nonce"
	ClockSkewSeconds = 300
	MinSecretBytes   = 32
)

var (
	timestampPattern = regexp.MustCompile(`^[1-9][0-9]{0,11}$`)
	signaturePattern = regexp.MustCompile(`^v1=([0-9a-f]{64})$`)
	// 16 random bytes, base64url without padding.
	noncePattern = regexp.MustCompile(`^[A-Za-z0-9_-]{22}$`)
)

// signature is HMAC-SHA256 over domain, seconds, nonce, method, path (without the query) and the body's SHA-256.
func signature(secret []byte, domain, seconds, nonce, method, path string, body []byte) []byte {
	digest := sha256.Sum256(body)
	signed := strings.Join([]string{domain, seconds, nonce, strings.ToUpper(method), path, hex.EncodeToString(digest[:])}, "\n")
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(signed))
	return mac.Sum(nil)
}

// Sign sets the signature headers of a request.
func Sign(secret []byte, domain string, req *http.Request, body []byte, now time.Time) {
	seconds := strconv.FormatInt(now.Unix(), 10)
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		panic("tapline: no randomness for a request nonce: " + err.Error())
	}
	nonce := base64.RawURLEncoding.EncodeToString(raw)
	req.Header.Set(TimestampHeader, seconds)
	req.Header.Set(NonceHeader, nonce)
	req.Header.Set(SignatureHeader, "v1="+hex.EncodeToString(signature(secret, domain, seconds, nonce, req.Method, req.URL.Path, body)))
}

// Valid checks the signature headers of a request within the clock window.
func Valid(secret []byte, domain string, req *http.Request, body []byte, now time.Time) bool {
	seconds := req.Header.Get(TimestampHeader)
	supplied := signaturePattern.FindStringSubmatch(req.Header.Get(SignatureHeader))
	nonce := req.Header.Get(NonceHeader)
	if !timestampPattern.MatchString(seconds) || !noncePattern.MatchString(nonce) || supplied == nil {
		return false
	}
	at, err := strconv.ParseInt(seconds, 10, 64)
	if err != nil {
		return false
	}
	skew := now.Unix() - at
	if skew < 0 {
		skew = -skew
	}
	if skew > ClockSkewSeconds {
		return false
	}
	want := signature(secret, domain, seconds, nonce, req.Method, req.URL.Path, body)
	got, err := hex.DecodeString(supplied[1])
	return err == nil && hmac.Equal(want, got)
}

// Replays remembers the nonces of accepted requests for the clock window: a captured signed request cannot be played
// again inside the time the signature is still valid.
type Replays struct {
	mu   sync.Mutex
	seen map[string]time.Time
}

// NewReplays starts empty.
func NewReplays() *Replays { return &Replays{seen: map[string]time.Time{}} }

// Fresh reports whether the request's nonce is new and remembers it; call it only after Valid.
func (r *Replays) Fresh(req *http.Request, now time.Time) bool {
	nonce := req.Header.Get(NonceHeader)
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, at := range r.seen {
		if now.Sub(at) > 2*ClockSkewSeconds*time.Second {
			delete(r.seen, key)
		}
	}
	if _, dup := r.seen[nonce]; dup {
		return false
	}
	r.seen[nonce] = now
	return true
}
