// Package netguard keeps every outgoing connection of the listener on public internet addresses (SSRF protection).
//
// The address is checked after name resolution on every dial, so a name that later resolves to a private address, a
// redirect and a `resume_url` from the source are all refused the same way. Proxies from the environment are ignored.
package netguard

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Error codes shared with the description issues and the connection status.
const (
	CodeNotPublic     = "url_not_public"
	CodeScheme        = "url_scheme_not_allowed"
	CodePort          = "port_not_allowed"
	CodeDNSFailed     = "dns_failed"
	maxRedirects      = 5
	defaultDialTimout = 15 * time.Second
)

// DefaultPorts are the ports a listener may dial.
var DefaultPorts = []int{443, 993, 8443, 8883}

// IMAPStartTLSPort is the one extra port, and only for an IMAP listener that upgrades with STARTTLS: the
// plaintext greeting is protected by the mandatory upgrade.
const IMAPStartTLSPort = 143

// Error is a refused address; Code is one of the constants above.
type Error struct {
	Code   string
	Detail string
}

func (e *Error) Error() string { return e.Code + ": " + e.Detail }

// AsError extracts a guard refusal from an error chain.
func AsError(err error) (*Error, bool) {
	var ge *Error
	ok := errors.As(err, &ge)
	return ge, ok
}

// Guard decides which addresses the listener may reach.
type Guard struct {
	ports  map[int]bool
	deny   []netip.Prefix
	lookup func(ctx context.Context, host string) ([]netip.Addr, error)
	// allowPrivate and roots are for tests only: they are never read from the environment.
	allowPrivate bool
	roots        *x509.CertPool
}

// Option tunes a guard.
type Option func(*Guard)

// WithDeny adds prefixes to refuse (cluster pod and service ranges).
func WithDeny(prefixes ...netip.Prefix) Option {
	return func(g *Guard) { g.deny = append(g.deny, prefixes...) }
}

// WithPorts replaces the port allowlist.
func WithPorts(ports ...int) Option {
	return func(g *Guard) {
		g.ports = map[int]bool{}
		for _, p := range ports {
			g.ports[p] = true
		}
	}
}

// WithLookup replaces name resolution of Resolve (validation); dials resolve on their own and check in Control.
func WithLookup(lookup func(ctx context.Context, host string) ([]netip.Addr, error)) Option {
	return func(g *Guard) { g.lookup = lookup }
}

// WithRootsForTests trusts a test server's certificate.
func WithRootsForTests(roots *x509.CertPool) Option { return func(g *Guard) { g.roots = roots } }

// TLSConfig verifies the server name against the system roots (or the test roots).
func (g *Guard) TLSConfig(serverName string) *tls.Config {
	return &tls.Config{ServerName: serverName, RootCAs: g.roots, MinVersion: tls.VersionTLS12}
}

// AllowPrivateForTests lets tests dial loopback stubs; production code never uses it.
func AllowPrivateForTests() Option { return func(g *Guard) { g.allowPrivate = true } }

// New builds a guard with the default ports.
func New(opts ...Option) *Guard {
	g := &Guard{lookup: func(ctx context.Context, host string) ([]netip.Addr, error) {
		return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	}}
	WithPorts(DefaultPorts...)(g)
	for _, opt := range opts {
		opt(g)
	}
	return g
}

// plaintext lets tests reach stubs without TLS; it is used only with AllowPrivateForTests.
var plaintext = map[string]string{"ws": "ws", "http": "http", "mqtt": "mqtt", "tcp": "tcp", "imap": "imap"}

var blockedNames = []string{"localhost", "metadata.google.internal"}
var blockedSuffixes = []string{".localhost", ".local", ".internal", ".cluster.local", ".svc", ".home.arpa", ".lan"}

// CheckURL checks the scheme, the port and a literal or well-known private host; names are checked when dialled.
func (g *Guard) CheckURL(u *url.URL, schemes ...string) error {
	scheme := strings.ToLower(u.Scheme)
	if g.allowPrivate {
		schemes = append(schemes, plaintext[scheme])
	}
	if !contains(schemes, scheme) {
		return &Error{Code: CodeScheme, Detail: fmt.Sprintf("scheme %q, allowed: %s", u.Scheme, strings.Join(schemes, ", "))}
	}
	if u.User != nil {
		return &Error{Code: CodeScheme, Detail: "credentials in the address are not allowed, use headers or secrets"}
	}
	port := u.Port()
	if port == "" {
		port = strconv.Itoa(defaultPort(scheme))
	}
	if err := g.CheckPort(port); err != nil {
		return err
	}
	return g.CheckHostName(u.Hostname())
}

// CheckPort refuses a port outside the allowlist.
func (g *Guard) CheckPort(port string) error {
	n, err := strconv.Atoi(port)
	if g.allowPrivate && err == nil {
		return nil
	}
	if err != nil || !g.ports[n] {
		return &Error{Code: CodePort, Detail: fmt.Sprintf("port %s, allowed: %s", port, g.portList())}
	}
	return nil
}

func (g *Guard) portList() string {
	var out []string
	for _, p := range DefaultPorts {
		if g.ports[p] {
			out = append(out, strconv.Itoa(p))
		}
	}
	return strings.Join(out, ", ")
}

// CheckHostName refuses an IP literal outside the public internet and names that only exist inside networks.
func (g *Guard) CheckHostName(host string) error {
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	if host == "" {
		return &Error{Code: CodeNotPublic, Detail: "empty host"}
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		return g.CheckAddr(addr)
	}
	if g.allowPrivate {
		return nil
	}
	if contains(blockedNames, host) || !strings.Contains(host, ".") {
		return &Error{Code: CodeNotPublic, Detail: fmt.Sprintf("host %q is not a public name", host)}
	}
	for _, suffix := range blockedSuffixes {
		if strings.HasSuffix(host, suffix) {
			return &Error{Code: CodeNotPublic, Detail: fmt.Sprintf("host %q is not a public name", host)}
		}
	}
	return nil
}

// Resolve checks the name and every address it resolves to.
func (g *Guard) Resolve(ctx context.Context, host string) ([]netip.Addr, error) {
	if err := g.CheckHostName(host); err != nil {
		return nil, err
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		return []netip.Addr{addr}, nil
	}
	addrs, err := g.lookup(ctx, host)
	if err != nil || len(addrs) == 0 {
		return nil, &Error{Code: CodeDNSFailed, Detail: fmt.Sprintf("host %q does not resolve", host)}
	}
	for _, addr := range addrs {
		if err := g.CheckAddr(addr); err != nil {
			return nil, &Error{Code: CodeNotPublic, Detail: fmt.Sprintf("host %q resolves to a non-public address", host)}
		}
	}
	return addrs, nil
}

// CheckAddr refuses anything but a global unicast address on the public internet.
func (g *Guard) CheckAddr(addr netip.Addr) error {
	if g.allowPrivate {
		return nil
	}
	if !publicAddr(addr) {
		return &Error{Code: CodeNotPublic, Detail: fmt.Sprintf("address %s is not public", addr)}
	}
	for _, prefix := range g.deny {
		if prefix.Contains(addr.Unmap()) {
			return &Error{Code: CodeNotPublic, Detail: fmt.Sprintf("address %s is inside the cluster", addr)}
		}
	}
	return nil
}

// DialContext resolves once, checks every address and dials exactly the checked addresses, so a rebinding name
// cannot swap the address between the check and the connect; the Control hook checks the socket address again.
func (g *Guard) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return g.dial(ctx, network, address, false)
}

// DialIMAP is DialContext for a mailbox: port 143 is open only when starttls is true.
func (g *Guard) DialIMAP(ctx context.Context, address string, starttls bool) (net.Conn, error) {
	return g.dial(ctx, "tcp", address, starttls)
}

func (g *Guard) dial(ctx context.Context, network, address string, imapStartTLS bool) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	if !(imapStartTLS && port == strconv.Itoa(IMAPStartTLSPort)) {
		if err := g.CheckPort(port); err != nil {
			return nil, err
		}
	}
	addrs, err := g.Resolve(ctx, host)
	if err != nil {
		return nil, err
	}
	dialer := &net.Dialer{Timeout: defaultDialTimout, Control: g.controlFor(imapStartTLS)}
	var last error
	for _, addr := range addrs {
		conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(addr.String(), port))
		if err == nil {
			return conn, nil
		}
		if ge, ok := AsError(err); ok {
			return nil, ge
		}
		last = err
	}
	return nil, last
}

func (g *Guard) control(network, address string, c syscall.RawConn) error {
	return g.controlFor(false)(network, address, c)
}

// controlFor is the socket hook; port 143 passes only for an IMAP dial that upgrades with STARTTLS.
func (g *Guard) controlFor(imapStartTLS bool) func(network, address string, c syscall.RawConn) error {
	return func(_, address string, _ syscall.RawConn) error {
		addrPort, err := netip.ParseAddrPort(address)
		if err != nil {
			return &Error{Code: CodeNotPublic, Detail: "unparsable address"}
		}
		if !(imapStartTLS && int(addrPort.Port()) == IMAPStartTLSPort) {
			if err := g.CheckPort(strconv.Itoa(int(addrPort.Port()))); err != nil {
				return err
			}
		}
		return g.CheckAddr(addrPort.Addr())
	}
}

// HTTPClient returns a client that dials through the guard, ignores proxies and checks each redirect.
func (g *Guard) HTTPClient(timeout time.Duration) *http.Client {
	transport := g.transport(timeout)
	transport.ForceAttemptHTTP2 = true
	return &http.Client{Transport: transport, Timeout: timeout, CheckRedirect: g.checkRedirect}
}

// WebsocketClient is an HTTP/1.1 client for the websocket upgrade; it has no overall timeout because the connection
// outlives the handshake.
func (g *Guard) WebsocketClient() *http.Client {
	transport := g.transport(30 * time.Second)
	transport.TLSNextProto = map[string]func(string, *tls.Conn) http.RoundTripper{}
	return &http.Client{Transport: transport, CheckRedirect: g.checkRedirect}
}

func (g *Guard) transport(headerTimeout time.Duration) *http.Transport {
	return &http.Transport{
		Proxy:                 nil,
		DialContext:           g.DialContext,
		MaxIdleConnsPerHost:   2,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: headerTimeout,
		TLSClientConfig:       &tls.Config{RootCAs: g.roots, MinVersion: tls.VersionTLS12},
	}
}

func (g *Guard) checkRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= maxRedirects {
		return fmt.Errorf("more than %d redirects", maxRedirects)
	}
	return g.CheckURL(req.URL, "https", "wss")
}

func defaultPort(scheme string) int {
	switch scheme {
	case "imaps":
		return 993
	case "mqtts":
		return 8883
	case "http", "ws":
		return 80
	}
	return 443
}

func contains(list []string, s string) bool {
	for _, item := range list {
		if item == s {
			return true
		}
	}
	return false
}
