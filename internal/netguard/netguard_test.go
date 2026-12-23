package netguard

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"testing"
	"time"
)

func codeOf(t *testing.T, err error) string {
	t.Helper()
	if err == nil {
		return ""
	}
	ge, ok := AsError(err)
	if !ok {
		t.Fatalf("not a guard error: %v", err)
	}
	return ge.Code
}

// Private, loopback, link-local, cloud metadata and cluster addresses are refused.
func TestCheckAddrRefusesNonPublic(t *testing.T) {
	g := New(WithDeny(netip.MustParsePrefix("203.0.114.0/24")))
	for _, addr := range []string{
		"127.0.0.1", "10.1.2.3", "172.16.0.1", "192.168.1.1", "169.254.169.254", "100.64.0.1", "0.0.0.0",
		"::1", "fe80::1", "fd00:ec2::254", "fc00::1", "::ffff:10.0.0.1", "64:ff9b::a00:1", "2002:a00:1::1",
		"224.0.0.1", "203.0.114.7",
	} {
		if code := codeOf(t, g.CheckAddr(netip.MustParseAddr(addr))); code != CodeNotPublic {
			t.Errorf("%s: code %q, want %q", addr, code, CodeNotPublic)
		}
	}
	for _, addr := range []string{"1.1.1.1", "8.8.8.8", "2606:4700:4700::1111"} {
		if err := g.CheckAddr(netip.MustParseAddr(addr)); err != nil {
			t.Errorf("%s refused: %v", addr, err)
		}
	}
}

func TestCheckURLSchemePortAndNames(t *testing.T) {
	g := New()
	cases := map[string]string{
		"wss://gateway.discord.gg/?v=10":          "",
		"https://api.telegram.org/bot/getUpdates": "",
		"http://example.com/":                     CodeScheme,
		"wss://example.com:9000/":                 CodePort,
		"wss://user:pw@example.com/":              CodeScheme,
		"wss://localhost/":                        CodeNotPublic,
		"wss://api.default.svc.cluster.local/":    CodeNotPublic,
		"wss://metadata.google.internal/":         CodeNotPublic,
		"wss://169.254.169.254/":                  CodeNotPublic,
		"wss://[::1]/":                            CodeNotPublic,
		"wss://intranet/":                         CodeNotPublic,
	}
	for raw, want := range cases {
		u, _ := url.Parse(raw)
		if code := codeOf(t, g.CheckURL(u, "wss", "https")); code != want {
			t.Errorf("%s: code %q, want %q", raw, code, want)
		}
	}
}

// A name that resolves to a private address is refused at validation.
func TestResolveRefusesNameToPrivate(t *testing.T) {
	g := New(WithLookup(func(context.Context, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("1.2.3.4"), netip.MustParseAddr("10.0.0.5")}, nil
	}))
	_, err := g.Resolve(context.Background(), "rebind.example.com")
	if code := codeOf(t, err); code != CodeNotPublic {
		t.Fatalf("code %q, want %q", code, CodeNotPublic)
	}
}

// A name that changed to a private address after registration is refused on the dial itself.
func TestDialControlRefusesResolvedPrivateAddress(t *testing.T) {
	g := New()
	if code := codeOf(t, g.control("tcp", "10.0.0.5:443", nil)); code != CodeNotPublic {
		t.Fatalf("code %q, want %q", code, CodeNotPublic)
	}
	if code := codeOf(t, g.control("tcp", "1.2.3.4:22", nil)); code != CodePort {
		t.Fatalf("code %q, want %q", code, CodePort)
	}
	if err := g.control("tcp", "1.2.3.4:443", nil); err != nil {
		t.Fatalf("public address refused: %v", err)
	}
}

func TestDialRefusesLoopbackStub(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	_, port, _ := strings.Cut(strings.TrimPrefix(srv.URL, "http://"), ":")
	g := New(WithPorts(443, mustAtoi(port)))
	_, err := g.DialContext(context.Background(), "tcp", "127.0.0.1:"+port)
	if code := codeOf(t, err); code != CodeNotPublic {
		t.Fatalf("code %q, want %q", code, CodeNotPublic)
	}
}

// A redirect to a private address is refused before it is followed.
func TestHTTPClientRefusesRedirectToPrivate(t *testing.T) {
	g := New()
	client := g.HTTPClient(0)
	req := &http.Request{URL: mustURL("https://10.0.0.1/")}
	if code := codeOf(t, client.CheckRedirect(req, nil)); code != CodeNotPublic {
		t.Fatalf("code %q, want %q", code, CodeNotPublic)
	}
	req = &http.Request{URL: mustURL("http://example.com/")}
	if code := codeOf(t, client.CheckRedirect(req, nil)); code != CodeScheme {
		t.Fatalf("code %q, want %q", code, CodeScheme)
	}
}

func mustURL(raw string) *url.URL {
	u, err := url.Parse(raw)
	if err != nil {
		panic(err)
	}
	return u
}

func mustAtoi(s string) int {
	n := 0
	for _, c := range s {
		n = n*10 + int(c-'0')
	}
	return n
}

// Port 143 is open for a mailbox only with STARTTLS; the address checks still apply after the port check.
func TestDialIMAPOpensPort143OnlyForStartTLS(t *testing.T) {
	g := New()
	_, err := g.DialIMAP(context.Background(), "127.0.0.1:143", false)
	if code := codeOf(t, err); code != CodePort {
		t.Fatalf("plain 143: code %q, want %q", code, CodePort)
	}
	_, err = g.DialIMAP(context.Background(), "127.0.0.1:143", true)
	if code := codeOf(t, err); code != CodeNotPublic {
		t.Fatalf("starttls 143: code %q, want %q (the port passes, the address is judged)", code, CodeNotPublic)
	}
	_, err = g.DialIMAP(context.Background(), "127.0.0.1:144", true)
	if code := codeOf(t, err); code != CodePort {
		t.Fatalf("starttls 144: code %q, want %q", code, CodePort)
	}
}

// A public address with STARTTLS on 143 must pass the port check in the socket hook too (it used to refuse with
// port_not_allowed); the connect itself may fail on the network, but never with a guard port refusal.
func TestDialIMAPStartTLSPublicAddressPassesControlHook(t *testing.T) {
	g := New(WithLookup(func(context.Context, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, err := g.DialIMAP(ctx, "mail.example.com:143", true)
	if ge, ok := AsError(err); ok && ge.Code == CodePort {
		t.Fatalf("starttls 143 on a public address refused by the socket hook: %v", err)
	}
	_, err = g.DialContext(ctx, "tcp", "mail.example.com:143")
	if code := codeOf(t, err); code != CodePort {
		t.Fatalf("plain dial to 143: code %q, want %q", code, CodePort)
	}
}

func TestIPv4CompatibleAndLocalNAT64AreNotPublic(t *testing.T) {
	for _, s := range []string{"::7f00:1", "::a00:1", "::c0a8:1", "64:ff9b:1::1", "64:ff9b:1:ffff::1"} {
		if publicAddr(netip.MustParseAddr(s)) {
			t.Errorf("%s must not be public", s)
		}
	}
	if !publicAddr(netip.MustParseAddr("64:ff9b::5db8:d822")) {
		t.Errorf("NAT64 of a public IPv4 must stay public")
	}
}
