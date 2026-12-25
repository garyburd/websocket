package websocket

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// newUpgradeRequest returns a valid WebSocket upgrade request.
func newUpgradeRequest() *http.Request {
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("Connection", "Upgrade")
	r.Header.Set("Upgrade", "websocket")
	r.Header.Set("Sec-WebSocket-Version", "13")
	r.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	return r
}

// TestUpgradeRejectsBadHandshake covers every pre-hijack rejection: each
// case breaks one requirement of an otherwise valid upgrade request. The
// rejections happen before the hijack, so a ResponseRecorder works.
func TestUpgradeRejectsBadHandshake(t *testing.T) {
	const header = "Sec-WebSocket-Key"
	setKey := func(key string) func(*http.Request) {
		return func(r *http.Request) { r.Header.Set(header, key) }
	}
	cases := []struct {
		name       string
		mutate     func(r *http.Request)
		wantStatus int
	}{
		{"WrongMethod", func(r *http.Request) { r.Method = http.MethodPost }, http.StatusMethodNotAllowed},
		{"MissingConnectionUpgrade", func(r *http.Request) { r.Header.Del("Connection") }, http.StatusBadRequest},
		{"MissingUpgradeWebsocket", func(r *http.Request) { r.Header.Del("Upgrade") }, http.StatusBadRequest},
		{"VersionMismatch", func(r *http.Request) { r.Header.Set("Sec-WebSocket-Version", "8") }, http.StatusBadRequest},
		{"RepeatedVersion", func(r *http.Request) { r.Header.Add("Sec-WebSocket-Version", "8") }, http.StatusBadRequest},
		{"MissingKey", func(r *http.Request) { r.Header.Del(header) }, http.StatusBadRequest},
		{"EmptyKey", setKey(""), http.StatusBadRequest},
		// RFC 6455 §11.3.1: the header must not appear more than once, even
		// with the same value.
		{"RepeatedKey", func(r *http.Request) { r.Header.Add(header, "AAAAAAAAAAAAAAAAAAAAAA==") }, http.StatusBadRequest},
		{"RepeatedSameKey", func(r *http.Request) { r.Header.Add(header, "dGhlIHNhbXBsZSBub25jZQ==") }, http.StatusBadRequest},
		// RFC 6455 §4.2.1: the key must decode to 16 bytes.
		{"KeyNotBase64", setKey("key"), http.StatusBadRequest},
		{"KeyBadCharacter", setKey("dGhlIHNhbXBsZSBub25jZQ!!"), http.StatusBadRequest},
		{"KeyURLAlphabet", setKey("dGhlIHNhbXBsZSBub25j-_=="), http.StatusBadRequest},
		{"KeyUnpadded", setKey("dGhlIHNhbXBsZSBub25jZQ"), http.StatusBadRequest},
		{"Key15Bytes", setKey("dGhlIHNhbXBsZSBub25j"), http.StatusBadRequest},
		{"KeyTrailingNUL", setKey("dGhlIHNhbXBsZSBub25jZQ==\x00"), http.StatusBadRequest},
		{"Key17BytesEncoded", setKey("dGhlIHNhbXBsZSBub25jZSE="), http.StatusBadRequest},
		{"KeyTooLong", setKey("dGhlIHNhbXBsZSBub25jZXRoZSBzYW1wbGUgbm9uY2U="), http.StatusBadRequest},
		// The decoder skips CR and LF, so only the length check catches this.
		{"KeyWithNewline", setKey("dGhlIHNhbXBsZSBub25jZQ=\n"), http.StatusBadRequest},
		{"KeyWithSpace", setKey(" dGhlIHNhbXBsZSBub25jZQ=="), http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newUpgradeRequest()
			tc.mutate(r)
			w := httptest.NewRecorder()

			_, err := Upgrade(w, r, nil)
			if !errors.Is(err, ErrBadHandshake) {
				t.Fatalf("Upgrade err = %v, want ErrBadHandshake", err)
			}
			if w.Code != tc.wantStatus {
				t.Errorf("status = %d, want %d", w.Code, tc.wantStatus)
			}
			// RFC 6455 §4.2.2 requires a version-mismatch rejection to
			// advertise the version the server speaks.
			if got := w.Header().Get("Sec-WebSocket-Version"); tc.name == "VersionMismatch" && got != "13" {
				t.Errorf("Sec-WebSocket-Version = %q, want \"13\"", got)
			}
			// RFC 9110 §15.5.6 requires Allow in a 405.
			if got := w.Header().Get("Allow"); tc.wantStatus == http.StatusMethodNotAllowed && got != "GET" {
				t.Errorf("Allow = %q, want \"GET\"", got)
			}
		})
	}
}

func TestIsUpgradeRequest(t *testing.T) {
	cases := []struct {
		name       string
		connection []string
		upgrade    []string
		want       bool
	}{
		{"Plain", []string{"Upgrade"}, []string{"websocket"}, true},
		{"TokenList", []string{"keep-alive, Upgrade"}, []string{"websocket"}, true},
		{"Case", []string{"UPGRADE"}, []string{"WebSocket"}, true},
		{"RepeatedHeader", []string{"keep-alive", "upgrade"}, []string{"h2c", "websocket"}, true},
		{"NoConnection", nil, []string{"websocket"}, false},
		{"NoUpgrade", []string{"Upgrade"}, nil, false},
		{"OtherProtocol", []string{"Upgrade"}, []string{"h2c"}, false},
		{"Neither", nil, nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			r.Header["Connection"] = tc.connection
			r.Header["Upgrade"] = tc.upgrade
			if got := IsUpgradeRequest(r); got != tc.want {
				t.Errorf("IsUpgradeRequest = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestSupportedSubprotocols(t *testing.T) {
	cases := []struct {
		name      string
		offered   string   // client's Sec-WebSocket-Protocol header
		supported []string // server's offer list
		want      string
	}{
		// Client lists "wamp.2.cbor, wamp.2.json"; server offers in
		// reverse order. RFC 6455 §4.1: pick the client's most-preferred
		// match, not the server's.
		{"PicksClientPreference", "wamp.2.cbor, wamp.2.json", []string{"wamp.2.json", "wamp.2.cbor"}, "wamp.2.cbor"},
		{"NoOverlap", "chat.v3", []string{"chat.v1", "chat.v2"}, ""},
		// Subprotocol identifiers are case-sensitive tokens.
		{"CaseSensitive", "Chat.V1", []string{"chat.v1"}, ""},
		{"TabsTrimmed", "\tchat.v1\t", []string{"chat.v1"}, "chat.v1"},
		// Only space and tab are optional whitespace.
		{"NBSPNotTrimmed", "chat.v1\u00a0", []string{"chat.v1"}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			r.Header.Set("Sec-WebSocket-Protocol", tc.offered)
			if got := SupportedSubprotocols(tc.supported...)(r); got != tc.want {
				t.Errorf("SupportedSubprotocols(%q) with offered %q = %q, want %q", tc.supported, tc.offered, got, tc.want)
			}
		})
	}
}

func TestAllowedOrigins(t *testing.T) {
	cases := []struct {
		name      string
		pattern   string
		allowSame bool
		host      string
		origin    string
		want      bool
	}{
		// Host pattern: matches by host, ignoring scheme.
		{"HostPatternMatch", "*.example.com", false, "api.example.com", "https://app.example.com", true},
		{"SameHostAllowed", "other.test", true, "api.example.com", "https://api.example.com", true},
		{"SameHostNotImplied", "other.test", false, "api.example.com", "https://api.example.com", false},
		{"DisallowedHost", "*.example.com", false, "api.example.com", "https://evil.com", false},
		{"NoOriginAllowed", "*.example.com", false, "api.example.com", "", true},
		{"ApexNotUnderWildcard", "*.example.com", false, "api.example.com", "https://example.com", false},
		{"SubdomainMatch", "*.example.com", false, "api.example.com", "https://malicious.example.com", true},
		// Browsers send "null" for sandboxed frames and local files. It names no
		// host, so not even a pattern that matches every host allows it.
		{"NullOriginDenied", "*", true, "api.example.com", "null", false},
		// Scheme pattern: only matches when the scheme also equals.
		{"SchemeMismatchDenied", "https://app.example.com", false, "other.example.com", "http://app.example.com", false},
		{"SchemeMatchAllowed", "https://app.example.com", false, "other.example.com", "https://app.example.com", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			check := AllowedOrigins(tc.allowSame, tc.pattern)
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			r.Host = tc.host
			if tc.origin != "" {
				r.Header.Set("Origin", tc.origin)
			}
			if got := check(r); got != tc.want {
				t.Errorf("AllowedOrigins(%v, %q)(Host=%s, Origin=%s) = %v, want %v", tc.allowSame, tc.pattern, tc.host, tc.origin, got, tc.want)
			}
		})
	}

	// Multiple Origin headers are malformed and must be rejected even if the
	// first header is empty or matches an allowed origin.
	for _, tc := range []struct {
		name    string
		origins []string
	}{
		{"EmptyThenEvil", []string{"", "https://evil.com"}},
		{"AllowedThenEvil", []string{"https://app.example.com", "https://evil.com"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := AllowedOrigins(true, "*.example.com")
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			r.Host = "app.example.com"
			r.Header["Origin"] = tc.origins
			if check(r) {
				t.Errorf("AllowedOrigins accepted multiple Origin headers %q", tc.origins)
			}
		})
	}
}

func TestAllowedOriginsInvalidPatternPanics(t *testing.T) {
	// "[" opens a character class that's never closed; path.Match
	// returns ErrBadPattern. AllowedOrigins should refuse it loudly
	// at construction time rather than silently denying every
	// request.
	defer func() {
		if r := recover(); r == nil {
			t.Errorf("AllowedOrigins with malformed glob did not panic")
		}
	}()
	AllowedOrigins(false, "[unclosed")
}

func TestUpgradeDefaultOriginCheck(t *testing.T) {
	// With CheckOrigin == nil, Upgrade rejects an Origin whose host differs
	// from the request Host. A refused origin is the server's policy, not a
	// protocol error, so the error does not match ErrBadHandshake.
	r := newUpgradeRequest()
	r.Header.Set("Origin", "https://evil.example.com")
	w := httptest.NewRecorder()

	_, err := Upgrade(w, r, nil)
	if err == nil || errors.Is(err, ErrBadHandshake) {
		t.Errorf("Upgrade err = %v, want a non-ErrBadHandshake error", err)
	}
	if w.Code != http.StatusForbidden {
		t.Errorf("status = %d, want %d", w.Code, http.StatusForbidden)
	}
}

func TestUpgradeOnErrorRendersCustomResponse(t *testing.T) {
	// OnError lets the caller render the rejection body, here a JSON
	// payload (à la RFC 9457) instead of http.Error's plain text, while
	// keeping the status Upgrade chose and receiving the error Upgrade
	// returns.
	const body = `{"error":"forbidden origin"}`
	wsURL, transport := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var onErr error
		_, err := Upgrade(w, r, &UpgradeOptions{
			OnError: func(w http.ResponseWriter, r *http.Request, status int, err error) {
				onErr = err
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(status)
				io.WriteString(w, body)
			},
		})
		if err == nil || onErr != err {
			t.Errorf("Upgrade err = %v, OnError err = %v; want the same non-nil error", err, onErr)
		}
	}))

	// Reject a request whose Origin host differs from the request Host
	// (default host check).
	header := http.Header{}
	header.Set("Origin", "https://evil.example.com")
	_, resp, err := Dial(context.Background(), wsURL, &DialOptions{
		Transport:         transport,
		ResponseBodyLimit: 1024,
	}, header)
	if !errors.Is(err, ErrBadHandshake) {
		t.Fatalf("Dial err = %v, want ErrBadHandshake", err)
	}
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("status = %d, want %d", resp.StatusCode, http.StatusForbidden)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/problem+json" {
		t.Errorf("Content-Type = %q, want application/problem+json", ct)
	}
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if string(got) != body {
		t.Errorf("body = %q, want %q", got, body)
	}
}

// upgradeResponseHead runs Upgrade on a valid request that offers the "chat"
// subprotocol and returns the raw 101 status line and headers.
func upgradeResponseHead(t *testing.T, opts *UpgradeOptions) string {
	t.Helper()
	r := newUpgradeRequest()
	r.Header.Set("Sec-WebSocket-Protocol", "chat")
	server, client := net.Pipe()
	t.Cleanup(func() { client.Close() })
	w := &hijackRecorder{ResponseRecorder: httptest.NewRecorder(), conn: server}

	type result struct {
		head string
		err  error
	}
	got := make(chan result, 1)
	go func() {
		br := bufio.NewReader(client)
		var b strings.Builder
		for {
			line, err := br.ReadString('\n')
			b.WriteString(line)
			if err != nil || line == "\r\n" {
				got <- result{b.String(), err}
				return
			}
		}
	}()

	c, err := Upgrade(w, r, opts)
	if err != nil {
		t.Fatalf("Upgrade: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	res := <-got
	if res.err != nil {
		t.Fatalf("read response: %v", res.err)
	}
	return res.head
}

func TestUpgradeResponseHeaderSpelling(t *testing.T) {
	// Some clients match header names case-sensitively, so the 101 response
	// uses the RFC 6455 spelling Sec-WebSocket-*, not the canonical
	// Sec-Websocket-*.
	head := upgradeResponseHead(t, &UpgradeOptions{
		SelectSubprotocol: SupportedSubprotocols("chat"),
	})
	for _, want := range []string{
		"\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n",
		"\r\nSec-WebSocket-Protocol: chat\r\n",
	} {
		if !strings.Contains(head, want) {
			t.Errorf("response missing %q:\n%s", want, head)
		}
	}
	for _, bad := range []string{"Sec-Websocket-Accept:", "Sec-Websocket-Protocol:"} {
		if strings.Contains(head, bad) {
			t.Errorf("response uses canonical spelling %q:\n%s", bad, head)
		}
	}
}

func TestUpgradeResponseWriteFailureIsNetworkError(t *testing.T) {
	// A failed 101 write is a network error, not a protocol error in the
	// client's handshake: the error wraps the cause and not ErrBadHandshake.
	r := newUpgradeRequest()
	server, client := net.Pipe()
	client.Close()
	w := &hijackRecorder{ResponseRecorder: httptest.NewRecorder(), conn: server}

	_, err := Upgrade(w, r, nil)
	if !errors.Is(err, io.ErrClosedPipe) || errors.Is(err, ErrBadHandshake) {
		t.Fatalf("Upgrade err = %v, want io.ErrClosedPipe and not ErrBadHandshake", err)
	}
}

func TestUpgradeRejectsUnofferedSubprotocol(t *testing.T) {
	// A selector that returns a value the client did not offer is a server
	// bug. The client would only report that the handshake failed, so
	// Upgrade responds 500 and names both the selection and the offer.
	r := newUpgradeRequest()
	r.Header.Set("Sec-WebSocket-Protocol", "chat, superchat")
	w := httptest.NewRecorder()

	_, err := Upgrade(w, r, &UpgradeOptions{
		SelectSubprotocol: func(*http.Request) string { return "other" },
	})
	if err == nil || errors.Is(err, ErrBadHandshake) {
		t.Fatalf("Upgrade err = %v, want a non-ErrBadHandshake error", err)
	}
	for _, want := range []string{`"other"`, `"chat, superchat"`} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Upgrade err = %v, want it to mention %s", err, want)
		}
	}
	if w.Code != http.StatusInternalServerError {
		t.Errorf("status = %d, want %d", w.Code, http.StatusInternalServerError)
	}
}

// TestUpgradeRejectsInvalidOptions covers caller errors: invalid options, and
// a ResponseWriter that cannot be hijacked. Upgrade responds 500, never 101,
// and returns ErrInvalidArgument, not ErrBadHandshake. ResponseHeader keys are
// matched case-insensitively, since callers can assign the map directly.
func TestUpgradeRejectsInvalidOptions(t *testing.T) {
	cases := []struct {
		name string
		opts *UpgradeOptions
	}{
		// The options are valid, but the test's ResponseRecorder has no Hijack.
		{"HijackFailure", nil},
		{"NegativeControlReplyTimeout", &UpgradeOptions{ControlReplyTimeout: -1}},
		{"NegativeShutdownTimeout", &UpgradeOptions{ShutdownTimeout: -1}},
		{"NegativeMaxMessageSize", &UpgradeOptions{MaxMessageSize: -1}},
		{"NegativeWriteBufferSize", &UpgradeOptions{WriteBufferSize: -1}},
		{"ResponseHeaderUpgrade", &UpgradeOptions{ResponseHeader: http.Header{"Upgrade": {"x"}}}},
		{"ResponseHeaderConnection", &UpgradeOptions{ResponseHeader: http.Header{"connection": {"x"}}}},
		{"ResponseHeaderAccept", &UpgradeOptions{ResponseHeader: http.Header{"Sec-WebSocket-Accept": {"x"}}}},
		{"ResponseHeaderProtocol", &UpgradeOptions{ResponseHeader: http.Header{"Sec-Websocket-Protocol": {"x"}}}},
		{"ResponseHeaderExtensions", &UpgradeOptions{ResponseHeader: http.Header{"sec-websocket-extensions": {"x"}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newUpgradeRequest()
			w := httptest.NewRecorder()

			_, err := Upgrade(w, r, tc.opts)
			if !errors.Is(err, ErrInvalidArgument) || errors.Is(err, ErrBadHandshake) {
				t.Fatalf("Upgrade err = %v, want ErrInvalidArgument and not ErrBadHandshake", err)
			}
			if w.Code != http.StatusInternalServerError {
				t.Errorf("status = %d, want %d", w.Code, http.StatusInternalServerError)
			}
		})
	}
}
