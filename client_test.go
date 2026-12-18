package websocket

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// newTestServer starts Go 1.27's in-memory test network and returns the
// transport Dial must use to reach it.
func newTestServer(t testing.TB, handler http.Handler) (*httptest.Server, *http.Transport) {
	t.Helper()
	srv := httptest.NewTestServer(t, handler)
	return srv, srv.Client().Transport.(*http.Transport)
}

// TestDialRejectsInvalidArgument covers arguments that are caller errors,
// caught before any network I/O, so it needs no server.
//
// Upgrade, Connection, and Sec-WebSocket-* headers carry handshake semantics
// Dial owns; keys are matched case-insensitively, since callers can assign
// the map directly. Subprotocol names are joined into one comma-separated
// header value, so a name that is not an HTTP token (a comma or space inside
// it, an empty string, a non-ASCII rune) would corrupt the offer list.
func TestDialRejectsInvalidArgument(t *testing.T) {
	const url = "ws://example.invalid/"
	cases := []struct {
		name   string
		url    string
		opts   *DialOptions
		header http.Header
	}{
		{"HeaderUpgrade", url, nil, http.Header{"Upgrade": {"x"}}},
		{"HeaderConnection", url, nil, http.Header{"connection": {"x"}}},
		{"HeaderKey", url, nil, http.Header{"Sec-WebSocket-Key": {"x"}}},
		{"HeaderVersion", url, nil, http.Header{"Sec-Websocket-Version": {"x"}}},
		{"HeaderProtocol", url, nil, http.Header{"sec-websocket-protocol": {"x"}}},
		{"HeaderExtensions", url, nil, http.Header{"Sec-WebSocket-Extensions": {"x"}}},
		{"NegativeControlReplyTimeout", url, &DialOptions{ControlReplyTimeout: -1}, nil},
		{"NegativeShutdownTimeout", url, &DialOptions{ShutdownTimeout: -1}, nil},
		{"NegativeMaxMessageSize", url, &DialOptions{MaxMessageSize: -1}, nil},
		{"NegativeWriteBufferSize", url, &DialOptions{WriteBufferSize: -1}, nil},
		{"NegativeResponseBodyLimit", url, &DialOptions{ResponseBodyLimit: -1}, nil},
		{"SubprotocolEmpty", url, &DialOptions{Subprotocols: []string{""}}, nil},
		{"SubprotocolComma", url, &DialOptions{Subprotocols: []string{"chat,superchat"}}, nil},
		{"SubprotocolSpace", url, &DialOptions{Subprotocols: []string{"chat v2"}}, nil},
		{"SubprotocolSemicolon", url, &DialOptions{Subprotocols: []string{"chat;v2"}}, nil},
		{"SubprotocolNonASCII", url, &DialOptions{Subprotocols: []string{"café"}}, nil},
		{"MalformedURL", "ws://[::1", nil, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := Dial(context.Background(), tc.url, tc.opts, tc.header)
			if !errors.Is(err, ErrInvalidArgument) {
				t.Errorf("Dial err = %v, want ErrInvalidArgument", err)
			}
		})
	}
}

func TestDialSubprotocolCaseSensitive(t *testing.T) {
	// Subprotocol identifiers are case-sensitive tokens: a selection that
	// matches the offer exactly is accepted; one differing only in case was
	// not offered, and Dial must fail the handshake (browsers validate the
	// server's selection the same way).
	for _, tc := range []struct {
		name     string
		selected string
		wantOK   bool
	}{
		{"ExactMatchAccepted", "chat", true},
		{"CaseDifferenceRejected", "CHAT", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, transport := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				c, err := Upgrade(w, r, &UpgradeOptions{
					SelectSubprotocol: func(*http.Request) string { return tc.selected },
				})
				if err == nil {
					c.Close()
				}
			}))
			wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

			c, _, err := Dial(context.Background(), wsURL, &DialOptions{
				Transport:    transport,
				Subprotocols: []string{"chat"},
			}, nil)
			if tc.wantOK {
				if err != nil {
					t.Fatalf("Dial err = %v, want success", err)
				}
				defer c.Close()
				if got := c.Subprotocol(); got != tc.selected {
					t.Errorf("Subprotocol = %q, want %q", got, tc.selected)
				}
				return
			}
			if !errors.Is(err, ErrBadHandshake) {
				t.Fatalf("Dial err = %v, want ErrBadHandshake", err)
			}
		})
	}
}

func TestDialSchemeCaseInsensitive(t *testing.T) {
	// URL schemes are case-insensitive (RFC 3986 §3.1): WS:// and WSS://
	// must be translated for net/http just like their lowercase forms.
	srv, transport := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("Upgrade: %v", err)
			return
		}
		c.Close()
	}))
	wsURL := "WS" + strings.TrimPrefix(srv.URL, "http")

	c, _, err := Dial(context.Background(), wsURL, &DialOptions{Transport: transport}, nil)
	if err != nil {
		t.Fatalf("Dial(%q) = %v, want success", wsURL, err)
	}
	c.Close()
}

func TestDialHostHeader(t *testing.T) {
	// A Host entry in header, in any case, becomes the request's one Host
	// line. Without one, the server sees the URL's host.
	hosts := make(chan string, 1)
	srv, transport := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hosts <- r.Host
		if c, err := Upgrade(w, r, nil); err == nil {
			c.Close()
		}
	}))
	urlHost := strings.TrimPrefix(srv.URL, "http://")
	for _, tc := range []struct {
		name   string
		header http.Header
		want   string
	}{
		{"None", nil, urlHost},
		{"Canonical", http.Header{"Host": {"chat.example.com"}}, "chat.example.com"},
		{"LowerCase", http.Header{"host": {"chat.example.com"}}, "chat.example.com"},
		{"NoValues", http.Header{"Host": {}}, urlHost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := len(tc.header)
			c, _, err := Dial(context.Background(), "ws://"+urlHost, &DialOptions{Transport: transport}, tc.header)
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			c.Close()
			if got := <-hosts; got != tc.want {
				t.Errorf("server saw Host %q, want %q", got, tc.want)
			}
			if len(tc.header) != before {
				t.Error("Dial modified the caller's header")
			}
		})
	}
}

func TestDialURLCredentials(t *testing.T) {
	// Credentials in the URL are sent as Basic credentials (here user:p@ss),
	// and an explicit Authorization header takes precedence.
	auth := make(chan string, 1)
	srv, transport := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth <- r.Header.Get("Authorization")
		if c, err := Upgrade(w, r, nil); err == nil {
			c.Close()
		}
	}))
	host := strings.TrimPrefix(srv.URL, "http://")
	for _, tc := range []struct {
		name   string
		url    string
		header http.Header
		want   string
	}{
		{"None", "ws://" + host, nil, ""},
		{"UserAndPassword", "ws://user:p%40ss@" + host, nil, "Basic dXNlcjpwQHNz"},
		{"UserOnly", "ws://user@" + host, nil, "Basic dXNlcjo="},
		{"HeaderWins", "ws://user:p%40ss@" + host, http.Header{"Authorization": {"Bearer token"}}, "Bearer token"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _, err := Dial(context.Background(), tc.url, &DialOptions{Transport: transport}, tc.header)
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			c.Close()
			if got := <-auth; got != tc.want {
				t.Errorf("server saw Authorization %q, want %q", got, tc.want)
			}
		})
	}
}

func TestDialCapturesFailureBody(t *testing.T) {
	// On a handshake failure the server's response body is normally the
	// hijacked connection, gone once Dial closes it. ResponseBodyLimit
	// snapshots up to N bytes into a bytes.Reader so the caller can read
	// the error body off the returned response without owning the conn.
	const body = "denied: token expired"
	srv, transport := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		io.WriteString(w, body)
	}))
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	for _, tc := range []struct {
		name  string
		limit int
		want  string
	}{
		{"whole body within limit", 1024, body},
		{"truncated to limit", 6, body[:6]},
		{"zero discards body", 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, resp, err := Dial(context.Background(), wsURL, &DialOptions{
				Transport:         transport,
				ResponseBodyLimit: tc.limit,
			}, nil)
			if c != nil {
				c.Close()
				t.Fatal("Dial returned a non-nil Conn on handshake failure")
			}
			if !errors.Is(err, ErrBadStatus) {
				t.Fatalf("Dial error = %v, want ErrBadStatus", err)
			}
			if resp == nil {
				t.Fatal("Dial returned a nil response on handshake failure")
			}
			if resp.StatusCode != http.StatusForbidden {
				t.Errorf("resp.StatusCode = %d, want %d", resp.StatusCode, http.StatusForbidden)
			}
			// The caller must be able to read the body without closing it.
			got, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatalf("read captured body: %v", err)
			}
			if string(got) != tc.want {
				t.Errorf("captured body = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestDialRefusesRedirect(t *testing.T) {
	// The default client must not follow a 3xx (it cannot carry the 101
	// upgrade and may cross origins). The redirect surfaces as an
	// ErrBadStatus with the 3xx status, not a followed request.
	var hits int
	srv, transport := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
	}))
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	c, resp, err := Dial(context.Background(), wsURL, &DialOptions{Transport: transport}, nil)
	if c != nil {
		c.Close()
		t.Fatal("Dial returned a non-nil Conn for a redirect")
	}
	if !errors.Is(err, ErrBadStatus) {
		t.Fatalf("Dial err = %v, want ErrBadStatus", err)
	}
	if resp == nil || resp.StatusCode != http.StatusFound {
		t.Fatalf("resp = %v, want status %d", resp, http.StatusFound)
	}
	if hits != 1 {
		t.Errorf("server hit %d times, want 1 (redirect must not be followed)", hits)
	}
}

func TestDialHTTP2Hint(t *testing.T) {
	// A transport that advertises "h2" in TLSClientConfig.NextProtos (the
	// telltale of a tls.Config shared with net/http) gets a diagnostic hint
	// appended to a failed handshake. A transport advertising only HTTP/1.1
	// does not. The hint never displaces ErrBadHandshake.
	srv, transport := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	for _, tc := range []struct {
		name      string
		nextProto []string
		wantHint  bool
	}{
		{"h2 advertised", []string{"h2", "http/1.1"}, true},
		{"http/1.1 only", []string{"http/1.1"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := transport.Clone()
			tr.TLSClientConfig = &tls.Config{NextProtos: tc.nextProto}
			opts := &DialOptions{Transport: tr}
			c, _, err := Dial(context.Background(), wsURL, opts, nil)
			if c != nil {
				c.Close()
				t.Fatal("Dial returned a non-nil Conn for a 400")
			}
			if !errors.Is(err, ErrBadHandshake) {
				t.Fatalf("Dial err = %v, want ErrBadHandshake", err)
			}
			if got := strings.Contains(err.Error(), "HTTP/2"); got != tc.wantHint {
				t.Errorf("err = %q; HTTP/2 hint present = %v, want %v", err, got, tc.wantHint)
			}
		})
	}
}

// TestDialMalformed101 covers 101 responses that fail Dial's vetting: each is
// a handshake failure matching ErrBadHandshake but not ErrBadStatus, its
// error names the failed check, and the body — the upgraded
// connection, not an HTTP error body — is never captured even with
// ResponseBodyLimit set, since reading it could block past the handshake.
func TestDialMalformed101(t *testing.T) {
	cases := []struct {
		name string
		rt   *dialResponseRT
		want string // in the error text
	}{
		{"MissingUpgrade", &dialResponseRT{status: 101, upgrade: "h2c", connection: "Upgrade", echoAccept: true}, "Upgrade: websocket"},
		{"MissingConnection", &dialResponseRT{status: 101, upgrade: "websocket", connection: "keep-alive", echoAccept: true}, "Connection: upgrade"},
		{"BadAcceptKey", &dialResponseRT{status: 101, upgrade: "websocket", connection: "Upgrade", accept: "bogus"}, "Sec-WebSocket-Accept"},
		{"Extension", &dialResponseRT{status: 101, upgrade: "websocket", connection: "Upgrade", echoAccept: true, extensions: "permessage-deflate"}, "permessage-deflate"},
		{"ExtensionAfterEmptyLine", &dialResponseRT{status: 101, upgrade: "websocket", connection: "Upgrade", echoAccept: true, moreExtensions: []string{"permessage-deflate"}}, "permessage-deflate"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := &DialOptions{Transport: tc.rt, ResponseBodyLimit: 64}
			c, resp, err := Dial(context.Background(), "ws://example.com/", opts, nil)
			if c != nil {
				c.Close()
				t.Fatal("Dial returned a non-nil Conn for a malformed 101")
			}
			if !errors.Is(err, ErrBadHandshake) || errors.Is(err, ErrBadStatus) {
				t.Fatalf("Dial err = %v, want ErrBadHandshake and not ErrBadStatus", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Dial err = %v, want it to mention %q", err, tc.want)
			}
			if got, err := io.ReadAll(resp.Body); err != nil || len(got) != 0 {
				t.Errorf("captured body = %q, %v; want empty (101 bodies are never read)", got, err)
			}
		})
	}
}

func TestDialUnwritableBody(t *testing.T) {
	// The Transport, not the server, produces a 101 body that is not an
	// io.ReadWriteCloser, so the error is not a peer handshake error.
	rt := &dialResponseRT{status: 101, upgrade: "websocket", connection: "Upgrade", echoAccept: true}
	c, _, err := Dial(context.Background(), "ws://example.com/", &DialOptions{Transport: rt}, nil)
	if c != nil {
		c.Close()
		t.Fatal("Dial returned a non-nil Conn for an unwritable body")
	}
	if !errors.Is(err, ErrInvalidArgument) || errors.Is(err, ErrBadHandshake) {
		t.Fatalf("Dial err = %v, want ErrInvalidArgument and not ErrBadHandshake", err)
	}
	if !strings.Contains(err.Error(), "not writable") {
		t.Errorf("Dial err = %v, want it to mention %q", err, "not writable")
	}
}
