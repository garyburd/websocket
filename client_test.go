package websocket

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

// dialFail calls Dial, which must fail, and returns its response and error.
func dialFail(t *testing.T, url string, opts *DialOptions, header http.Header) (*http.Response, error) {
	t.Helper()
	c, resp, err := Dial(context.Background(), url, opts, header)
	if c != nil {
		c.Close()
		t.Fatal("Dial returned a Conn, want a failure")
	}
	return resp, err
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
			wsURL, transport := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				c, err := Upgrade(w, r, &UpgradeOptions{
					SelectSubprotocol: func(*http.Request) string { return tc.selected },
				})
				if err == nil {
					c.Close()
				}
			}))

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
	wsURL, transport := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("Upgrade: %v", err)
			return
		}
		c.Close()
	}))
	wsURL = "WS" + strings.TrimPrefix(wsURL, "ws")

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
	wsURL, transport := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hosts <- r.Host
		if c, err := Upgrade(w, r, nil); err == nil {
			c.Close()
		}
	}))
	urlHost := strings.TrimPrefix(wsURL, "ws://")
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
	auth := make(chan []string, 1)
	wsURL, transport := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth <- slices.Clone(r.Header.Values("Authorization"))
		if c, err := Upgrade(w, r, nil); err == nil {
			c.Close()
		}
	}))
	host := strings.TrimPrefix(wsURL, "ws://")
	for _, tc := range []struct {
		name   string
		url    string
		header http.Header
		want   []string
	}{
		{"None", "ws://" + host, nil, nil},
		{"UserAndPassword", "ws://user:p%40ss@" + host, nil, []string{"Basic dXNlcjpwQHNz"}},
		{"UserOnly", "ws://user@" + host, nil, []string{"Basic dXNlcjo="}},
		{"HeaderWins", "ws://user:p%40ss@" + host, http.Header{"Authorization": {"Bearer token"}}, []string{"Bearer token"}},
		{"LowerCaseHeaderWins", "ws://user:p%40ss@" + host, http.Header{"authorization": {"Bearer token"}}, []string{"Bearer token"}},
		{"LowerCaseEmptyThenTokenWins", "ws://user:p%40ss@" + host, http.Header{"authorization": {"", "Bearer token"}}, []string{"", "Bearer token"}},
		{"LowerCaseEmptyReplacedByURL", "ws://user:p%40ss@" + host, http.Header{"authorization": {""}}, []string{"Basic dXNlcjpwQHNz"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _, err := Dial(context.Background(), tc.url, &DialOptions{Transport: transport}, tc.header)
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			c.Close()
			if got := <-auth; !slices.Equal(got, tc.want) {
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
	wsURL, transport := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		io.WriteString(w, body)
	}))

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
			resp, err := dialFail(t, wsURL, &DialOptions{Transport: transport, ResponseBodyLimit: tc.limit}, nil)
			if !errors.Is(err, ErrBadStatus) || resp == nil || resp.StatusCode != http.StatusForbidden {
				t.Fatalf("Dial = %v, %v; want status %d and ErrBadStatus", resp, err, http.StatusForbidden)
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
	wsURL, transport := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
	}))

	resp, err := dialFail(t, wsURL, &DialOptions{Transport: transport}, nil)
	if !errors.Is(err, ErrBadStatus) || resp == nil || resp.StatusCode != http.StatusFound {
		t.Fatalf("Dial = %v, %v; want status %d and ErrBadStatus", resp, err, http.StatusFound)
	}
	if hits != 1 {
		t.Errorf("server hit %d times, want 1 (redirect must not be followed)", hits)
	}
}

// TestDialHTTP2Hint checks that a failed handshake blames HTTP/2 only when the
// connection negotiated it, not because the transport is configured for it.
func TestDialHTTP2Hint(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()
	wssURL := "wss" + strings.TrimPrefix(srv.URL, "https")

	config := srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	config.NextProtos = []string{"h2", "http/1.1"}
	refused := errors.New("simulated dial failure")

	for _, tc := range []struct {
		name     string
		tr       *http.Transport
		wantHint bool
		wantErr  error // nil if any error will do
	}{
		{
			name: "dial failure",
			tr: &http.Transport{
				TLSClientConfig: config.Clone(),
				DialContext:     func(context.Context, string, string) (net.Conn, error) { return nil, refused },
			},
			wantErr: refused,
		},
		{
			name:    "h2 in NextProtos",
			tr:      &http.Transport{TLSClientConfig: config.Clone(), ForceAttemptHTTP2: true},
			wantErr: ErrBadStatus,
		},
		{
			name: "DialTLSContext negotiates h2",
			tr: &http.Transport{DialTLSContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				return (&tls.Dialer{Config: config}).DialContext(ctx, network, addr)
			}},
			wantHint: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer tc.tr.CloseIdleConnections()
			_, err := dialFail(t, wssURL, &DialOptions{Transport: tc.tr}, nil)
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("Dial err = %v, want %v", err, tc.wantErr)
			}
			if got := strings.Contains(err.Error(), "uses HTTP/2"); got != tc.wantHint {
				t.Errorf("err = %q; HTTP/2 hint present = %v, want %v", err, got, tc.wantHint)
			}
		})
	}

	// A RoundTripper other than http.Transport may return an HTTP/2 response.
	baseErr := fmt.Errorf("%w 400", ErrBadStatus)
	if got := http2Hint(false, &http.Response{ProtoMajor: 2}, baseErr); !errors.Is(got, ErrBadStatus) || !strings.Contains(got.Error(), "uses HTTP/2") {
		t.Errorf("HTTP/2 response = %v, want ErrBadStatus with HTTP/2 hint", got)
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
		{"ExtensionAfterEmptyLine", &dialResponseRT{status: 101, upgrade: "websocket", connection: "Upgrade", echoAccept: true, extensions: "\x00permessage-deflate"}, "permessage-deflate"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := &DialOptions{Transport: tc.rt, ResponseBodyLimit: 64}
			resp, err := dialFail(t, "ws://example.com/", opts, nil)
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

func TestDialRejectsRepeatedResponseHeaders(t *testing.T) {
	for _, tc := range []struct {
		name   string
		header string
		first  string
		second string
	}{
		{"AcceptConflict", "Sec-WebSocket-Accept", "valid", "bad"},
		{"AcceptRepeated", "Sec-WebSocket-Accept", "valid", "valid"},
		{"ProtocolConflict", "Sec-WebSocket-Protocol", "chat", "unoffered"},
		{"ProtocolRepeated", "Sec-WebSocket-Protocol", "chat", "chat"},
		{"ProtocolAfterEmpty", "Sec-WebSocket-Protocol", "", "unoffered"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wsURL, transport := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				accept := computeAcceptKey(r.Header.Get("Sec-WebSocket-Key"))
				w.Header().Set("Connection", "Upgrade")
				w.Header().Set("Upgrade", "websocket")
				w.Header().Set("Sec-WebSocket-Accept", accept)
				values := []string{tc.first, tc.second}
				if tc.header == "Sec-WebSocket-Accept" {
					for i, v := range values {
						if v == "valid" {
							values[i] = accept
						}
					}
				}
				w.Header()[http.CanonicalHeaderKey(tc.header)] = values
				w.WriteHeader(http.StatusSwitchingProtocols)
			}))
			resp, err := dialFail(t, wsURL, &DialOptions{
				Transport: transport, Subprotocols: []string{"chat"}, ResponseBodyLimit: 64,
			}, nil)
			if !errors.Is(err, ErrBadHandshake) || errors.Is(err, ErrBadStatus) {
				t.Fatalf("Dial = %v, want ErrBadHandshake only", err)
			}
			if !strings.Contains(err.Error(), tc.header) {
				t.Errorf("error %v does not name %s", err, tc.header)
			}
			if resp == nil {
				t.Fatal("missing failed response")
			}
			if body, err := io.ReadAll(resp.Body); err != nil || len(body) != 0 {
				t.Errorf("failed 101 body = %q, %v; want empty", body, err)
			}
		})
	}
}

func TestDialUnwritableBody(t *testing.T) {
	// The Transport, not the server, produces a 101 body that is not an
	// io.ReadWriteCloser, so the error is not a peer handshake error.
	rt := &dialResponseRT{status: 101, upgrade: "websocket", connection: "Upgrade", echoAccept: true}
	_, err := dialFail(t, "ws://example.com/", &DialOptions{Transport: rt}, nil)
	if !errors.Is(err, ErrInvalidArgument) || errors.Is(err, ErrBadHandshake) {
		t.Fatalf("Dial err = %v, want ErrInvalidArgument and not ErrBadHandshake", err)
	}
	if !strings.Contains(err.Error(), "not writable") {
		t.Errorf("Dial err = %v, want it to mention %q", err, "not writable")
	}
}

// TestDialURLErrorOmitsCredentials checks that a URL that fails to parse is
// not quoted in the error, because its userinfo may hold a password.
func TestDialURLErrorOmitsCredentials(t *testing.T) {
	_, err := dialFail(t, "ws://user:secret@host:bad/x", nil, nil)
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Dial err = %v, want ErrInvalidArgument", err)
	}
	if strings.Contains(err.Error(), "secret") {
		t.Errorf("Dial err = %q, which contains the URL's password", err)
	}
}

// TestDialContextBoundsOnlyHandshake checks that canceling Dial's context
// after Dial returns leaves the connection usable. This depends on net/http
// detaching the body of a 101 response from the request's context.
func TestDialContextBoundsOnlyHandshake(t *testing.T) {
	wsURL, transport := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			data, mt, err := c.ReadMessage(nil)
			if err != nil {
				return
			}
			if err := c.WriteMessage(context.Background(), mt, nil, data); err != nil {
				return
			}
		}
	}))
	ctx, cancel := context.WithCancel(context.Background())
	c, _, err := Dial(ctx, wsURL, &DialOptions{Transport: transport}, nil)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	defer c.Close()
	cancel()
	// Two round trips: the first may race net/http's reaction to the cancel.
	for _, msg := range []string{"one", "two"} {
		if err := c.WriteMessage(context.Background(), MessageText, nil, []byte(msg)); err != nil {
			t.Fatalf("write %q after cancel: %v", msg, err)
		}
		wantMessage(t, c, nil, MessageText, msg)
	}
}
