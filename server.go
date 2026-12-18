package websocket

import (
	"bufio"
	"fmt"
	"iter"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strings"
)

// Upgrade accepts a WebSocket handshake and takes ownership of the underlying
// HTTP/1.x connection.
//
// By default, Upgrade rejects cross-origin requests and selects no
// subprotocol. Configure these with [UpgradeOptions.CheckOrigin] (see
// [AllowedOrigins]) and [UpgradeOptions.SelectSubprotocol] (see
// [SupportedSubprotocols]).
//
// If the client's handshake has a protocol error, Upgrade writes an HTTP error
// response and returns an error that wraps [ErrBadHandshake]. On success, the
// returned [Conn] owns the connection. Either way, the handler must not use w
// after Upgrade returns.
//
// A handler that serves both WebSocket and ordinary HTTP requests can use
// [IsUpgradeRequest] to decide whether to call Upgrade.
func Upgrade(w http.ResponseWriter, r *http.Request, opts *UpgradeOptions) (*Conn, error) {
	if opts == nil {
		opts = &UpgradeOptions{}
	}

	reject := func(status int, err error, body string) (*Conn, error) {
		if opts.OnError != nil {
			opts.OnError(w, r, status, err)
		} else {
			http.Error(w, body, status)
		}
		return nil, err
	}
	fail := func(status int, reason string) (*Conn, error) {
		return reject(status, fmt.Errorf("%w: %s", ErrBadHandshake, reason), reason)
	}

	// Check the options before the request so a misconfigured server rejects
	// every handshake, not only those that pass request validation. The
	// client gets a generic body: the fault is in the server's configuration.
	if err := opts.validate(); err != nil {
		return reject(http.StatusInternalServerError, err, http.StatusText(http.StatusInternalServerError))
	}

	if r.Method != http.MethodGet {
		// RFC 9110 §15.5.6 requires Allow in a 405.
		w.Header().Set("Allow", http.MethodGet)
		return fail(http.StatusMethodNotAllowed, fmt.Sprintf("method %q not allowed", r.Method))
	}
	// RFC 6455 §4.2.1 requires HTTP/1.1 or later, and RFC 9110 §7.8 says to
	// ignore Upgrade in an HTTP/1.0 request, but HTTP/1.0 is accepted on
	// purpose. nginx's proxy_http_version defaults to 1.0, so a proxy that
	// forwards Upgrade and Connection without raising it sends HTTP/1.0
	// handshakes and relays the 101. To follow the RFCs instead:
	//
	//	if !r.ProtoAtLeast(1, 1) {
	//		return fail(http.StatusBadRequest, r.Proto+" not supported; WebSocket requires HTTP/1.1 or later")
	//	}
	if !IsUpgradeRequest(r) {
		return fail(http.StatusBadRequest, "not a WebSocket upgrade request (requires Connection: upgrade and Upgrade: websocket)")
	}
	if r.Header.Get("Sec-Websocket-Version") != "13" {
		// RFC 6455 §4.2.2 requires the supported version in the rejection.
		w.Header().Set("Sec-Websocket-Version", "13")
		return fail(http.StatusBadRequest, "unsupported Sec-WebSocket-Version")
	}
	// RFC 6455 §4.2.1 requires a key that decodes to 16 bytes, and §11.3.1
	// forbids repeating the header.
	keys := r.Header.Values("Sec-Websocket-Key")
	switch {
	case len(keys) > 1:
		return fail(http.StatusBadRequest, "repeated Sec-WebSocket-Key")
	case len(keys) == 0 || keys[0] == "":
		return fail(http.StatusBadRequest, "missing Sec-WebSocket-Key")
	case !isChallengeKey(keys[0]):
		return fail(http.StatusBadRequest, "Sec-WebSocket-Key is not the base64 encoding of 16 bytes")
	}
	challenge := keys[0]

	check := opts.CheckOrigin
	if check == nil {
		check = sameHost
	}
	if !check(r) {
		// A refused origin is the server's policy, not a protocol error.
		err := fmt.Errorf("websocket: forbidden origin %q", r.Header.Get("Origin"))
		return reject(http.StatusForbidden, err, "forbidden origin")
	}

	var subprotocol string
	if opts.SelectSubprotocol != nil {
		subprotocol = opts.SelectSubprotocol(r)
		// The client fails a handshake that selects a subprotocol it did not
		// offer, and reports only that. Catch the selector's bug here, where
		// the error can name both sides.
		if subprotocol != "" && !slices.Contains(slices.Collect(offeredSubprotocols(r)), subprotocol) {
			err := fmt.Errorf("websocket: SelectSubprotocol returned %q, which the client did not offer (offered %q)",
				subprotocol, strings.Join(r.Header.Values("Sec-Websocket-Protocol"), ", "))
			return reject(http.StatusInternalServerError, err, http.StatusText(http.StatusInternalServerError))
		}
	}

	h := opts.ResponseHeader.Clone()
	if h == nil {
		h = make(http.Header)
	}
	h.Set("Upgrade", "websocket")
	h.Set("Connection", "Upgrade")
	h.Set("Sec-Websocket-Accept", computeAcceptKey(challenge))
	if subprotocol != "" {
		h.Set("Sec-Websocket-Protocol", subprotocol)
	}

	// Hijack before committing the 101 so failure remains reportable over HTTP.
	netConn, brw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		// The request passed IsUpgradeRequest, so it is HTTP/1.x: HTTP/2 and
		// later forbid the Connection and Upgrade headers. w cannot be
		// hijacked, typically because middleware wraps it without Unwrap.
		err = fmt.Errorf("%w: hijack connection: %w", ErrInvalidArgument, err)
		return reject(http.StatusInternalServerError, err, http.StatusText(http.StatusInternalServerError))
	}
	if err := writeSwitchingProtocols(brw.Writer, h); err != nil {
		netConn.Close()
		return nil, fmt.Errorf("websocket: write upgrade response: %w", err)
	}
	// Preserve bytes buffered beyond the request headers.
	c := newConn(netConn, brw.Reader, true, opts.ConnOptions)
	c.subprotocol = subprotocol
	c.localAddr, c.remoteAddr = netConn.LocalAddr(), netConn.RemoteAddr()
	return c, nil
}

// IsUpgradeRequest reports whether r asks to switch to the WebSocket protocol:
// its Connection header includes the token "upgrade" and its Upgrade header
// includes the token "websocket", ignoring case. It does not validate the
// rest of the handshake. If it reports true, pass r to [Upgrade], which
// responds to a malformed request with the error the client expects.
func IsUpgradeRequest(r *http.Request) bool {
	return tokenListHas(r.Header.Values("Connection"), "upgrade") &&
		tokenListHas(r.Header.Values("Upgrade"), "websocket")
}

// writeSwitchingProtocols writes the 101 response. It modifies h.
func writeSwitchingProtocols(w *bufio.Writer, h http.Header) error {
	useRFCHeaderKeys(h)
	// bufio.Writer retains the first error until Flush.
	w.WriteString("HTTP/1.1 101 Switching Protocols\r\n")
	h.Write(w)
	w.WriteString("\r\n")
	return w.Flush()
}

// SupportedSubprotocols returns a selector for the client's first offered
// value present in supported. Matching is case-sensitive.
func SupportedSubprotocols(supported ...string) func(*http.Request) string {
	supported = slices.Clone(supported)
	return func(r *http.Request) string {
		for c := range offeredSubprotocols(r) {
			if slices.Contains(supported, c) {
				return c
			}
		}
		return ""
	}
}

// offeredSubprotocols yields the client's Sec-WebSocket-Protocol values in
// order.
func offeredSubprotocols(r *http.Request) iter.Seq[string] {
	return func(yield func(string) bool) {
		for _, hdr := range r.Header.Values("Sec-Websocket-Protocol") {
			for c := range strings.SplitSeq(hdr, ",") {
				if !yield(trimOWS(c)) {
					return
				}
			}
		}
	}
}

// AllowedOrigins returns an origin check using case-insensitive [path.Match]
// patterns. Patterns containing "://" match scheme://host; others match only
// the host. allowSameHost accepts an Origin host equal to the request Host.
// An absent Origin is accepted.
//
// Examples:
//
//	AllowedOrigins(true, "*.example.com")              // request host, or any host under example.com
//	AllowedOrigins(false, "https://app.example.com")   // exactly this scheme and host
//	AllowedOrigins(false, "https://*.example.com:443") // scheme + host + port
//
// AllowedOrigins panics on a malformed pattern.
func AllowedOrigins(allowSameHost bool, patterns ...string) func(*http.Request) bool {
	pats := make([]string, len(patterns))
	for i, p := range patterns {
		if _, err := path.Match(strings.ToLower(p), "websocket-origin-probe"); err != nil {
			panic(fmt.Sprintf("websocket: AllowedOrigins: invalid pattern %q: %v", p, err))
		}
		pats[i] = strings.ToLower(p)
	}
	return func(r *http.Request) bool {
		u, err := parseOrigin(r)
		if err != nil {
			return false
		}
		if u == nil {
			return true // no Origin header
		}
		if allowSameHost && strings.EqualFold(r.Host, u.Host) {
			return true
		}
		for _, p := range pats {
			target := u.Host
			if strings.Contains(p, "://") {
				target = u.Scheme + "://" + u.Host
			}
			ok, _ := path.Match(p, strings.ToLower(target))
			if ok {
				return true
			}
		}
		return false
	}
}

// parseOrigin parses the request Origin. It returns (nil, nil) when the header
// is absent and an error when it is malformed or has no host.
func parseOrigin(r *http.Request) (*url.URL, error) {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return nil, nil
	}
	u, err := url.Parse(origin)
	if err != nil {
		return nil, fmt.Errorf("websocket: parse Origin %q: %w", origin, err)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("websocket: missing host in Origin %q", origin)
	}
	return u, nil
}

// sameHost accepts an absent Origin or one whose host equals r.Host.
func sameHost(r *http.Request) bool {
	u, err := parseOrigin(r)
	if err != nil {
		return false
	}
	if u == nil {
		return true
	}
	return strings.EqualFold(r.Host, u.Host)
}
