package websocket

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"slices"
	"strings"
)

// Dial opens a WebSocket connection. header may contain application headers
// such as Origin, Cookie, and Authorization.
//
// header must not set Upgrade, Connection, or Sec-WebSocket-* headers, which
// Dial manages. Configure subprotocols through [DialOptions.Subprotocols].
//
// A Host entry in header replaces the URL's host in the request's Host header.
// It does not change the address dialed or, for wss, the server name that TLS
// verifies; set ServerName in the transport's [tls.Config] for that.
//
// Dial sends a username and password in the URL as Basic credentials, unless
// header sets Authorization.
//
// ctx bounds only the handshake. Use [Conn.Shutdown], [Conn.Close],
// [ReadOptions], and [WriteOptions] after Dial returns.
//
// Dial does not follow redirects. A response other than 101 returns
// [ErrBadStatus] and the response with up to [DialOptions.ResponseBodyLimit]
// body bytes. A 101 response that fails validation returns [ErrBadHandshake]
// and the response with an empty body. On success, the [Conn] owns the
// response body. The caller need not close either returned body.
func Dial(ctx context.Context, rawURL string, opts *DialOptions, header http.Header) (*Conn, *http.Response, error) {
	if opts == nil {
		opts = &DialOptions{}
	}
	if err := opts.validate(); err != nil {
		return nil, nil, err
	}
	for k := range header {
		if isManagedHeader(k) {
			return nil, nil, fmt.Errorf("%w: header must not set %q, which Dial manages", ErrInvalidArgument, k)
		}
	}
	for _, p := range opts.Subprotocols {
		if !isToken(p) {
			return nil, nil, fmt.Errorf("%w: subprotocol %q is not a valid token", ErrInvalidArgument, p)
		}
	}
	rt := opts.Transport
	if rt == nil {
		rt = &http.Transport{
			Proxy:             http.ProxyFromEnvironment,
			DisableKeepAlives: true,
			TLSNextProto:      map[string]func(string, *tls.Conn) http.RoundTripper{},
		}
	}

	challenge := generateChallengeKey()

	// Parse the URL here so that a failure reports only the cause: the
	// *url.Error that net/http returns quotes the whole URL, which may hold a
	// password.
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: parse URL: %w", ErrInvalidArgument, urlErrCause(err))
	}
	// net/http requires HTTP scheme names. Parse lowercases the scheme.
	switch u.Scheme {
	case "ws":
		u.Scheme = "http"
	case "wss":
		u.Scheme = "https"
	}

	req, err := http.NewRequestWithContext(ctx, "GET", u.String(), nil)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: build request: %w", ErrInvalidArgument, urlErrCause(err))
	}
	if header != nil {
		req.Header = header.Clone()
	}
	// net/http sends req.Host and ignores Header["Host"]. Match any case, like
	// isManagedHeader: net/http would send a "host" key as a second Host line.
	// Check Authorization case-insensitively for the same reason.
	var hasAuth bool
	for k, vs := range req.Header {
		switch {
		case strings.EqualFold(k, "Host"):
			if len(vs) > 0 {
				req.Host = vs[0]
			}
			delete(req.Header, k)
		case strings.EqualFold(k, "Authorization"):
			if slices.ContainsFunc(vs, func(v string) bool { return v != "" }) {
				hasAuth = true
			}
		}
	}
	// http.Client does this for other requests; a RoundTripper does not.
	if u := req.URL.User; u != nil && !hasAuth {
		for k := range req.Header {
			if strings.EqualFold(k, "Authorization") {
				delete(req.Header, k)
			}
		}
		password, _ := u.Password()
		req.SetBasicAuth(u.Username(), password)
	}
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Sec-Websocket-Key", challenge)
	req.Header.Set("Sec-Websocket-Version", "13")
	if len(opts.Subprotocols) > 0 {
		req.Header.Set("Sec-Websocket-Protocol", strings.Join(opts.Subprotocols, ", "))
	}

	// The response body hides the network connection; a trace reports it. Hooks
	// the caller put on ctx still run. Keep only the addresses, because the
	// transport owns the connection.
	var localAddr, remoteAddr net.Addr
	var negotiatedHTTP2 bool
	req = req.WithContext(httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			localAddr, remoteAddr = info.Conn.LocalAddr(), info.Conn.RemoteAddr()
			tc, ok := info.Conn.(*tls.Conn)
			negotiatedHTTP2 = ok && tc.ConnectionState().NegotiatedProtocol == "h2"
		},
	}))

	// TODO: consider calling useRFCHeaderKeys(req.Header) here for servers that
	// match header names case-sensitively. The cost: a RoundTripper that reads
	// these headers with http.Header methods would no longer find them.
	resp, err := rt.RoundTrip(req)
	if err != nil {
		return nil, nil, http2Hint(negotiatedHTTP2, nil, fmt.Errorf("websocket: handshake: %w", err))
	}
	fail := func(err error) (*Conn, *http.Response, error) {
		captureResponseBody(resp, opts.ResponseBodyLimit)
		return nil, resp, err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		return fail(http2Hint(negotiatedHTTP2, resp, fmt.Errorf("%w %d", ErrBadStatus, resp.StatusCode)))
	}
	if !tokenListHas(resp.Header.Values("Upgrade"), "websocket") {
		return fail(fmt.Errorf("%w: response missing Upgrade: websocket", ErrBadHandshake))
	}
	if !tokenListHas(resp.Header.Values("Connection"), "upgrade") {
		return fail(fmt.Errorf("%w: response missing Connection: upgrade", ErrBadHandshake))
	}
	// RFC 6455 permits at most one occurrence of either response header.
	// Header.Get alone would hide an invalid selection after the first line.
	for _, name := range []string{"Sec-WebSocket-Accept", "Sec-WebSocket-Protocol"} {
		if len(resp.Header.Values(name)) > 1 {
			return fail(fmt.Errorf("%w: repeated response %s", ErrBadHandshake, name))
		}
	}
	if resp.Header.Get("Sec-Websocket-Accept") != computeAcceptKey(challenge) {
		return fail(fmt.Errorf("%w: response Sec-WebSocket-Accept does not match Sec-WebSocket-Key", ErrBadHandshake))
	}
	// No WebSocket extensions are implemented. Check every line: the header
	// may be repeated, and an empty line may precede one that selects an
	// extension.
	for _, ext := range resp.Header.Values("Sec-Websocket-Extensions") {
		if ext != "" {
			return fail(fmt.Errorf("%w: unsupported extension %q", ErrBadHandshake, ext))
		}
	}
	subprotocol := resp.Header.Get("Sec-Websocket-Protocol")
	if subprotocol != "" && !slices.Contains(opts.Subprotocols, subprotocol) {
		return fail(fmt.Errorf("%w: server selected subprotocol %q which was not offered", ErrBadHandshake, subprotocol))
	}
	rwc, ok := resp.Body.(io.ReadWriteCloser)
	if !ok {
		// The Transport, not the server, produced this body.
		return fail(fmt.Errorf("%w: 101 response body of type %T is not writable; "+
			"DialOptions.Transport must return an io.ReadWriteCloser body for a 101 response",
			ErrInvalidArgument, resp.Body))
	}

	c := newConn(rwc, nil, false, opts.ConnOptions)
	c.subprotocol = subprotocol
	c.localAddr, c.remoteAddr = localAddr, remoteAddr
	return c, resp, nil
}

// urlErrCause returns the cause of a [*url.Error] without the URL it quotes,
// which may hold a password. Other errors are returned unchanged.
func urlErrCause(err error) error {
	if ue, ok := errors.AsType[*url.Error](err); ok {
		return ue.Err
	}
	return err
}

// http2Hint explains a handshake that failed because the connection uses
// HTTP/2. For an upgrade request, [http.Transport] offers only HTTP/1.1 in the
// TLS handshakes it performs, whatever its configuration, so the usual cause is
// a DialTLSContext that negotiates HTTP/2 itself.
func http2Hint(negotiated bool, resp *http.Response, err error) error {
	if !negotiated && (resp == nil || resp.ProtoMajor < 2) {
		return err
	}
	return fmt.Errorf("%w (the connection uses HTTP/2, which cannot carry the WebSocket upgrade; "+
		"DialOptions.Transport, including any DialTLSContext, must negotiate HTTP/1.1)", err)
}

// captureResponseBody replaces a failed response body with up to limit bytes.
// A 101 body is an upgraded connection and is never read.
func captureResponseBody(resp *http.Response, limit int) {
	var buf []byte
	if limit > 0 && resp.StatusCode != http.StatusSwitchingProtocols {
		buf, _ = io.ReadAll(io.LimitReader(resp.Body, int64(limit)))
	}
	resp.Body.Close()
	resp.Body = io.NopCloser(bytes.NewReader(buf))
}
