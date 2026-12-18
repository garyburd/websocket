package websocket

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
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

	// net/http requires HTTP scheme names.
	switch {
	case len(rawURL) >= 5 && strings.EqualFold(rawURL[:5], "ws://"):
		rawURL = "http://" + rawURL[5:]
	case len(rawURL) >= 6 && strings.EqualFold(rawURL[:6], "wss://"):
		rawURL = "https://" + rawURL[6:]
	}

	req, err := http.NewRequestWithContext(ctx, "GET", rawURL, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: build request: %w", ErrInvalidArgument, err)
	}
	if header != nil {
		req.Header = header.Clone()
	}
	// net/http sends req.Host and ignores Header["Host"]. Match any case, like
	// isManagedHeader: net/http would send a "host" key as a second Host line.
	for k, vs := range req.Header {
		if strings.EqualFold(k, "Host") {
			if len(vs) > 0 {
				req.Host = vs[0]
			}
			delete(req.Header, k)
		}
	}
	// http.Client does this for other requests; a RoundTripper does not.
	if u := req.URL.User; u != nil && req.Header.Get("Authorization") == "" {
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
	req = req.WithContext(httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			localAddr, remoteAddr = info.Conn.LocalAddr(), info.Conn.RemoteAddr()
		},
	}))

	// TODO: consider calling useRFCHeaderKeys(req.Header) here for servers that
	// match header names case-sensitively. The cost: a RoundTripper that reads
	// these headers with http.Header methods would no longer find them.
	resp, err := rt.RoundTrip(req)
	if err != nil {
		return nil, nil, http2Hint(rt, fmt.Errorf("websocket: handshake: %w", err))
	}
	fail := func(err error) (*Conn, *http.Response, error) {
		captureResponseBody(resp, opts.ResponseBodyLimit)
		return nil, resp, err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		return fail(http2Hint(rt, fmt.Errorf("%w %d", ErrBadStatus, resp.StatusCode)))
	}
	if !tokenListHas(resp.Header.Values("Upgrade"), "websocket") {
		return fail(fmt.Errorf("%w: response missing Upgrade: websocket", ErrBadHandshake))
	}
	if !tokenListHas(resp.Header.Values("Connection"), "upgrade") {
		return fail(fmt.Errorf("%w: response missing Connection: upgrade", ErrBadHandshake))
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

// http2Hint identifies transports that may negotiate unsupported HTTP/2.
func http2Hint(rt http.RoundTripper, err error) error {
	t, ok := rt.(*http.Transport)
	if !ok || t.TLSClientConfig == nil {
		return err
	}
	for _, proto := range t.TLSClientConfig.NextProtos {
		if proto != "http/1.1" {
			return fmt.Errorf("%w (Transport's TLSClientConfig.NextProtos advertises %q; "+
				"a tls.Config shared with net/http negotiates HTTP/2, which cannot carry the WebSocket upgrade)", err, proto)
		}
	}
	return err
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
