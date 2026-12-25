package websocket

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// connConfig is the configuration that newTestConn's overrides modify.
type connConfig struct {
	ConnOptions
	isServer bool
}

// newTestConn builds a *Conn over rwc with conservative defaults (specific
// tests pass overrides via the variadic option) and closes it at cleanup, for
// tests that supply their own transport.
func newTestConn(t *testing.T, rwc io.ReadWriteCloser, opts ...func(*connConfig)) *Conn {
	t.Helper()
	cfg := connConfig{
		ControlReplyTimeout: 10 * time.Second,
		ShutdownTimeout:     testShutdownTimeout,
		MaxMessageSize:      1 << 20,
		WriteBufferSize:     4096,
	}
	for _, o := range opts {
		o(&cfg)
	}
	c := newConn(rwc, nil, cfg.isServer, cfg.ConnOptions)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// connPair returns a *Conn wired up to a peer-side net.Conn the test uses
// to simulate the server.
func connPair(t *testing.T, opts ...func(*connConfig)) (*Conn, net.Conn) {
	t.Helper()
	a, b := net.Pipe()
	c := newTestConn(t, a, opts...)
	// Registered after newTestConn's cleanup so it runs first: closing the
	// peer side makes any in-flight or trailing rwc.Write inside c.Close
	// fail fast instead of blocking until the write timer fires.
	t.Cleanup(func() { _ = b.Close() })
	return c, b
}

// testShutdownTimeout is the connection's ShutdownTimeout in tests where the
// handshake completes and the bound is not meant to fire.
const testShutdownTimeout = 10 * time.Second

func withServer(isServer bool) func(*connConfig) {
	return func(c *connConfig) { c.isServer = isServer }
}

func withWriteTimeout(d time.Duration) func(*connConfig) {
	return func(c *connConfig) { c.ControlReplyTimeout = d }
}

func withShutdownTimeout(d time.Duration) func(*connConfig) {
	return func(c *connConfig) { c.ShutdownTimeout = d }
}

func withMaxMsg(n int) func(*connConfig) {
	return func(c *connConfig) { c.MaxMessageSize = n }
}

func withBufSize(n int) func(*connConfig) {
	return func(c *connConfig) { c.WriteBufferSize = n }
}

func withManualCloseResponse() func(*connConfig) {
	return func(c *connConfig) { c.ManualCloseResponse = true }
}

// appendFrame appends one frame as the peer of a connection with the given
// role would send it: masked when the connection is a server.
func appendFrame(dst []byte, isServer bool, fin bool, op int, payload []byte) []byte {
	var hdr [maxHeaderLen]byte
	key := [4]byte{0x37, 0xfa, 0x21, 0x3d}
	n := buildHeader(hdr[:], !isServer, op, fin, len(payload), key)
	dst = append(dst, hdr[:n]...)
	start := len(dst)
	dst = append(dst, payload...)
	if isServer {
		maskCopy(dst[start:], dst[start:], key, 0)
	}
	return dst
}

// writePeerFrame writes one unmasked frame from the peer side. It returns the
// write error instead of failing the test, so tests can ignore failures that
// occur after the conn has decided to close.
func writePeerFrame(w io.Writer, fin bool, opcode int, payload []byte) error {
	_, err := w.Write(appendFrame(nil, false, fin, opcode, payload))
	return err
}

type peerFrame struct {
	fin     bool
	opcode  int
	payload []byte
}

// readPeerFrame reads one client-masked frame from the peer side. On
// any underlying read error it calls t.Errorf and returns the zero
// peerFrame; the caller's assertions on the returned frame then fail
// in the main test goroutine. (t.Fatal/FailNow must not be called
// from a non-test goroutine.)
func readPeerFrame(t *testing.T, r io.Reader) peerFrame {
	t.Helper()
	var hdr [2]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		t.Errorf("peer read header: %v", err)
		return peerFrame{}
	}
	f := peerFrame{
		fin:    hdr[0]&0x80 != 0,
		opcode: int(hdr[0] & 0x0F),
	}
	if hdr[1]&0x80 == 0 {
		t.Errorf("client frame not masked")
		return peerFrame{}
	}
	length := int(hdr[1] & 0x7F)
	switch length {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			t.Errorf("peer read ext-len: %v", err)
			return peerFrame{}
		}
		length = int(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			t.Errorf("peer read ext-len: %v", err)
			return peerFrame{}
		}
		length = int(binary.BigEndian.Uint64(ext[:]))
	}
	var key [4]byte
	if _, err := io.ReadFull(r, key[:]); err != nil {
		t.Errorf("peer read mask key: %v", err)
		return peerFrame{}
	}
	if length > 0 {
		f.payload = make([]byte, length)
		if _, err := io.ReadFull(r, f.payload); err != nil {
			t.Errorf("peer read payload: %v", err)
			return peerFrame{}
		}
		for i := range f.payload {
			f.payload[i] ^= key[i%4]
		}
	}
	return f
}

// readPeerMessage reads client-masked frames from the peer side through the
// first one with FIN set. It returns the frames and their joined payloads.
func readPeerMessage(t *testing.T, r io.Reader) ([]peerFrame, []byte) {
	t.Helper()
	var frames []peerFrame
	var payload []byte
	for {
		f := readPeerFrame(t, r)
		frames = append(frames, f)
		payload = append(payload, f.payload...)
		if f.fin || t.Failed() {
			return frames, payload
		}
	}
}

// wantClose checks that f is a close frame with the given status code.
func wantClose(t *testing.T, f peerFrame, code CloseCode) {
	t.Helper()
	if f.opcode != opClose || len(f.payload) < 2 || CloseCode(binary.BigEndian.Uint16(f.payload)) != code {
		t.Errorf("peer got %+v, want a close frame with code %d", f, code)
	}
}

// wantCloseError checks that err is a *CloseError with the given code.
func wantCloseError(t *testing.T, err error, code CloseCode) {
	t.Helper()
	if ce, ok := errors.AsType[*CloseError](err); !ok || ce.Code != code {
		t.Errorf("err = %v, want *CloseError with code %d", err, code)
	}
}

// wantCallbackError checks that err is a *CallbackError holding want.
func wantCallbackError(t *testing.T, err, want error) {
	t.Helper()
	if ce, ok := err.(*CallbackError); !ok || ce.Err != want {
		t.Errorf("err = %#v, want *CallbackError holding %v", err, want)
	}
}

// wantMessage reads the next message and checks its type and payload.
func wantMessage(t *testing.T, c *Conn, opts *ReadOptions, mt MessageType, payload string) {
	t.Helper()
	data, got, err := c.ReadMessage(opts)
	if err != nil || got != mt || string(data) != payload {
		t.Errorf("ReadMessage = %q, %v, %v; want %q, %v", data, got, err, payload, mt)
	}
}

// goRead starts a ReadMessage and returns a channel that receives its error.
func goRead(c *Conn, opts *ReadOptions) <-chan error {
	done := make(chan error, 1)
	go func() {
		_, _, err := c.ReadMessage(opts)
		done <- err
	}()
	return done
}

// goWrite starts a text WriteMessage and returns a channel that receives its
// error.
func goWrite(c *Conn, opts *WriteOptions, data string) <-chan error {
	done := make(chan error, 1)
	go func() { done <- c.WriteMessage(context.Background(), MessageText, opts, []byte(data)) }()
	return done
}

// drainPeer reads and discards everything the conn writes until the
// peer connection is closed. Used in tests that just need the peer to
// not deadlock the conn.
func drainPeer(peer net.Conn) {
	var buf [512]byte
	for {
		_ = peer.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := peer.Read(buf[:]); err != nil {
			return
		}
	}
}

// fragments splits payload across len(sizes) data frames. sizes must
// sum to len(payload). The first frame carries op; the rest carry
// opContinuation; only the last has FIN=1.
func fragments(op int, payload []byte, sizes ...int) []peerFrame {
	out := make([]peerFrame, len(sizes))
	off := 0
	for i, n := range sizes {
		fop := opContinuation
		if i == 0 {
			fop = op
		}
		out[i] = peerFrame{
			fin:     i == len(sizes)-1,
			opcode:  fop,
			payload: payload[off : off+n],
		}
		off += n
	}
	return out
}

// fakeRWC is an in-memory transport. Read serves r, or reports io.EOF if r is
// nil. Write appends to w, or discards if w is nil. Close is a no-op.
type fakeRWC struct {
	r io.Reader
	w io.Writer
}

func (f *fakeRWC) Read(p []byte) (int, error) {
	if f.r == nil {
		return 0, io.EOF
	}
	return f.r.Read(p)
}

func (f *fakeRWC) Write(p []byte) (int, error) {
	if f.w == nil {
		return len(p), nil
	}
	return f.w.Write(p)
}

func (f *fakeRWC) Close() error { return nil }

// newTestServer starts Go 1.27's in-memory test network. It returns the
// server's ws:// URL and the transport Dial must use to reach it.
func newTestServer(t testing.TB, handler http.Handler) (string, *http.Transport) {
	t.Helper()
	srv := httptest.NewTestServer(t, handler)
	// The server has no URL until its client is created.
	transport := srv.Client().Transport.(*http.Transport)
	return "ws" + strings.TrimPrefix(srv.URL, "http"), transport
}

// hijackRecorder is a ResponseRecorder whose Hijack returns conn.
type hijackRecorder struct {
	*httptest.ResponseRecorder
	conn net.Conn
}

func (h *hijackRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return h.conn, bufio.NewReadWriter(bufio.NewReader(h.conn), bufio.NewWriter(h.conn)), nil
}

// setHeaderLines sets a header that may be repeated: a NUL in value, which
// net/http does not allow in a header, separates the lines.
func setHeaderLines(h http.Header, name, value string) {
	h[http.CanonicalHeaderKey(name)] = strings.Split(value, "\x00")
}

// dialResponseRT answers every request with a response built from its
// fields. Header fields may hold several lines; see setHeaderLines. echoAccept derives Sec-WebSocket-Accept from the request's actual
// challenge: the only way an input can pass Dial's accept check, since the
// challenge is freshly random on every call.
type dialResponseRT struct {
	status                      int
	upgrade, connection, accept string
	extensions, subprotocol     string
	echoAccept, writableBody    bool
}

func (rt *dialResponseRT) RoundTrip(req *http.Request) (*http.Response, error) {
	h := make(http.Header)
	setHeaderLines(h, "Upgrade", rt.upgrade)
	setHeaderLines(h, "Connection", rt.connection)
	setHeaderLines(h, "Sec-WebSocket-Accept", rt.accept)
	if rt.echoAccept {
		h["Sec-Websocket-Accept"][0] = computeAcceptKey(req.Header.Get("Sec-WebSocket-Key"))
	}
	setHeaderLines(h, "Sec-WebSocket-Extensions", rt.extensions)
	setHeaderLines(h, "Sec-WebSocket-Protocol", rt.subprotocol)
	var body = io.NopCloser(strings.NewReader("rejected"))
	if rt.writableBody {
		// An io.ReadWriteCloser, as a hijacked connection's body is.
		body = &fakeRWC{}
	}
	return &http.Response{StatusCode: rt.status, Header: h, Body: body, Request: req}, nil
}
