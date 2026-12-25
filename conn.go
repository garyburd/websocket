package websocket

import (
	"bufio"
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// MessageType identifies a binary or text message. Its zero value is
// [MessageBinary].
type MessageType int

const (
	MessageBinary MessageType = iota
	MessageText
)

// String returns the type name or its decimal value.
func (m MessageType) String() string {
	switch m {
	case MessageBinary:
		return "Binary"
	case MessageText:
		return "Text"
	default:
		return strconv.Itoa(int(m))
	}
}

const (
	defaultWriteBufferSize = 4096
	minWriteBufferSize     = 64 // must exceed maxHeaderLen
)

var (
	// ErrClosed reports local teardown by [Conn.Close], [Reader.Abort], or a
	// panicking callback. A timed-out [Conn.Shutdown] reports [ErrTimeout].
	ErrClosed = errors.New("websocket: connection closed")

	// ErrTimeout reports a liveness or I/O deadline failure.
	ErrTimeout = errors.New("websocket: timeout")

	// ErrProtocol reports a peer protocol violation. The read that detects it
	// sends a close frame but leaves the network connection open; call
	// [Conn.Close] to release it.
	ErrProtocol = errors.New("websocket: protocol error")

	// ErrBadHandshake reports a protocol error in the peer's opening handshake.
	// [Dial] and [Upgrade] wrap it with details. Network errors and local
	// configuration errors do not wrap it.
	ErrBadHandshake = errors.New("websocket: bad handshake")

	// ErrBadStatus reports a [Dial] response with a status other than 101
	// Switching Protocols, such as an HTTP rejection or redirect. It wraps
	// [ErrBadHandshake]. A 101 response that fails validation matches only
	// ErrBadHandshake.
	ErrBadStatus = fmt.Errorf("%w: unexpected status", ErrBadHandshake)

	// ErrCloseSent reports a data write attempted after this endpoint sent a
	// close frame. Stop writing data, but keep reading so the closing
	// handshake completes.
	ErrCloseSent = errors.New("websocket: cannot write after close")

	// ErrInvalidArgument reports a rejected argument or option. The connection
	// remains usable.
	ErrInvalidArgument = errors.New("websocket: invalid argument")

	errReaderScope        = fmt.Errorf("%w: reader used after close", ErrInvalidArgument)
	errWriterScope        = fmt.Errorf("%w: writer used after close", ErrInvalidArgument)
	errReaderAborted      = fmt.Errorf("%w: reader aborted", ErrClosed)
	errInvalidMessageType = fmt.Errorf("%w: message type must be MessageText or MessageBinary", ErrInvalidArgument)

	errWriteTimeout = fmt.Errorf("%w: write timeout", ErrTimeout)

	errReadTimeout = fmt.Errorf("%w: read timeout", ErrTimeout)

	errShutdownTimeout = fmt.Errorf("%w: close handshake not completed", ErrTimeout)

	errConcurrentRead = fmt.Errorf("%w: concurrent read", ErrInvalidArgument)

	errCallbackPanic = fmt.Errorf("%w: callback panicked", ErrClosed)
)

// CallbackError reports that the callback passed to [Conn.Read] or [Conn.Write]
// failed and left the connection usable: the application may handle the error
// and continue. Any other error from those methods means stop.
//
// Another goroutine or the peer can end the connection at any time. The next
// Read or Write then reports it.
//
// Identify a CallbackError with a type assertion on the returned error.
// errors.As also searches the callback's own error, which can hold a
// CallbackError from another connection.
type CallbackError struct {
	// Err is the callback's error, or the source error that failed
	// [Writer.ReadFrom] if the callback did not return it.
	Err error
}

// Error returns the message of the callback's error.
func (e *CallbackError) Error() string { return e.Err.Error() }

// Unwrap returns the callback's error.
func (e *CallbackError) Unwrap() error { return e.Err }

// bufferPools shares buffers among connections with the same buffer size.
var bufferPools sync.Map

func bufferPoolForSize(n int) *sync.Pool {
	if v, ok := bufferPools.Load(n); ok {
		return v.(*sync.Pool)
	}
	p := &sync.Pool{New: func() any {
		b := make([]byte, n)
		return &b
	}}
	actual, _ := bufferPools.LoadOrStore(n, p)
	return actual.(*sync.Pool)
}

// readMonitor is the read watchdog. It tracks two orthogonal clocks on one
// timer: a phase deadline (idle timeout, message body timeout, or close-reply
// bound) and keepalive (time to send a ping, or deadline for a response once
// one is sent).
//
// Both times are zero when no read is in progress: nothing would then consume a
// pong, and a running timer would kill a quiet, live connection.
type readMonitor struct {
	mu    sync.Mutex
	timer *time.Timer

	deadline time.Time
	expiry   string // why the read timed out, if deadline passes

	keepalive    time.Time
	awaitingPong bool // false: ping at keepalive; true: pong due at keepalive

	opts ReadOptions // the active read's options
}

// newStoppedTimer returns a timer that calls f once it is reset and expires.
func newStoppedTimer(f func()) *time.Timer {
	t := time.AfterFunc(time.Hour, f)
	t.Stop()
	return t
}

// resetTimer arms the timer for whichever of deadline and keepalive is sooner,
// or stops it if both are zero. mu is held.
func (m *readMonitor) resetTimer() {
	if next := earliest(m.deadline, m.keepalive); next.IsZero() {
		m.timer.Stop()
	} else {
		m.timer.Reset(time.Until(next))
	}
}

// deadlineAfter returns the time d from now, or the zero time, meaning no
// deadline, if d is not positive.
func deadlineAfter(d time.Duration) time.Time {
	if d <= 0 {
		return time.Time{}
	}
	return time.Now().Add(d)
}

// earliest returns the earlier of a and b, ignoring zero times.
func earliest(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b
	}
	return a
}

// due reports whether the nonzero time t has arrived.
func due(t, now time.Time) bool { return !t.IsZero() && !now.Before(t) }

// terminateConn publishes the first terminal error, then closes the transport.
// Read and write halves adopt the published error when they unblock.
func (c *Conn) terminateConn(err error) error {
	if c.terminalErr.CompareAndSwap(nil, &err) {
		if c.shutdownTimer != nil {
			c.shutdownTimer.Stop()
		}
		// As of Go 1.27, over TLS, unless a write is in flight, crypto/tls's
		// Close first sends a close_notify alert under its own 5 s write
		// deadline, which replaces any deadline set on the connection. If the
		// peer has stopped reading and the send buffer is full, as after a
		// write timeout, Close blocks for up to 5 s, and reads blocked on the
		// connection stay blocked until it returns. Other Go servers, net/http
		// among them, accept this wait, and so does this package: bounding it
		// means reaching beneath the tls.Conn. See go.dev/issue/45162.
		return c.rwc.Close()
	}
	return nil
}

// terminateRead records the sticky read error. reader.busy is held.
func (c *Conn) terminateRead(err error) error {
	return c.terminateReadReply(err, nil, false)
}

// terminateReadReply records the sticky read error and sends a close frame: the
// response to a protocol error, or reply if send is set. reader.busy is held.
func (c *Conn) terminateReadReply(err error, reply []byte, send bool) error {
	if c.reader.terminalErr != nil {
		return c.reader.terminalErr
	}
	var pe *protocolError
	var ce *CloseError
	switch {
	case errors.As(err, &pe):
		reply, send = buildClosePayload(pe.code, pe.text), true
	case errors.As(err, &ce):
	default:
		if e := c.loadTerminalErr(); e != nil {
			err = e
		}
	}
	c.reader.terminalErr = err
	c.pong.cancel()
	if send {
		// The watchdog stays armed across the write, or is armed again if the
		// body had arrived. A writer stalled on a peer that stopped reading
		// holds frame.mu, and with no ControlReplyTimeout only the read's
		// liveness bounds can break the wait. A failed close does not replace
		// the error already recorded.
		c.monitor.boundReply()
		// If ControlReplyTimeout passes while another frame is being written,
		// skip the reply: that write may be progressing within its own deadline.
		deadline := c.frame.controlDeadline()
		if c.frame.lock(deadline) {
			if deadline.IsZero() || time.Until(deadline) > 0 {
				_ = c.writeFrameLocked(opClose, true, c.frame.control[:maxHeaderLen], reply, deadline, errWriteTimeout)
			}
			c.frame.unlock()
		}
	}
	c.monitor.disarm()
	return err
}

const (
	expiryIdle      = "no message within idle timeout"
	expiryBody      = "message body stalled"
	expiryKeepalive = "keepalive ping not answered"
	expiryClose     = "close frame not sent"
)

// startRead installs options and starts the wait for a message.
func (m *readMonitor) startRead(opts *ReadOptions) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if opts == nil {
		opts = &ReadOptions{}
	}
	m.opts = *opts
	m.deadline, m.expiry = deadlineAfter(opts.IdleTimeout), expiryIdle
	m.keepalive, m.awaitingPong = deadlineAfter(opts.KeepaliveInterval), false
	m.resetTimer()
}

// armKeepalive starts or refreshes keepalive without changing the phase
// deadline. Used after inbound control frames and before blocking body reads
// (keepalive must not run while a Read callback does other work, because
// nothing would then read the peer's response).
func (m *readMonitor) armKeepalive() {
	if m.opts.KeepaliveInterval == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.keepalive, m.awaitingPong = deadlineAfter(m.opts.KeepaliveInterval), false
	m.resetTimer()
}

// disarmKeepalive stops keepalive while preserving the phase deadline.
func (m *readMonitor) disarmKeepalive() {
	if m.opts.KeepaliveInterval == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.keepalive, m.awaitingPong = time.Time{}, false
	m.resetTimer()
}

// setBodyDeadline replaces wait liveness with a deadline for the message body.
func (m *readMonitor) setBodyDeadline(t time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deadline, m.expiry = t, expiryBody
	m.keepalive, m.awaitingPong = time.Time{}, false
	m.resetTimer()
}

// boundReply bounds writing a final close frame and stops keepalive. The bound
// is the earlier of the phase deadline and a pending pong deadline. If neither
// is running, it is the shortest of the read's timeouts, if there are any.
func (m *readMonitor) boundReply() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.awaitingPong && (m.deadline.IsZero() || m.keepalive.Before(m.deadline)) {
		m.deadline, m.expiry = m.keepalive, expiryKeepalive
	}
	m.keepalive, m.awaitingPong = time.Time{}, false
	if m.deadline.IsZero() {
		if t := earliest(deadlineAfter(m.opts.MessageTimeout),
			earliest(deadlineAfter(m.opts.IdleTimeout), deadlineAfter(m.opts.KeepaliveTimeout))); !t.IsZero() {
			m.deadline, m.expiry = t, expiryClose
		}
	}
	m.resetTimer()
}

// disarm stops the watchdog. terminateConn does not touch the watchdog, so
// every read-exit path must pass through here.
func (m *readMonitor) disarm() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deadline, m.expiry = time.Time{}, ""
	m.keepalive, m.awaitingPong = time.Time{}, false
	m.timer.Stop()
}

// bodyBuffered reports whether the final frame's complete payload has already
// arrived from the transport, even if the scoped Reader has not consumed it.
func (c *Conn) bodyBuffered() bool {
	return c.reader.final && c.br.Buffered() >= c.reader.remaining
}

// onReadTimer ends an expired read or starts a keepalive ping.
func (c *Conn) onReadTimer() {
	m := &c.monitor
	m.mu.Lock()
	now := time.Now()
	if due(m.deadline, now) {
		expiry := m.expiry
		m.mu.Unlock()
		c.terminateConn(fmt.Errorf("%w: %s", errReadTimeout, expiry))
		return
	}
	if !due(m.keepalive, now) {
		m.mu.Unlock() // the times moved after the timer fired
		return
	}
	if m.awaitingPong {
		m.mu.Unlock()
		c.terminateConn(fmt.Errorf("%w: %s", errReadTimeout, expiryKeepalive))
		return
	}
	pingTimeout := m.opts.KeepaliveTimeout
	if pingTimeout > 0 {
		// Hard keepalive: the peer must respond before the next ping.
		m.keepalive, m.awaitingPong = now.Add(pingTimeout), true
	} else {
		// Soft keepalive: only send pings.
		pingTimeout = m.opts.KeepaliveInterval
		m.keepalive = now.Add(pingTimeout)
	}
	m.resetTimer()
	m.mu.Unlock()
	c.sendPing(pingTimeout)
}

// sendPing writes a keepalive ping unless one is already pending. It waits
// without limit for the frame lock, because the write holding the lock may be
// healthy; the lock is released at the latest when the connection ends. By then
// the ping may be unneeded, which is harmless. timeout bounds only the ping's
// own write.
func (c *Conn) sendPing(timeout time.Duration) {
	if !c.pingPending.CompareAndSwap(false, true) {
		return
	}
	defer c.pingPending.Store(false)
	c.frame.lock(time.Time{})
	defer c.frame.unlock()
	// A failure tears down the connection, which reports it.
	_ = c.writeFrameLocked(opPing, true, c.frame.control[:maxHeaderLen], nil, time.Now().Add(timeout), errWriteTimeout)
}

// pongReply holds the payload of a pong that is waiting for the frame lock.
type pongReply struct {
	mu      sync.Mutex
	payload [maxControlPayload]byte
	n       int

	// waiting is set while a sendPong goroutine is waiting for the frame lock.
	// It sends the payload unless canceled is set.
	waiting  bool
	canceled bool
}

// cancel drops a waiting pong when the read side ends: after a peer's close no
// pong is due, and after any other failure nothing depends on one.
func (p *pongReply) cancel() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.canceled = true
}

// replace updates the payload if a pong is waiting, and reports whether one is.
// RFC 6455 §5.5.3 permits answering only the most recent ping.
func (p *pongReply) replace(payload []byte) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.waiting {
		p.n = copy(p.payload[:], payload)
	}
	return p.waiting
}

// replyPong answers a ping. It never waits for the frame lock: the frame
// holding the lock may itself be waiting for the peer to read, and if the peer
// is in the same position, neither side would read again. reader.busy is held.
func (c *Conn) replyPong(payload []byte) error {
	if c.pong.replace(payload) {
		return nil
	}
	if c.frame.tryLock() {
		defer c.frame.unlock()
		return c.writeFrameLocked(opPong, true, c.frame.control[:maxHeaderLen], payload, c.frame.controlDeadline(), errWriteTimeout)
	}
	c.pong.mu.Lock()
	c.pong.waiting = true // only the reader sets this
	c.pong.n = copy(c.pong.payload[:], payload)
	c.pong.mu.Unlock()
	go c.sendPong()
	return nil
}

// sendPong sends the waiting pong once the frame lock is free, which happens at
// the latest when the connection ends.
func (c *Conn) sendPong() {
	c.frame.lock(time.Time{})
	defer c.frame.unlock()
	p := &c.pong
	p.mu.Lock()
	buf := append(c.frame.control[:maxHeaderLen], p.payload[:p.n]...)
	canceled := p.canceled
	p.waiting = false
	p.mu.Unlock()
	if !canceled {
		// A failure tears down the connection, which reports it.
		_ = c.writeFrameLocked(opPong, true, buf, nil, c.frame.controlDeadline(), errWriteTimeout)
	}
}

// tryLock acquires the frame lock if it is free.
func (f *frame) tryLock() bool {
	select {
	case f.mu <- struct{}{}:
		return true
	default:
		return false
	}
}

// lock acquires the frame lock before deadline. A zero deadline waits forever.
func (f *frame) lock(deadline time.Time) bool {
	// A free lock needs no timer, which would allocate.
	if f.tryLock() {
		return true
	}
	var expired <-chan time.Time // nil blocks forever
	if !deadline.IsZero() {
		t := time.NewTimer(time.Until(deadline))
		defer t.Stop()
		expired = t.C
	}
	select {
	case f.mu <- struct{}{}:
		return true
	case <-expired:
		return false
	}
}

func (f *frame) unlock() { <-f.mu }

// writeFrame writes one serialized frame before deadline.
//
// ErrCloseSent is non-terminal. Any other failure (including a timeout, whether
// before or during the write) tears down the connection.
func (c *Conn) writeFrame(op int, fin bool, buf, overflow []byte, deadline time.Time, timeoutErr error) error {
	if c.frame.closeSent.Load() && op != opPing && op != opPong {
		return ErrCloseSent
	}
	if !c.frame.lock(deadline) {
		if c.frame.closeSent.Load() && op != opPing && op != opPong {
			return ErrCloseSent
		}
		c.terminateConn(timeoutErr)
		return c.loadTerminalErr()
	}
	defer c.frame.unlock()
	return c.writeFrameLocked(op, fin, buf, overflow, deadline, timeoutErr)
}

// writeFrameLocked applies frame state and the write deadline with frame.mu held.
func (c *Conn) writeFrameLocked(op int, fin bool, buf, overflow []byte, deadline time.Time, timeoutErr error) error {
	// Ping and Pong remain valid while a close handshake is pending. Check
	// closeSent first so that a repeated close stays a no-op after teardown.
	if c.frame.closeSent.Load() && op != opPing && op != opPong {
		return ErrCloseSent
	}
	if err := c.loadTerminalErr(); err != nil {
		return err
	}
	armed := !deadline.IsZero()
	if armed {
		d := time.Until(deadline)
		if d <= 0 {
			c.terminateConn(timeoutErr)
			return c.loadTerminalErr()
		}
		c.frame.timeoutErr = timeoutErr
		c.frame.timer.Reset(d)
	}
	err := c.writeFrameData(op, fin, buf, overflow)
	if armed {
		if !c.frame.timer.Stop() {
			// Prefer the timer error over the resulting transport error.
			err = timeoutErr
		}
	}
	if err != nil {
		// An earlier teardown is the cause of err, and its error wins.
		c.terminateConn(err)
		return c.loadTerminalErr()
	}
	if op == opClose {
		c.frame.closeSent.Store(true)
	}
	return nil
}

// onFrameTimer terminates an overdue frame write. No stale guard: the timer
// is armed and stopped under frame.mu around one write, so a fire always
// means that write overran.
func (c *Conn) onFrameTimer() {
	c.terminateConn(c.frame.timeoutErr)
}

// controlDeadline applies ControlReplyTimeout to an automatic response.
func (f *frame) controlDeadline() time.Time {
	return deadlineAfter(f.writeTimeout)
}

// Conn is a WebSocket connection created by [Dial] or [Upgrade]. One goroutine
// may read while any number of goroutines write concurrently.
//
// Keep a read active for the connection's lifetime, even when the application
// only writes; see the package documentation's Connection management section.
type Conn struct {
	rwc io.ReadWriteCloser
	br  *bufio.Reader

	// isServer controls frame masking.
	isServer bool

	maxMessageSize int

	manualCloseResponse bool

	shutdownTimeout time.Duration

	// shutdownTimer bounds the peer close response.
	shutdownTimer *time.Timer

	// pingPending limits the connection to one unsent keepalive ping.
	pingPending atomic.Bool

	pong pongReply

	// Published before closing rwc so blocked operations report the cause.
	terminalErr atomic.Pointer[error]

	subprotocol string

	localAddr, remoteAddr net.Addr

	bufferPool *sync.Pool

	// Lock order: writer.mu, then frame.mu, then monitor.mu or pong.mu.
	// reader.busy is never waited for.
	reader  reader
	writer  writer
	frame   frame
	monitor readMonitor
}

func (c *Conn) loadTerminalErr() error {
	if p := c.terminalErr.Load(); p != nil {
		return *p
	}
	return nil
}

// readStopErr returns the terminal error if it stops reads from delivering
// frames that are already buffered: a local teardown or a timeout. After a
// transport write error, those frames may hold the peer's last messages and
// close code, so reads continue until the closed transport fails.
func (c *Conn) readStopErr() error {
	if err := c.loadTerminalErr(); errors.Is(err, ErrClosed) || errors.Is(err, ErrTimeout) {
		return err
	}
	return nil
}

// reader holds one in-flight inbound message.
type reader struct {
	// busy is set while a read is in progress; a concurrent read fails rather
	// than waits. It guards the fields below.
	busy atomic.Bool

	opcode    int
	remaining int
	declared  int
	final     bool
	err       error
	maskKey   [4]byte
	maskPos   int

	validateUTF8 bool
	utf8State    uint32

	// control holds the payload of the control frame being handled. Nothing
	// retains it after handleControlFrame returns: replies copy it into the
	// frame buffer, and a close reason is copied into a string.
	control [maxControlPayload]byte

	// readers is a ring of message handles, and next indexes the slot for
	// the next message. A pointer into the connection avoids allocating a
	// Reader per message. Closing a message clears its slot, so a handle
	// used after its callback returns an error. A retained handle goes
	// undetected only while its slot serves a later message, len(readers)
	// messages on.
	readers [8]Reader
	next    int

	// Sticky across messages.
	terminalErr error
}

// writer holds one in-flight outbound message.
type writer struct {
	mu      chan struct{}
	opcode  int
	bufp    *[]byte
	n       int
	started bool
	final   bool
	err     error // errWriterScope once the final frame is sent

	// rejected is set when data is written after the final frame.
	rejected bool

	deadline time.Time

	// writers is a ring of message handles, and next indexes the slot for
	// the next message. A pointer into the connection avoids allocating a
	// Writer per message. Closing a message clears its slot, so a handle
	// used after its callback returns an error. A retained handle goes
	// undetected only while its slot serves a later message, len(writers)
	// messages on. Guarded by mu.
	writers [8]Writer
	next    int
}

// frame serializes outbound frames.
type frame struct {
	// A channel permits deadline-bound acquisition.
	mu chan struct{}

	// Bounds transport writes while mu is held.
	timer *time.Timer

	// Error published by onFrameTimer for the write holding mu.
	timeoutErr error

	control [maxHeaderLen + maxControlPayload]byte

	writeTimeout time.Duration

	// Set with mu held.
	closeSent atomic.Bool
}

// newConn wraps an upgraded transport. br may contain post-handshake bytes.
func newConn(rwc io.ReadWriteCloser, br *bufio.Reader, isServer bool, opts ConnOptions) *Conn {
	if br == nil {
		br = bufio.NewReaderSize(rwc, 256)
	}
	bufSize := max(cmp.Or(opts.WriteBufferSize, defaultWriteBufferSize), minWriteBufferSize)
	c := &Conn{
		rwc:                 rwc,
		br:                  br,
		isServer:            isServer,
		maxMessageSize:      cmp.Or(opts.MaxMessageSize, math.MaxInt),
		manualCloseResponse: opts.ManualCloseResponse,
		shutdownTimeout:     opts.ShutdownTimeout,
		bufferPool:          bufferPoolForSize(bufSize),
	}
	c.writer.mu = make(chan struct{}, 1)
	c.frame.mu = make(chan struct{}, 1)
	c.frame.writeTimeout = opts.ControlReplyTimeout
	c.frame.timer = newStoppedTimer(c.onFrameTimer)
	if opts.ShutdownTimeout > 0 {
		c.shutdownTimer = newStoppedTimer(c.onShutdownTimer)
	}
	c.monitor.timer = newStoppedTimer(c.onReadTimer)
	return c
}

// Subprotocol returns the negotiated subprotocol, or "" if none.
func (c *Conn) Subprotocol() string { return c.subprotocol }

// LocalAddr returns the local address of the network connection. It returns
// nil if c came from [Dial] with a custom [DialOptions.Transport] that does not
// report its connection through [httptrace.ClientTrace]; [http.Transport] does.
func (c *Conn) LocalAddr() net.Addr { return c.localAddr }

// RemoteAddr returns the remote address of the network connection: the proxy's
// address if the connection goes through one. It returns nil when
// [Conn.LocalAddr] does.
func (c *Conn) RemoteAddr() net.Addr { return c.remoteAddr }

// Read passes the next message to fn. The [Reader] is valid only during fn;
// unread payload is discarded afterward unless [Reader.Abort] is called.
//
// If fn fails and the connection remains usable, Read returns a
// [*CallbackError] wrapping fn's error, and the read loop may continue. Stop
// the loop on any other error.
//
// If fn fails and the connection cannot be read further, because a read of the
// message failed or fn called [Reader.Abort], Read returns fn's error unwrapped.
// [ErrInvalidArgument] (invalid options or a concurrent read; reads are
// single-goroutine) leaves the connection untouched, but repeating the call
// fails again. Connection errors are sticky: every later Read returns the
// error.
//
// The connection is not read while fn does other work, so pings go unanswered
// and the peer may drop the connection. Hand slow work to another goroutine.
//
// A panic in fn tears down the connection and propagates.
func (c *Conn) Read(opts *ReadOptions, fn func(r *Reader) error) error {
	r, err := c.nextReader(opts)
	if err != nil {
		return err
	}
	panicked := true
	defer func() {
		if panicked {
			// The message cannot be drained safely after a panic.
			c.terminateConn(errCallbackPanic)
			c.terminateRead(errCallbackPanic)
			r.c = nil
			c.endRead()
		}
	}()
	err = fn(r)
	panicked = false
	// closeErr reports any failure to read this message, including one that fn
	// saw and one from draining what fn left unread.
	closeErr := r.close()
	if err == nil {
		return closeErr
	}
	if closeErr == nil && c.loadTerminalErr() == nil {
		return &CallbackError{Err: err}
	}
	return err
}

// nextReader claims the reader and starts the next message.
func (c *Conn) nextReader(opts *ReadOptions) (*Reader, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	if !c.reader.busy.CompareAndSwap(false, true) {
		return nil, errConcurrentRead
	}
	if err := c.reader.terminalErr; err != nil {
		c.endRead()
		return nil, err
	}
	if err := c.readStopErr(); err != nil {
		err = c.terminateRead(err)
		c.endRead()
		return nil, err
	}
	c.monitor.startRead(opts)
	if err := c.readFragment(true); err != nil {
		c.endRead()
		return nil, err
	}
	c.reader.validateUTF8 = c.reader.opcode == opText && !c.monitor.opts.SkipUTF8Validation
	if c.bodyBuffered() {
		c.monitor.disarm()
	} else {
		c.monitor.setBodyDeadline(deadlineAfter(c.monitor.opts.MessageTimeout))
	}
	r := &c.reader.readers[c.reader.next]
	c.reader.next = (c.reader.next + 1) % len(c.reader.readers)
	r.c = c
	return r, nil
}

// endRead stops the watchdog and releases the reader.
func (c *Conn) endRead() {
	c.monitor.disarm()
	c.reader.busy.Store(false)
}

// readFragment consumes controls and installs the next data fragment.
// reader.busy is held; first requires a new data message.
func (c *Conn) readFragment(first bool) error {
	m := &c.reader

	if !first {
		c.monitor.armKeepalive()
	}
	var h frameHeader
	for {
		if err := c.readStopErr(); err != nil {
			return c.terminateRead(err)
		}
		var err error
		h, err = readHeader(c.br, c.isServer)
		if err != nil {
			if err == io.EOF {
				// EOF between frames is an abnormal close.
				err = &CloseError{Code: CloseAbnormalClosure}
			}
			return c.terminateRead(err)
		}
		if !isControlOp(h.opcode) {
			break
		}
		if err := c.handleControlFrame(h); err != nil {
			return err
		}
		c.monitor.armKeepalive()
	}
	if !first {
		c.monitor.disarmKeepalive()
	}

	if first {
		if !isDataOp(h.opcode) {
			return c.terminateRead(peerError(CloseProtocolError, "expected data frame, got opcode %d", h.opcode))
		}
		m.declared = 0
		m.err = nil
		m.opcode = h.opcode
		m.utf8State = utf8Accept
	} else if h.opcode != opContinuation {
		return c.terminateRead(peerError(CloseProtocolError, "expected continuation, got opcode %d", h.opcode))
	}

	// Subtraction avoids overflow in the cumulative size.
	if h.length > c.maxMessageSize-m.declared {
		return c.terminateRead(peerError(CloseMessageTooBig, "message exceeds MaxMessageSize"))
	}
	m.declared += h.length
	m.remaining = h.length
	m.final = h.fin
	m.maskKey = h.maskKey
	m.maskPos = 0
	return nil
}

// Reader streams one inbound message. It is valid only during its [Conn.Read]
// callback.
type Reader struct{ c *Conn }

// Type returns [MessageBinary] or [MessageText].
func (r *Reader) Type() MessageType {
	if r.c != nil && r.c.reader.opcode == opText {
		return MessageText
	}
	return MessageBinary
}

// SetReadDeadline sets the absolute deadline for the current message body. A
// zero value removes the deadline. It overrides [ReadOptions.MessageTimeout].
// Like MessageTimeout, it bounds receiving the body, not the callback's work
// once the whole body has arrived.
//
// Expiry is terminal.
func (r *Reader) SetReadDeadline(t time.Time) error {
	c := r.c
	if c == nil {
		return errReaderScope
	}
	if c.reader.terminalErr != nil {
		return c.reader.terminalErr
	}
	// A body that has fully arrived has nothing left to bound: the deadline
	// covers the transport, not the callback's own work.
	if c.bodyBuffered() {
		return nil
	}
	c.monitor.setBodyDeadline(t)
	return nil
}

// Abort stops reading without draining the current message and sends a
// best-effort close with code and reason.
//
// Arguments that cannot be sent are replaced as described at [Conn.Shutdown].
// After Abort, [Conn.Read] returns the callback error or [ErrClosed]. If the
// connection had already failed, it returns the cause of the failure in place
// of ErrClosed.
//
// Abort leaves the network connection open; call [Conn.Close] to release it.
func (r *Reader) Abort(code CloseCode, reason string) error {
	c := r.c
	if c == nil {
		return errReaderScope
	}
	if c.reader.terminalErr != nil {
		return c.reader.terminalErr
	}
	c.reader.err = c.terminateReadReply(errReaderAborted, closePayload(code, reason), true)
	return nil
}

// closePayload builds a sendable close payload from code and reason for
// Shutdown and Abort. [CloseNoStatusReceived] becomes an empty payload, the
// wire form of "no status".
func closePayload(code CloseCode, reason string) []byte {
	if code == CloseNoStatusReceived {
		return nil
	}
	if !validWireCloseCode(code) {
		code = CloseInternalError
	}
	return buildClosePayload(code, strings.ToValidUTF8(reason, "\uFFFD"))
}

// Read reads message payload and returns [io.EOF] at the message boundary.
func (r *Reader) Read(p []byte) (int, error) {
	c := r.c
	if c == nil {
		return 0, errReaderScope
	}
	m := &c.reader
	if m.err != nil {
		return 0, m.err
	}
	if len(p) == 0 {
		return 0, nil
	}
	if err := c.ensurePayload(); err != nil {
		return 0, err
	}

	want := min(len(p), m.remaining)
	blocking := c.br.Buffered() == 0
	if blocking {
		c.monitor.armKeepalive()
	}
	n, err := c.br.Read(p[:want])
	if blocking {
		c.monitor.disarmKeepalive()
	}
	if c.isServer {
		m.maskPos = maskCopy(p[:n], p[:n], m.maskKey, m.maskPos)
	}
	m.remaining -= n
	if err != nil && m.remaining == 0 {
		// The frame is complete; report err on the next read.
		err = nil
	}
	// Validate first: bytes returned with an error must be valid too.
	if m.validateUTF8 {
		m.utf8State = utf8Validate(m.utf8State, p[:n])
		if m.utf8State == utf8Reject {
			m.err = c.terminateRead(peerError(CloseInvalidData, "invalid UTF-8 in text message"))
			return 0, m.err
		}
	}
	if err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF // payload remains
		}
		m.err = c.terminateRead(err)
		return n, m.err
	}
	if c.bodyBuffered() {
		c.monitor.disarm()
	}
	return n, nil
}

// ensurePayload installs fragments until the current one has payload left. At
// the end of the message it returns io.EOF. Errors are also stored in
// reader.err.
func (c *Conn) ensurePayload() error {
	m := &c.reader
	for m.remaining == 0 {
		if m.final {
			c.monitor.disarm()
			if m.validateUTF8 && m.utf8State != utf8Accept {
				m.err = c.terminateRead(peerError(CloseInvalidData, "incomplete UTF-8 sequence in text message"))
				return m.err
			}
			m.err = io.EOF
			return io.EOF
		}
		if err := c.readFragment(false); err != nil {
			m.err = err
			return m.err
		}
	}
	return nil
}

// WriteTo copies the remaining message payload to dst.
func (r *Reader) WriteTo(dst io.Writer) (int64, error) {
	c := r.c
	if c == nil {
		return 0, errReaderScope
	}
	if c.reader.err != nil {
		if c.reader.err == io.EOF {
			return 0, nil
		}
		return 0, c.reader.err
	}
	bp := c.bufferPool.Get().(*[]byte)
	defer c.bufferPool.Put(bp)
	buf := *bp
	var total int64
	for {
		n, rerr := r.Read(buf)
		if n > 0 {
			wn, werr := dst.Write(buf[:n])
			total += int64(wn)
			if werr != nil {
				return total, werr
			}
			if wn < n {
				return total, io.ErrShortWrite
			}
		}
		if rerr != nil {
			if rerr == io.EOF {
				return total, nil
			}
			return total, rerr
		}
	}
}

// close drains the message and releases the reader.
func (r *Reader) close() error {
	c := r.c
	if c == nil {
		return nil
	}
	_, err := r.WriteTo(io.Discard)
	r.c = nil
	c.endRead()
	return err
}

// ReadMessage reads and returns one complete message.
//
// ReadMessage buffers the whole message in memory. With the default unlimited
// MaxMessageSize, a peer can make it allocate without bound; set
// [ConnOptions.MaxMessageSize] when the peer is untrusted, or stream with
// [Conn.Read].
func (c *Conn) ReadMessage(opts *ReadOptions) ([]byte, MessageType, error) {
	r, err := c.nextReader(opts)
	if err != nil {
		return nil, 0, err
	}
	defer r.close()
	data, err := c.readAll(r)
	return data, r.Type(), err
}

// maxExactAlloc is the largest message that readAll allocates from the frame
// header alone.
const maxExactAlloc = 64 << 10

// readAll reads r's message, of which nothing has been read. A message in a
// single frame is read into one allocation of its exact size. The frame header
// is all that has arrived at that point, so maxExactAlloc limits what a peer
// can make readAll allocate by sending only a header. Other messages are read
// with io.ReadAll, which allocates as the payload arrives.
func (c *Conn) readAll(r *Reader) ([]byte, error) {
	size := c.reader.remaining
	if !c.reader.final || size > maxExactAlloc {
		return io.ReadAll(r)
	}
	data := make([]byte, size)
	n, err := io.ReadFull(r, data)
	if err == nil {
		// End the message, which checks for an incomplete UTF-8 sequence.
		err = c.ensurePayload()
	}
	if err == io.EOF {
		err = nil
	}
	return data[:n], err
}

// DiscardMessages reads data messages and discards them until a read fails,
// then closes c and returns the read error.
//
// It covers the common case of an application that ignores inbound messages.
// See the package documentation's Connection management section for why a
// connection needs an active read and for other options, such as failing the
// connection when a message arrives.
//
// Do not use it with [ConnOptions.ManualCloseResponse]: closing c on the peer's
// close leaves the application no chance to respond.
func DiscardMessages(c *Conn, opts *ReadOptions) error {
	defer c.Close()
	for {
		if err := c.Read(opts, func(*Reader) error { return nil }); err != nil {
			return err
		}
	}
}

// Write passes a streaming message writer to fn and finishes the message when
// fn returns.
//
// ctx bounds only writer acquisition; opts bounds the body.
//
// If fn fails and the connection remains usable, Write returns a
// [*CallbackError] wrapping fn's error, and the application may write again.
// This happens when none of the message has been sent, in which case Write
// discards it, so fn can prepare the message and fail; and when all of it has
// been sent, because fn failed after the write that followed [Writer.Final].
//
// If part of the message has been sent, Write starts a graceful
// [CloseInternalError] handshake, because the message cannot be completed, and
// returns fn's error unwrapped. The message's deadline also bounds sending the
// close; expiry tears down the connection. The first part is sent when fn writes more than
// [ConnOptions.WriteBufferSize] holds. Writing more data after the write that
// finished the message also starts the handshake, because the peer received a
// truncated message; Write then fails even if fn returns nil.
//
// An invalid mt or opts ([ErrInvalidArgument]) and acquisition cancellation
// (errors.Is matches [context.Canceled] or [context.DeadlineExceeded]) also
// leave the connection usable. A writer timeout tears it down, even if nothing
// has been sent.
//
// fn holds the connection's writer: other writes wait until it returns, and a
// Write to c from within fn deadlocks unless its ctx ends. Deadlines take effect
// when the message sends data, so they do not interrupt fn while it waits for
// something else. Prepare slow content before calling Write.
//
// Outbound text is not validated; check untrusted text (e.g. [utf8.Valid])
// before sending, or the peer may close with 1007. A panic in fn tears down
// the connection and propagates.
func (c *Conn) Write(ctx context.Context, mt MessageType, opts *WriteOptions, fn func(*Writer) error) error {
	w, err := c.nextWriter(ctx, mt, opts)
	if err != nil {
		return err
	}
	// Keep the next message out until a failed stream has started shutdown.
	defer func() { <-c.writer.mu }()
	panicked := true
	defer func() {
		if panicked {
			c.terminateConn(errCallbackPanic)
			w.close(errCallbackPanic)
		}
	}()
	err = fn(w)
	panicked = false
	return w.close(err)
}

// nextWriter acquires writer.mu and initializes one message.
func (c *Conn) nextWriter(ctx context.Context, mt MessageType, opts *WriteOptions) (*Writer, error) {
	if err := opts.validate(); err != nil {
		return nil, err
	}
	var opcode int
	switch mt {
	case MessageText:
		opcode = opText
	case MessageBinary:
		opcode = opBinary
	default:
		return nil, errInvalidMessageType
	}
	// Copy the option before waiting for the writer: the caller may change
	// opts once the write has begun.
	var timeout time.Duration
	if opts != nil {
		timeout = opts.MessageTimeout
	}
	// select chooses randomly among ready cases; check ctx first so a done
	// context never acquires the writer.
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("websocket: write not started: %w", err)
	}
	select {
	case c.writer.mu <- struct{}{}:
	case <-ctx.Done():
		return nil, fmt.Errorf("websocket: write not started: %w", ctx.Err())
	}
	if c.frame.closeSent.Load() {
		<-c.writer.mu
		return nil, ErrCloseSent
	}
	if err := c.loadTerminalErr(); err != nil {
		<-c.writer.mu
		return nil, err
	}
	c.writer.opcode = opcode
	c.writer.bufp = c.bufferPool.Get().(*[]byte)
	c.writer.n = 0
	c.writer.started = false
	c.writer.final = false
	c.writer.err = nil
	c.writer.rejected = false
	c.writer.deadline = deadlineAfter(timeout)
	w := &c.writer.writers[c.writer.next]
	c.writer.next = (c.writer.next + 1) % len(c.writer.writers)
	w.c = c
	return w, nil
}

var (
	_ io.StringWriter = (*Writer)(nil)
	_ io.ReaderFrom   = (*Writer)(nil)
	_ io.WriterTo     = (*Reader)(nil)
)

// Writer streams one outbound message and coalesces small writes. It is valid
// only during its [Conn.Write] callback.
type Writer struct{ c *Conn }

// Final makes the next [Writer.Write] or [Writer.WriteString] finish the
// message. It is an optional optimization; [Conn.Write] otherwise finishes the
// message when the callback returns. Writing more data after that write fails
// the message; see [Conn.Write].
func (w *Writer) Final() {
	if m, err := w.message(); err == nil {
		m.final = true
	}
}

func (w *Writer) message() (*writer, error) {
	if w.c == nil {
		return nil, errWriterScope
	}
	m := &w.c.writer
	return m, m.err
}

// messageForData is message for a caller with data to add. It records an attempt
// to extend a finished message.
func (w *Writer) messageForData() (*writer, error) {
	m, err := w.message()
	if err != nil && m != nil && m.err == errWriterScope {
		m.rejected = true
	}
	return m, err
}

// SetWriteDeadline sets the absolute deadline for the current message body. A
// zero value removes the deadline. It overrides [WriteOptions.MessageTimeout].
//
// Expiry is terminal.
func (w *Writer) SetWriteDeadline(t time.Time) error {
	c := w.c
	if c == nil {
		return errWriterScope
	}
	c.writer.deadline = t
	return nil
}

// Write adds p to the message. After [Writer.Final], it also finishes it.
func (w *Writer) Write(p []byte) (int, error) {
	if len(p) == 0 {
		m, err := w.message()
		if err != nil {
			return 0, err
		}
		if m.final {
			return 0, w.flush(true, nil)
		}
		return 0, nil
	}
	m, err := w.messageForData()
	if err != nil {
		return 0, err
	}
	buf := w.buffer()
	capRoom := cap(buf) - maxHeaderLen

	total := len(p)
	fill := copy(buf[maxHeaderLen+m.n:], p)
	m.n += fill
	p = p[fill:]

	// p now fits the buffer. A buffer filled exactly is not flushed until
	// there is more to send: flushing it now would cost an empty final frame
	// if the message ends here.
	if len(p) == 0 && !m.final {
		return total, nil
	}
	if m.final || len(p) >= capRoom {
		if err := w.flush(m.final, p); err != nil {
			return 0, err
		}
		return total, nil
	}
	if err := w.flush(false, nil); err != nil {
		return 0, err
	}
	copy(buf[maxHeaderLen:], p)
	m.n = len(p)
	return total, nil
}

// WriteString is the [io.StringWriter] form of [Writer.Write].
func (w *Writer) WriteString(s string) (int, error) {
	if s == "" {
		return w.Write(nil)
	}
	m, err := w.messageForData()
	if err != nil {
		return 0, err
	}
	// TODO: avoid the []byte conversions here and below; they copy the
	// unbuffered remainder of s, which is costly for large strings.
	if m.final {
		return w.Write([]byte(s))
	}
	fill := copy(w.buffer()[maxHeaderLen+m.n:], s)
	m.n += fill
	n, err := w.Write([]byte(s[fill:]))
	if err != nil {
		return 0, err
	}
	return fill + n, nil
}

func (w *Writer) buffer() []byte { return *w.c.writer.bufp }

// flush writes the staged payload and overflow as one frame.
func (w *Writer) flush(fin bool, overflow []byte) error {
	c := w.c
	m := &c.writer
	op := m.opcode
	if m.started {
		op = opContinuation
	}
	buf := (*m.bufp)[:maxHeaderLen+m.n]
	err := c.writeFrame(op, fin, buf, overflow, m.deadline, errWriteTimeout)
	if err != nil {
		m.err = err
		return err
	}
	m.started = true
	m.n = 0
	if fin {
		m.err = errWriterScope
	}
	return nil
}

// ReadFrom copies r into the message without finishing it.
//
// A source error fails the message, and [Conn.Write] then returns an error as it
// does for a callback error.
func (w *Writer) ReadFrom(r io.Reader) (int64, error) {
	m, err := w.messageForData()
	if err != nil {
		return 0, err
	}
	buf := w.buffer()
	capRoom := cap(buf) - maxHeaderLen
	var total int64
	for {
		// A full buffer is flushed only to make room for the next read.
		if m.n == capRoom {
			if err := w.flush(false, nil); err != nil {
				return total, err
			}
		}
		rd, rerr := r.Read(buf[maxHeaderLen+m.n : cap(buf)])
		m.n += rd
		total += int64(rd)
		if rerr != nil {
			if rerr == io.EOF {
				return total, nil
			}
			m.err = rerr
			return total, rerr
		}
	}
}

// close finishes or fails the message, handles shutdown, and releases its
// buffer and handle. A callback error takes precedence over a writer error.
// Conn.Write holds writer.mu throughout.
func (w *Writer) close(err error) error {
	c := w.c
	if c == nil {
		return err
	}
	m := &c.writer
	defer func() {
		c.bufferPool.Put(m.bufp)
		m.bufp = nil
		w.c = nil
	}()
	if err == nil {
		if m.err == nil {
			err = w.flush(true, nil)
		} else if m.err != errWriterScope || m.rejected {
			err = m.err
		}
	}
	if err == nil {
		return nil
	}
	complete := m.err == errWriterScope && !m.rejected
	if m.started && !complete {
		// The peer has part of a message that will not be completed.
		// Conn.Write holds writer.mu, so the message's deadline applies to
		// the close too; otherwise a stalled peer blocks every writer.
		c.shutdown(CloseInternalError, "", m.deadline)
		return err
	}
	// Every failed flush ends the connection or finds a close already sent, so
	// what remains is an error from the callback or a ReadFrom source.
	if c.loadTerminalErr() == nil && !c.frame.closeSent.Load() {
		return &CallbackError{Err: err}
	}
	return err
}

// WriteMessage sends data as one message and one frame. ctx bounds only writer
// acquisition. Outbound text is not validated.
//
// Pings, pongs, and close frames cannot be sent until the frame is written. To
// let them through while sending a large message on a slow connection, use
// [Conn.Write] and write the message in chunks. Each chunk larger than
// [ConnOptions.WriteBufferSize] is sent as it is written.
func (c *Conn) WriteMessage(ctx context.Context, mt MessageType, opts *WriteOptions, data []byte) error {
	return c.Write(ctx, mt, opts, func(w *Writer) error {
		w.Final()
		_, err := w.Write(data)
		return err
	})
}

// handleControlFrame consumes one validated control-frame header and payload.
func (c *Conn) handleControlFrame(h frameHeader) error {
	if h.length > maxControlPayload {
		return c.terminateRead(peerError(CloseProtocolError, "oversized control frame"))
	}
	if !h.fin {
		return c.terminateRead(peerError(CloseProtocolError, "fragmented control frame"))
	}
	payload := c.reader.control[:h.length]
	if _, err := io.ReadFull(c.br, payload); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF // the header has been read
		}
		return c.terminateRead(err)
	}
	if c.isServer {
		maskCopy(payload, payload, h.maskKey, 0)
	}
	switch h.opcode {
	case opPing:
		if err := c.replyPong(payload); err != nil {
			return c.terminateRead(err)
		}
		return nil
	case opPong:
		return nil
	case opClose:
		code, reason, err := parseClosePayload(payload)
		if err != nil {
			return c.terminateRead(err)
		}
		closeErr := &CloseError{Code: code, Text: reason}
		// In manual mode the unsent response leaves closeSent clear, so the
		// application's remaining writes are not rejected with ErrCloseSent.
		return c.terminateReadReply(closeErr, payload, !c.manualCloseResponse)
	default:
		return c.terminateRead(peerError(CloseProtocolError, "unknown control opcode %d", h.opcode))
	}
}

// Shutdown sends a close frame and returns without waiting for the response.
// Continue reading, then call [Conn.Close]. A message the peer is still
// sending may be cut off; read any inbound message you need to completion
// first.
//
// Arguments that cannot be sent on a close frame are replaced: an invalid code
// is sent as [CloseInternalError], each run of invalid UTF-8 in the reason as
// U+FFFD, and a reason longer than 123 bytes is truncated at a rune boundary.
// A reason given with [CloseNoStatusReceived] is dropped.
//
// [ConnOptions.ShutdownTimeout] bounds both sending and waiting. Expiry tears
// down the connection with [ErrTimeout].
// Shutdown is safe for concurrent use and is a no-op, returning nil, when
// closing has begun.
func (c *Conn) Shutdown(code CloseCode, reason string) error {
	return c.shutdown(code, reason, time.Time{})
}

// shutdown implements Shutdown. A nonzero sendBy also bounds sending the close.
func (c *Conn) shutdown(code CloseCode, reason string, sendBy time.Time) error {
	if c.loadTerminalErr() != nil {
		return nil
	}
	// Sending and receiving share one shutdown budget.
	deadline := deadlineAfter(c.shutdownTimeout)
	err := c.writeFrame(opClose, true, c.frame.control[:maxHeaderLen], closePayload(code, reason), earliest(deadline, sendBy), errShutdownTimeout)
	if errors.Is(err, ErrCloseSent) || errors.Is(err, ErrClosed) {
		return nil
	}
	if err != nil {
		return err
	}
	// A teardown racing this Reset may leave the timer armed. Its fire is then a
	// no-op, at the cost of keeping c reachable until the timeout expires.
	if c.shutdownTimer != nil {
		c.shutdownTimer.Reset(time.Until(deadline))
	}
	return nil
}

// onShutdownTimer terminates an overdue close handshake. No stale guard: the
// timer is armed once and only ever fires to tear the connection down; a
// late fire reaches terminateConn as a no-op.
func (c *Conn) onShutdownTimer() {
	c.terminateConn(errShutdownTimeout)
}

// Close immediately closes the transport and unblocks active reads and writes.
// It is concurrent-safe and idempotent. Use [Conn.Shutdown] first for a graceful
// close.
func (c *Conn) Close() error {
	return c.terminateConn(ErrClosed)
}

// writeFrameData writes one frame. buf reserves maxHeaderLen bytes before its
// payload; overflow contains additional payload. frame.mu is held.
func (c *Conn) writeFrameData(op int, fin bool, buf, overflow []byte) error {
	// Coalesce the header with as much overflow as the buffer permits: the
	// rwc has no net.Buffers, so a lone header segment risks Nagle splitting
	// it from the body.
	dataLen := len(buf) - maxHeaderLen
	total := dataLen + len(overflow)
	k := min(cap(buf)-len(buf), len(overflow))
	dataEnd := maxHeaderLen + dataLen
	end := dataEnd + k

	var key [4]byte
	if !c.isServer {
		rand.Read(key[:]) // documented never to fail
	}

	var hdr [maxHeaderLen]byte
	hdrLen := buildHeader(hdr[:], c.isServer, op, fin, total, key)
	hdrStart := maxHeaderLen - hdrLen
	copy(buf[hdrStart:maxHeaderLen], hdr[:hdrLen])

	if c.isServer {
		copy(buf[dataEnd:end], overflow[:k])
		if _, err := c.rwc.Write(buf[hdrStart:end]); err != nil {
			return err
		}
		if rest := overflow[k:]; len(rest) > 0 {
			_, err := c.rwc.Write(rest)
			return err
		}
		return nil
	}

	// Stage overflow through buf so masking does not mutate the caller's slice.
	pos := maskCopy(buf[maxHeaderLen:dataEnd], buf[maxHeaderLen:dataEnd], key, 0)
	pos = maskCopy(buf[dataEnd:end], overflow[:k], key, pos)
	if _, err := c.rwc.Write(buf[hdrStart:end]); err != nil {
		return err
	}
	for rest := overflow[k:]; len(rest) > 0; {
		take := min(cap(buf), len(rest))
		pos = maskCopy(buf[:take], rest[:take], key, pos)
		if _, err := c.rwc.Write(buf[:take]); err != nil {
			return err
		}
		rest = rest[take:]
	}
	return nil
}
