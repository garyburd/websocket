package websocket

import (
	"fmt"
	"net/http"
	"time"
)

// ConnOptions configures a [Conn]. It is embedded in [DialOptions] and
// [UpgradeOptions], so its fields can be set directly in their literals. Zero
// values disable optional behavior; WriteBufferSize defaults to 4 KiB.
type ConnOptions struct {
	// ControlReplyTimeout bounds automatic pong and close writes. Zero sets no
	// bound of its own; the timeouts in the read's [ReadOptions] still apply. It
	// does not apply to keepalive pings, [Conn.Shutdown], or data messages.
	//
	// A pong does not make the read wait for a data frame that is being
	// written. The pong is sent after that frame, and the bound starts then. If
	// more pings arrive first, only the most recent is answered.
	//
	// Otherwise the read writes the pong itself, and blocks if the network's
	// send buffer is full because the peer is not reading. Two endpoints in
	// that state at once deadlock unless one sets this timeout or a timeout in
	// its ReadOptions.
	ControlReplyTimeout time.Duration

	// ShutdownTimeout bounds both sending a close and waiting for its response.
	// Expiry tears down the connection with [ErrTimeout]. Zero waits indefinitely.
	ShutdownTimeout time.Duration

	// MaxMessageSize limits one inbound message. Exceeding it sends
	// [CloseMessageTooBig] and returns [ErrProtocol]. Zero is unlimited.
	//
	// Servers should set a limit; see [Conn.ReadMessage].
	MaxMessageSize int

	// WriteBufferSize is the per-frame coalescing buffer size. Zero uses 4 KiB;
	// values below 64 use 64.
	//
	// A client masks outbound payload through this buffer, so it writes a
	// large message to the network in pieces of this size. A client that sends
	// large messages should raise it.
	WriteBufferSize int

	// ManualCloseResponse disables the automatic response to a peer close.
	// The application may finish pending writes, then call [Conn.Shutdown].
	ManualCloseResponse bool
}

// DialOptions configures [Dial]. Zero values disable optional behavior.
//
// Dial reads the options only during the call.
type DialOptions struct {
	ConnOptions

	// Transport performs the HTTP upgrade. If nil, Dial uses an
	// [http.Transport] with HTTP/2 disabled and [http.ProxyFromEnvironment].
	//
	// A custom transport must use HTTP/1.1 and return an [io.ReadWriteCloser]
	// as the body of a 101 response. The body must allow one Read, one Write,
	// and Close to run concurrently, with Close unblocking the other two, as a
	// [net.Conn] does. The standard [http.Transport] meets both requirements.
	// It uses HTTP/1.1 for the upgrade even if it is configured for HTTP/2, but
	// a DialTLSContext function must not negotiate "h2" itself.
	Transport http.RoundTripper

	// Subprotocols lists Sec-WebSocket-Protocol values in preference order.
	// Each value must be a nonempty HTTP token. See [Conn.Subprotocol].
	Subprotocols []string

	// ResponseBodyLimit limits the captured body of a failed handshake. Zero
	// discards it. A malformed 101 body is always discarded because it is the
	// upgraded connection, not an HTTP error body.
	ResponseBodyLimit int
}

// UpgradeOptions configures [Upgrade]. Zero values disable optional behavior.
//
// Upgrade reads the options only during the call.
type UpgradeOptions struct {
	ConnOptions

	// SelectSubprotocol selects a value offered in Sec-WebSocket-Protocol.
	// Return "" for none. Upgrade fails if it returns a value the client did
	// not offer. See [SupportedSubprotocols].
	//
	// RFC 6455 allows a server to select none of the offered values, and
	// Upgrade then accepts the connection, but browsers and some other clients
	// fail a connection for which they offered subprotocols and the server
	// selected none. The same applies when SelectSubprotocol is nil.
	SelectSubprotocol func(*http.Request) string

	// CheckOrigin approves the Origin header. If nil, Upgrade accepts an absent
	// Origin or one whose host equals the request Host. See [AllowedOrigins].
	// Browsers do not apply CORS to WebSocket upgrades, so a permissive check
	// invites cross-site WebSocket hijacking.
	CheckOrigin func(*http.Request) bool

	// ResponseHeader adds headers to the 101 response. It must not set
	// Upgrade, Connection, or Sec-WebSocket-* headers, which Upgrade manages.
	ResponseHeader http.Header

	// OnError writes the response when Upgrade rejects a request. status is
	// the HTTP status and err is the error Upgrade returns. The callback must
	// not hijack or write a success status. If nil, Upgrade uses [http.Error].
	OnError func(w http.ResponseWriter, r *http.Request, status int, err error)
}

// ReadOptions configures one [Conn.Read] or [Conn.ReadMessage]. Nil disables
// read-side liveness checks.
//
// A read copies the options when it begins. IdleTimeout applies before a
// message; MessageTimeout and [Reader.SetReadDeadline] apply to its body.
// Keepalive applies whenever the read is waiting for the peer, before a message
// or within one, but not while a [Conn.Read] callback does other work.
//
// Keepalive detects a silent peer, not a slow one: a peer that sends a message
// a byte at a time satisfies it. Set MessageTimeout too if the peer is
// untrusted.
type ReadOptions struct {
	// IdleTimeout bounds the wait for the next data message. Control frames do
	// not reset it. Zero waits indefinitely; expiry is terminal.
	IdleTimeout time.Duration

	// KeepaliveInterval sends a ping after this much inbound silence. Any
	// inbound control frame or message data resets the interval. Zero disables
	// keepalive.
	KeepaliveInterval time.Duration

	// KeepaliveTimeout bounds sending a keepalive ping and receiving a
	// response. Any inbound control frame or message data counts as the
	// response, not only the ping's pong. Zero sends pings without requiring a response. It requires
	// a nonzero KeepaliveInterval.
	//
	// A ping whose own write is blocked for KeepaliveTimeout, or for
	// KeepaliveInterval if KeepaliveTimeout is zero, ends the connection, even
	// if the read has completed.
	//
	// Allow enough time for any in-flight message plus the round trip. The
	// interval restarts when a check completes, so the gap between pings is
	// KeepaliveInterval plus the check's duration; to survive an external idle
	// limit (a proxy or load balancer), keep KeepaliveInterval +
	// KeepaliveTimeout below that limit.
	KeepaliveTimeout time.Duration

	// MessageTimeout bounds a message body from message start. Zero is unbounded.
	// [Reader.SetReadDeadline] overrides it.
	MessageTimeout time.Duration

	// SkipUTF8Validation disables validation of inbound text messages. Invalid
	// text otherwise closes the connection with [CloseInvalidData].
	SkipUTF8Validation bool
}

// WriteOptions configures one [Conn.Write] or [Conn.WriteMessage]. Nil disables
// write-side liveness checks.
//
// A write copies the options when it begins.
type WriteOptions struct {
	// MessageTimeout bounds a message from callback entry. Zero is unbounded.
	// [Writer.SetWriteDeadline] overrides it.
	MessageTimeout time.Duration
}

var (
	errKeepaliveTimeoutWithoutPing = fmt.Errorf("%w: ReadOptions: KeepaliveTimeout requires KeepaliveInterval", ErrInvalidArgument)
	errReadOptsNegative            = fmt.Errorf("%w: ReadOptions: durations must not be negative", ErrInvalidArgument)
	errWriteOptsNegative           = fmt.Errorf("%w: WriteOptions: durations must not be negative", ErrInvalidArgument)
	errConnOptsNegative            = fmt.Errorf("%w: ConnOptions: durations and sizes must not be negative", ErrInvalidArgument)
	errDialOptsNegative            = fmt.Errorf("%w: DialOptions: ResponseBodyLimit must not be negative", ErrInvalidArgument)
)

func (o *ConnOptions) validate() error {
	if o.ControlReplyTimeout < 0 || o.ShutdownTimeout < 0 || o.MaxMessageSize < 0 ||
		o.WriteBufferSize < 0 {
		return errConnOptsNegative
	}
	return nil
}

func (o *DialOptions) validate() error {
	if o.ResponseBodyLimit < 0 {
		return errDialOptsNegative
	}
	return o.ConnOptions.validate()
}

func (o *UpgradeOptions) validate() error {
	for k := range o.ResponseHeader {
		if isManagedHeader(k) {
			return fmt.Errorf("%w: UpgradeOptions: ResponseHeader must not set %q, which Upgrade manages", ErrInvalidArgument, k)
		}
	}
	return o.ConnOptions.validate()
}

func (o *ReadOptions) validate() error {
	if o == nil {
		return nil
	}
	if o.IdleTimeout < 0 || o.KeepaliveInterval < 0 || o.KeepaliveTimeout < 0 ||
		o.MessageTimeout < 0 {
		return errReadOptsNegative
	}
	if o.KeepaliveInterval == 0 && o.KeepaliveTimeout != 0 {
		return errKeepaliveTimeoutWithoutPing
	}
	return nil
}

func (o *WriteOptions) validate() error {
	if o == nil {
		return nil
	}
	if o.MessageTimeout < 0 {
		return errWriteOptsNegative
	}
	return nil
}
