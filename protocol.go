package websocket

import (
	"bufio"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"iter"
	"math"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"
)

const wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// computeAcceptKey derives Sec-WebSocket-Accept from Sec-WebSocket-Key.
// RFC 6455 requires SHA-1; it protects no secret here.
func computeAcceptKey(challenge string) string {
	sum := sha1.Sum([]byte(challenge + wsGUID))
	return base64.StdEncoding.EncodeToString(sum[:])
}

// isChallengeKey reports whether key is the base64 encoding of 16 bytes,
// which is 22 base64 characters followed by "==". The length check also
// rejects the CR and LF characters that the decoder skips.
func isChallengeKey(key string) bool {
	if len(key) != 24 {
		return false
	}
	var p [18]byte // base64.StdEncoding.DecodedLen(24)
	n, err := base64.StdEncoding.Decode(p[:], []byte(key))
	return err == nil && n == 16
}

// generateChallengeKey returns a Sec-WebSocket-Key value.
func generateChallengeKey() string {
	var p [16]byte
	rand.Read(p[:]) // documented never to fail
	return base64.StdEncoding.EncodeToString(p[:])
}

// trimOWS removes optional whitespace (RFC 7230 §3.2.3): spaces and tabs
// only, as net/http does.
func trimOWS(s string) string { return strings.Trim(s, " \t") }

// headerTokens yields the elements of comma-separated header values in order.
func headerTokens(values []string) iter.Seq[string] {
	return func(yield func(string) bool) {
		for _, v := range values {
			for part := range strings.SplitSeq(v, ",") {
				if !yield(trimOWS(part)) {
					return
				}
			}
		}
	}
}

// tokenListHas searches comma-separated header values case-insensitively.
func tokenListHas(values []string, token string) bool {
	for t := range headerTokens(values) {
		if strings.EqualFold(t, token) {
			return true
		}
	}
	return false
}

// isManagedHeader reports whether key names a header that Dial and Upgrade
// set themselves: Upgrade, Connection, or a Sec-WebSocket-* header. key may
// be in any case.
func isManagedHeader(key string) bool {
	return strings.EqualFold(key, "Upgrade") || strings.EqualFold(key, "Connection") ||
		strings.HasPrefix(strings.ToLower(key), "sec-websocket")
}

// rfcHeaderKeys maps the canonical form of each header name registered by
// RFC 6455 §11.3 to the RFC's spelling.
var rfcHeaderKeys = map[string]string{
	"Sec-Websocket-Key":        "Sec-WebSocket-Key",
	"Sec-Websocket-Extensions": "Sec-WebSocket-Extensions",
	"Sec-Websocket-Accept":     "Sec-WebSocket-Accept",
	"Sec-Websocket-Protocol":   "Sec-WebSocket-Protocol",
	"Sec-Websocket-Version":    "Sec-WebSocket-Version",
}

// useRFCHeaderKeys renames h's canonical keys for the RFC 6455 headers
// (Sec-Websocket-*) to the RFC's spelling (Sec-WebSocket-*), because some peers
// match header names case-sensitively. Call it just before h is written:
// [http.Header] methods do not find the renamed keys.
func useRFCHeaderKeys(h http.Header) {
	for canonical, rfc := range rfcHeaderKeys {
		if v, ok := h[canonical]; ok {
			delete(h, canonical)
			h[rfc] = v
		}
	}
}

// isToken reports whether s is a nonempty HTTP token.
func isToken(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9':
		case strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0:
		default:
			return false
		}
	}
	return true
}

const (
	opContinuation = 0x0
	opText         = 0x1
	opBinary       = 0x2
	opClose        = 0x8
	opPing         = 0x9
	opPong         = 0xA
)

func isControlOp(op int) bool { return op&0x8 != 0 }

func isDataOp(op int) bool { return op == opText || op == opBinary }

const (
	maxHeaderLen      = 14
	maxControlPayload = 125 // RFC 6455 §5.5
)

type frameHeader struct {
	fin    bool
	opcode int

	// readHeader guarantees length fits in int.
	length int

	maskKey [4]byte
}

// protocolError carries the close response for a peer violation.
type protocolError struct {
	code CloseCode
	text string
}

func (e *protocolError) Error() string { return "websocket: protocol error: " + e.text }
func (e *protocolError) Unwrap() error { return ErrProtocol }

func peerError(code CloseCode, format string, args ...any) *protocolError {
	return &protocolError{code: code, text: fmt.Sprintf(format, args...)}
}

// buildHeader encodes a frame header into buf and returns its length.
func buildHeader(buf []byte, isServer bool, op int, fin bool, payloadLen int, key [4]byte) int {
	var maskBit byte
	if !isServer {
		maskBit = 0x80
	}
	buf[0] = byte(op)
	if fin {
		buf[0] |= 0x80
	}
	n := 2
	switch {
	case payloadLen <= 125:
		buf[1] = maskBit | byte(payloadLen)
	case payloadLen <= 0xFFFF:
		buf[1] = maskBit | 126
		binary.BigEndian.PutUint16(buf[2:4], uint16(payloadLen))
		n = 4
	default:
		buf[1] = maskBit | 127
		binary.BigEndian.PutUint64(buf[2:10], uint64(payloadLen))
		n = 10
	}
	if !isServer {
		n += copy(buf[n:n+4], key[:])
	}
	return n
}

// peekFrame returns the next n bytes of a frame header from br's buffer. An
// EOF before any byte is a clean end of stream and stays io.EOF; once the
// frame has begun, an EOF is premature and becomes io.ErrUnexpectedEOF.
func peekFrame(br *bufio.Reader, n int) ([]byte, error) {
	p, err := br.Peek(n)
	if err == io.EOF && len(p) > 0 {
		err = io.ErrUnexpectedEOF
	}
	return p, err
}

// readHeader parses and validates one frame header.
func readHeader(br *bufio.Reader, isServer bool) (frameHeader, error) {
	p, err := peekFrame(br, 2)
	if err != nil {
		return frameHeader{}, err
	}
	fin := p[0]&0x80 != 0
	rsv := p[0] & 0x70
	op := int(p[0] & 0x0F)
	masked := p[1]&0x80 != 0
	length := uint64(p[1] & 0x7F)

	if rsv != 0 {
		return frameHeader{}, peerError(CloseProtocolError, "RSV bits set")
	}
	if isServer && !masked {
		return frameHeader{}, peerError(CloseProtocolError, "client sent unmasked frame")
	}
	if !isServer && masked {
		return frameHeader{}, peerError(CloseProtocolError, "server sent masked frame")
	}

	// RFC 6455 §5.2 requires the sender to encode the length in the fewest
	// bytes, but no receiver rule follows. Like most implementations, accept
	// a longer encoding: the length it encodes is unambiguous.
	n := 2
	switch length {
	case 126:
		n += 2
		if p, err = peekFrame(br, n); err != nil {
			return frameHeader{}, err
		}
		length = uint64(binary.BigEndian.Uint16(p[2:4]))
	case 127:
		n += 8
		if p, err = peekFrame(br, n); err != nil {
			return frameHeader{}, err
		}
		length = binary.BigEndian.Uint64(p[2:10])
		if length&(1<<63) != 0 {
			return frameHeader{}, peerError(CloseProtocolError, "64-bit length has MSB set")
		}
	}
	if length > math.MaxInt {
		return frameHeader{}, peerError(CloseProtocolError, "frame too large (%d)", length)
	}

	h := frameHeader{fin: fin, opcode: op, length: int(length)}
	if isServer {
		n += 4
		if p, err = peekFrame(br, n); err != nil {
			return frameHeader{}, err
		}
		copy(h.maskKey[:], p[n-4:n])
	}
	br.Discard(n)
	return h, nil
}

// CloseCode is an RFC 6455 close status code.
//
// [CloseAbnormalClosure] is receive-only. [CloseNoStatusReceived] is never
// sent as a code: [Conn.Shutdown] and [Reader.Abort] send it as a close frame
// with an empty payload.
type CloseCode int

const (
	CloseNormalClosure   CloseCode = 1000
	CloseGoingAway       CloseCode = 1001
	CloseProtocolError   CloseCode = 1002
	CloseUnsupportedData CloseCode = 1003
	CloseInvalidData     CloseCode = 1007
	ClosePolicyViolation CloseCode = 1008
	CloseMessageTooBig   CloseCode = 1009
	CloseInternalError   CloseCode = 1011

	CloseNoStatusReceived CloseCode = 1005
	CloseAbnormalClosure  CloseCode = 1006
)

// String returns the code name or its decimal value.
func (c CloseCode) String() string {
	switch c {
	case CloseNormalClosure:
		return "NormalClosure"
	case CloseGoingAway:
		return "GoingAway"
	case CloseProtocolError:
		return "ProtocolError"
	case CloseUnsupportedData:
		return "UnsupportedData"
	case CloseInvalidData:
		return "InvalidData"
	case ClosePolicyViolation:
		return "PolicyViolation"
	case CloseMessageTooBig:
		return "MessageTooBig"
	case CloseInternalError:
		return "InternalError"
	case CloseNoStatusReceived:
		return "NoStatusReceived"
	case CloseAbnormalClosure:
		return "AbnormalClosure"
	default:
		return strconv.Itoa(int(c))
	}
}

// CloseError reports a peer close. Use errors.As to inspect Code and Text.
// [CloseAbnormalClosure] means the transport ended between frames without a
// close frame.
type CloseError struct {
	// Code is the peer status, [CloseNoStatusReceived], or
	// [CloseAbnormalClosure].
	Code CloseCode
	// Text is the UTF-8 close reason.
	Text string
}

// Error formats the close code and reason.
func (e *CloseError) Error() string {
	if e.Text == "" {
		return fmt.Sprintf("websocket: peer closed (%d)", e.Code)
	}
	return fmt.Sprintf("websocket: peer closed (%d): %s", e.Code, e.Text)
}

// validWireCloseCode reports whether code may appear on the wire.
func validWireCloseCode(code CloseCode) bool {
	return code >= 3000 && code <= 4999 ||
		code >= 1000 && code <= 1014 && code != 1004 && code != 1005 && code != 1006
}

// parseClosePayload validates an inbound close payload.
func parseClosePayload(payload []byte) (CloseCode, string, error) {
	if len(payload) == 0 {
		return CloseNoStatusReceived, "", nil
	}
	if len(payload) < 2 {
		return 0, "", peerError(CloseProtocolError, "close payload shorter than 2 bytes")
	}
	code := CloseCode(binary.BigEndian.Uint16(payload[:2]))
	if !validWireCloseCode(code) {
		return 0, "", peerError(CloseProtocolError, "invalid inbound close code %d", code)
	}
	reason := payload[2:]
	if !utf8.Valid(reason) {
		return 0, "", peerError(CloseProtocolError, "invalid UTF-8 in close reason")
	}
	return code, string(reason), nil
}

// truncateUTF8 truncates s, which must be valid UTF-8, to max bytes at a rune
// boundary.
func truncateUTF8(s string, max int) string {
	if len(s) <= max {
		return s
	}
	for max > 0 && !utf8.RuneStart(s[max]) {
		max--
	}
	return s[:max]
}

// buildClosePayload encodes a status and a UTF-8-truncated reason.
func buildClosePayload(code CloseCode, reason string) []byte {
	reason = truncateUTF8(reason, maxControlPayload-2)
	p := binary.BigEndian.AppendUint16(nil, uint16(code))
	return append(p, reason...)
}
