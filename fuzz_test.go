package websocket

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"
	"unicode/utf8"
)

// fuzzConn builds a Conn over rwc with timeouts long enough that the connection's
// timers never fire during a (fast, finite) fuzz iteration.
func fuzzConn(rwc *fakeRWC, isServer bool, bufSize int) *Conn {
	return newConn(rwc, nil, isServer, ConnOptions{
		ControlReplyTimeout: time.Hour,
		ShutdownTimeout:     time.Hour,
		MaxMessageSize:      1 << 20,
		WriteBufferSize:     bufSize,
	})
}

// inboundMessage is one data message.
type inboundMessage struct {
	mt      MessageType
	payload []byte
}

// readOutcome is how a read loop ends.
type readOutcome int

const (
	endBetweenFrames readOutcome = iota // input ran out between frames
	endInFrame                          // input ran out within a frame
	endPeerClose                        // the peer sent a valid close
	endViolation                        // the peer broke a rule
)

// inboundResult is everything observable about reading an input to its end.
type inboundResult struct {
	messages []inboundMessage
	pongs    [][]byte
	outcome  readOutcome
	code     CloseCode // the code sent for endViolation
	reply    []byte    // the close payload echoed for endPeerClose
}

// referenceRead says what a conforming reader does with data. It shares no code
// with the package. masked requires client masking.
func referenceRead(data []byte, masked, skipUTF8 bool, maxMsg int) (res inboundResult) {
	violation := func(code CloseCode) inboundResult {
		res.outcome, res.code = endViolation, code
		return res
	}
	var cur *inboundMessage // the message in progress
	var size uint64         // its declared size
	for {
		if len(data) == 0 {
			res.outcome = endBetweenFrames
			return res
		}
		res.outcome = endInFrame
		if len(data) < 2 {
			return res
		}
		b0, b1 := data[0], data[1]
		data = data[2:]
		if b0&0x70 != 0 || (b1&0x80 != 0) != masked {
			return violation(1002)
		}
		n := uint64(b1 & 0x7f)
		if ext := map[uint64]int{126: 2, 127: 8}[n]; ext > 0 {
			if len(data) < ext {
				return res
			}
			n = 0
			for _, b := range data[:ext] {
				n = n<<8 | uint64(b)
			}
			data = data[ext:]
			if n>>63 != 0 {
				return violation(1002)
			}
		}
		var key [4]byte
		if masked {
			if len(data) < 4 {
				return res
			}
			key = [4]byte(data)
			data = data[4:]
		}
		payload := bytes.Clone(data[:min(n, uint64(len(data)))])
		data = data[len(payload):]
		truncated := uint64(len(payload)) < n
		for i := range payload {
			payload[i] ^= key[i%4]
		}

		fin, op := b0&0x80 != 0, b0&0x0f
		if op >= 8 {
			switch {
			case n > 125 || !fin:
				return violation(1002)
			case truncated:
				return res
			case op == 9:
				res.pongs = append(res.pongs, payload)
			case op == 10:
			case op == 8 && validClosePayload(payload):
				res.outcome, res.reply = endPeerClose, payload
				return res
			default:
				return violation(1002)
			}
			continue
		}
		switch {
		case cur == nil && op == 1:
			cur, size = &inboundMessage{mt: MessageText}, 0
		case cur == nil && op == 2:
			cur, size = &inboundMessage{mt: MessageBinary}, 0
		case cur != nil && op == 0:
		default:
			return violation(1002)
		}
		if size += n; size > uint64(maxMsg) {
			return violation(1009)
		}
		cur.payload = append(cur.payload, payload...)
		validate := cur.mt == MessageText && !skipUTF8
		switch {
		case validate && !validTextPrefix(cur.payload):
			return violation(1007) // even if the frame is cut short
		case truncated:
			return res
		case fin && validate && !utf8.Valid(cur.payload):
			return violation(1007)
		case fin:
			res.messages = append(res.messages, *cur)
			cur = nil
		}
	}
}

// validClosePayload states RFC 6455 §5.5.1 and §7.4: nothing, or a status code
// that may be sent and a UTF-8 reason.
func validClosePayload(p []byte) bool {
	if len(p) == 0 {
		return true
	}
	if len(p) == 1 {
		return false
	}
	switch code := int(p[0])<<8 | int(p[1]); {
	case code == 1004 || code == 1005 || code == 1006:
		return false
	case code >= 1000 && code <= 1014, code >= 3000 && code <= 4999:
		return utf8.Valid(p[2:])
	}
	return false
}

// validTextPrefix reports whether more bytes could make p valid UTF-8.
func validTextPrefix(p []byte) bool {
	for len(p) > 0 {
		r, n := utf8.DecodeRune(p)
		if r == utf8.RuneError && n == 1 {
			return !utf8.FullRune(p)
		}
		p = p[n:]
	}
	return true
}

// FuzzReadInbound feeds arbitrary bytes to the read path, as a server
// (masked client frames expected) and as a client (unmasked server frames
// expected), under several read options and transports that return one byte at a
// time or the last bytes together with io.EOF. referenceRead, an independent
// decoder, says exactly what a conforming reader does, and the test requires
// the same messages, pongs, close frame, and terminal error. It also checks that
// Reader.Read never returns invalid text unless validation is skipped, and that
// the error is sticky.
func FuzzReadInbound(f *testing.F) {
	f.Add([]byte{0x81, 0x05, 'h', 'e', 'l', 'l', 'o'})          // text "hello" (unmasked)
	f.Add([]byte{0x88, 0x02, 0x03, 0xe8})                       // close, code 1000
	f.Add([]byte{0x81, 0x82, 0x00, 0x00, 0x00, 0x00, 'h', 'i'}) // masked text "hi", zero key
	f.Add([]byte{0x82, 0x7e, 0x01, 0x00})                       // binary, 256-byte len header, truncated
	f.Add([]byte{0x01, 0x03, 'a', 'b', 'c', 0x80, 0x02, 'd', 'e'})
	f.Add([]byte{0x88, 0x04, 0x03, 0xe8, 0xff, 0xfe})                                              // close, code 1000, invalid UTF-8 reason
	f.Add([]byte{0x88, 0x84, 0x01, 0x02, 0x03, 0x04, 0x02, 0xea, 0xfc, 0xfa})                      // same close, masked (server mode)
	f.Add([]byte{0x01, 0x02, 'h', 'i', 0x8a, 0x00, 0x80, 0x01, '!'})                               // pong interleaved between text fragments
	f.Add([]byte{0x89, 0x80, 0x01, 0x02, 0x03, 0x04})                                              // masked ping, empty payload
	f.Add([]byte{0xc1, 0x00})                                                                      // RSV1 set
	f.Add([]byte{0x09, 0x00})                                                                      // fragmented (FIN=0) ping
	f.Add([]byte{0x81, 0x7e, 0x00, 0x7d})                                                          // 16-bit length 125: non-minimal encoding, accepted
	f.Add([]byte{0x81, 0x7f, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00})                      // 64-bit length with MSB set
	f.Add([]byte{0x89, 0x02, 'p', '1', 0x81, 0x01, 'a', 0x89, 0x02, 'p', '2'})                     // pings around a message
	f.Add([]byte{0x81, 0x02, 0xc3, 0x28})                                                          // invalid UTF-8 text
	f.Add(append([]byte{0x82, 0x7e, 0x00, 0x80}, make([]byte, 128)...))                            // 128-byte binary, over the 64-byte limit
	f.Add(append(append([]byte{0x81, 0x7e, 0x03, 0xe8}, bytes.Repeat([]byte("x"), 599)...), 0xff)) // invalid text cut short

	f.Add([]byte{0x01, 0x01, 0xe2, 0x80, 0x01, 0x82})                      // rune split across fragments, unfinished
	f.Add([]byte{0x01, 0x01, 'a', 0x81, 0x01, 'b'})                        // new message inside a fragmented one
	f.Add([]byte{0x81})                                                    // truncated header
	f.Add([]byte{0x81, 0x7e, 0x01})                                        // truncated length
	f.Add([]byte{0x81, 0x81, 1, 2})                                        // truncated mask key
	f.Add([]byte{0x02, 0x28})                                              // truncated payload
	f.Add(append([]byte{0x02, 40}, make([]byte, 40)...))                   // half of a message over the 64-byte limit
	f.Add(append(append([]byte{0x02, 40}, make([]byte, 40)...), 0x80, 40)) // the other half's header

	f.Add([]byte{0x88, 0x00})             // close without a status
	f.Add([]byte{0x88, 0x01, 0x03})       // close with half a status code
	f.Add([]byte{0x88, 0x02, 0x03, 0xed}) // close, code 1005, which may not be sent
	f.Add([]byte{0x8b, 0x00})             // reserved control opcode
	f.Add([]byte{0x89, 0x7e, 0x00, 0x7e}) // 126-byte ping, over the control frame limit
	f.Add([]byte{0x80, 0x00})             // continuation without a message
	f.Add([]byte{0x89, 0x02, 'p'})        // ping cut short
	f.Add([]byte{0x89, 0x02})             // ping cut short before its payload
	f.Add([]byte{0x81, 0x7f, 0x00})       // truncated 64-bit length

	variants := []struct {
		name      string
		skipUTF8  bool
		maxMsg    int
		transport func(io.Reader) io.Reader
	}{
		{"default", false, 1 << 20, nil},
		{"dataErr", false, 1 << 20, iotest.DataErrReader},
		{"oneByte", false, 1 << 20, iotest.OneByteReader},
		{"skipUTF8", true, 1 << 20, nil},
		{"limit64", false, 64, nil},
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		for _, isServer := range []bool{false, true} {
			for _, v := range variants {
				if v.name == "oneByte" && len(data) > 4096 {
					continue // bound the cost
				}
				var out bytes.Buffer
				rwc := &fakeRWC{r: bytes.NewReader(data), w: &out}
				if v.transport != nil {
					rwc.r = v.transport(rwc.r)
				}
				c := newConn(rwc, nil, isServer, ConnOptions{
					ControlReplyTimeout: time.Hour,
					ShutdownTimeout:     time.Hour,
					MaxMessageSize:      v.maxMsg,
					WriteBufferSize:     4096,
				})
				opts := &ReadOptions{SkipUTF8Validation: v.skipUTF8}
				got, err := readInbound(c, opts)
				if errors.Is(err, errInvalidTextReturned) {
					t.Fatalf("isServer=%v %s: %v", isServer, v.name, err)
				}
				if _, _, err2 := c.ReadMessage(opts); err2 != err {
					t.Fatalf("isServer=%v %s: later ReadMessage = %v, want the same error, %v", isServer, v.name, err2, err)
				}
				c.Close() // stop the connection's timers; don't leak an AfterFunc per iteration
				want := referenceRead(data, isServer, v.skipUTF8, v.maxMsg)
				if cerr := checkInbound(want, got, out.Bytes(), err, isServer); cerr != nil {
					t.Fatalf("isServer=%v %s: %v (read error: %v)", isServer, v.name, cerr, err)
				}
			}
		}
	})
}

var errInvalidTextReturned = errors.New("Reader.Read returned invalid UTF-8 text")

// readInbound reads messages until an error. Unless validation is skipped, it
// fails with errInvalidTextReturned if Reader.Read returns invalid text, even
// alongside an error.
func readInbound(c *Conn, opts *ReadOptions) ([]inboundMessage, error) {
	validate := !opts.SkipUTF8Validation
	buf := make([]byte, 512)
	var got []inboundMessage
	for {
		var m inboundMessage
		err := c.Read(opts, func(r *Reader) error {
			m.mt = r.Type()
			state := uint32(utf8Accept)
			for {
				n, err := r.Read(buf)
				m.payload = append(m.payload, buf[:n]...)
				if validate && m.mt == MessageText {
					if state = utf8Validate(state, buf[:n]); state == utf8Reject {
						return errInvalidTextReturned
					}
				}
				if err == io.EOF {
					return nil
				}
				if err != nil {
					return err
				}
			}
		})
		if err != nil {
			return got, err
		}
		got = append(got, m)
	}
}

// checkInbound compares one FuzzReadInbound run with the reference.
func checkInbound(want inboundResult, got []inboundMessage, out []byte, readErr error, isServer bool) error {
	if len(got) != len(want.messages) {
		return fmt.Errorf("returned %d messages, want %d", len(got), len(want.messages))
	}
	for i, m := range got {
		if w := want.messages[i]; m.mt != w.mt || !bytes.Equal(m.payload, w.payload) {
			return fmt.Errorf("message %d = %v %q, want %v %q", i, m.mt, m.payload, w.mt, w.payload)
		}
	}

	// The Conn masks iff it is a client.
	frames, err := parseWire(out, !isServer)
	if err != nil {
		return fmt.Errorf("written frames: %v", err)
	}
	for i, f := range frames {
		if !f.fin || len(f.payload) > maxControlPayload {
			return fmt.Errorf("wrote invalid control frame %d: %+v", i, f)
		}
	}
	if len(frames) < len(want.pongs) {
		return fmt.Errorf("wrote %d frames for %d pings", len(frames), len(want.pongs))
	}
	for i, p := range want.pongs {
		if f := frames[i]; f.opcode != opPong || !bytes.Equal(f.payload, p) {
			return fmt.Errorf("frame %d = %+v, want a pong with payload %q", i, f, p)
		}
	}
	rest := frames[len(want.pongs):]
	wantCloses := 0
	if want.outcome == endPeerClose || want.outcome == endViolation {
		wantCloses = 1
	}
	if len(rest) != wantCloses || wantCloses == 1 && rest[0].opcode != opClose {
		return fmt.Errorf("frames after the pongs = %+v, want %d close frames", rest, wantCloses)
	}

	var ce *CloseError
	switch want.outcome {
	case endBetweenFrames:
		if !errors.As(readErr, &ce) || ce.Code != CloseAbnormalClosure {
			return errors.New("want CloseAbnormalClosure for input that ends between frames")
		}
	case endInFrame:
		if !errors.Is(readErr, io.ErrUnexpectedEOF) {
			return errors.New("want io.ErrUnexpectedEOF for input that ends within a frame")
		}
	case endPeerClose:
		code, reason := CloseNoStatusReceived, ""
		if p := want.reply; len(p) > 0 {
			code, reason = CloseCode(p[0])<<8|CloseCode(p[1]), string(p[2:])
		}
		if !errors.As(readErr, &ce) || ce.Code != code || ce.Text != reason {
			return fmt.Errorf("want CloseError %d %q", code, reason)
		}
		if !bytes.Equal(rest[0].payload, want.reply) {
			return fmt.Errorf("sent close %q, want the peer's payload %q", rest[0].payload, want.reply)
		}
	case endViolation:
		if !errors.Is(readErr, ErrProtocol) {
			return fmt.Errorf("want ErrProtocol for violation %d", want.code)
		}
		if p := rest[0].payload; !validClosePayload(p) || len(p) == 0 || CloseCode(p[0])<<8|CloseCode(p[1]) != want.code {
			return fmt.Errorf("sent close %q, want code %d", p, want.code)
		}
	}
	return nil
}

// chunkReader limits each Read to the next size in plan, 1 to 256 bytes,
// cycling through it, so the reader sees the short reads a slow transport
// produces. An empty plan does not limit reads.
type chunkReader struct {
	r    io.Reader
	plan []byte
	i    int
}

func (c *chunkReader) Read(p []byte) (int, error) {
	if len(c.plan) > 0 && len(p) > 0 {
		p = p[:min(1+int(c.plan[c.i%len(c.plan)]), len(p))]
		c.i++
	}
	return c.r.Read(p)
}

// wireFrame is one frame decoded by parseWire.
type wireFrame struct {
	fin     bool
	opcode  int
	payload []byte
}

// parseWire decodes the frames in b independently of the package's parser.
// masked requires client masking and removes it; otherwise frames must be
// unmasked. Each length must use the fewest bytes, as RFC 6455 requires of a
// sender. On error it also returns the frames decoded before it.
func parseWire(b []byte, masked bool) ([]wireFrame, error) {
	var frames []wireFrame
	for len(b) > 0 {
		if len(b) < 2 {
			return frames, errors.New("truncated header")
		}
		f := wireFrame{fin: b[0]&0x80 != 0, opcode: int(b[0] & 0x0f)}
		if b[0]&0x70 != 0 {
			return frames, errors.New("RSV bits set")
		}
		if got := b[1]&0x80 != 0; got != masked {
			return frames, fmt.Errorf("mask bit %v, want %v", got, masked)
		}
		n, rest := uint64(b[1]&0x7f), b[2:]
		switch n {
		case 126:
			if len(rest) < 2 {
				return frames, errors.New("truncated 16-bit length")
			}
			if n = uint64(rest[0])<<8 | uint64(rest[1]); n < 126 {
				return frames, errors.New("non-minimal 16-bit length")
			}
			rest = rest[2:]
		case 127:
			if len(rest) < 8 {
				return frames, errors.New("truncated 64-bit length")
			}
			n = 0
			for _, c := range rest[:8] {
				n = n<<8 | uint64(c)
			}
			if n>>63 != 0 {
				return frames, errors.New("64-bit length has MSB set")
			}
			if n <= 0xffff {
				return frames, errors.New("non-minimal 64-bit length")
			}
			rest = rest[8:]
		}
		var key []byte
		if masked {
			if len(rest) < 4 {
				return frames, errors.New("truncated mask key")
			}
			key, rest = rest[:4], rest[4:]
		}
		if uint64(len(rest)) < n {
			return frames, errors.New("truncated payload")
		}
		f.payload = bytes.Clone(rest[:n])
		for i := range key {
			for j := i; j < len(f.payload); j += 4 {
				f.payload[j] ^= key[i]
			}
		}
		frames = append(frames, f)
		b = rest[n:]
	}
	return frames, nil
}

// messageFromFrames checks that frames form exactly one message of the
// given opcode and returns its payload: a data opcode first, continuations
// after it, FIN on the last frame only, and no empty frame before the last.
func messageFromFrames(frames []wireFrame, opcode int) ([]byte, error) {
	if len(frames) == 0 {
		return nil, errors.New("no frames")
	}
	var payload []byte
	for i, f := range frames {
		want := opContinuation
		if i == 0 {
			want = opcode
		}
		last := i == len(frames)-1
		switch {
		case f.opcode != want:
			return nil, fmt.Errorf("frame %d: opcode %d, want %d", i, f.opcode, want)
		case f.fin != last:
			return nil, fmt.Errorf("frame %d of %d: fin %v", i, len(frames), f.fin)
		case !last && len(f.payload) == 0:
			return nil, fmt.Errorf("frame %d of %d: empty non-final frame", i, len(frames))
		}
		payload = append(payload, f.payload...)
	}
	return payload, nil
}

// writePlanned writes payload as one message, following plan two bytes per
// call: the first byte picks Write, WriteString, ReadFrom (from a source
// that returns half of each request), or Final followed by one last write
// of the rest; the second byte's square is the call's size. Once plan runs
// out, one Write sends the rest.
func writePlanned(w *Writer, payload, plan []byte) error {
	for i := 0; len(payload) > 0; i += 2 {
		if i+1 >= len(plan) {
			if n, err := w.Write(payload); err != nil || n != len(payload) {
				return fmt.Errorf("Write(%d bytes) = %d, %v", len(payload), n, err)
			}
			return nil
		}
		op, size := plan[i]%4, int(plan[i+1])*int(plan[i+1])
		if op == 3 {
			w.Final()
			size = len(payload)
		}
		chunk := payload[:min(size, len(payload))]
		payload = payload[len(chunk):]
		var n int64
		var err error
		switch {
		case op == 0 || op == 3 && plan[i+1]&1 == 0:
			var k int
			k, err = w.Write(chunk)
			n = int64(k)
		case op == 1 || op == 3:
			var k int
			k, err = w.WriteString(string(chunk))
			n = int64(k)
		default:
			n, err = w.ReadFrom(iotest.HalfReader(bytes.NewReader(chunk)))
		}
		if err != nil || n != int64(len(chunk)) {
			return fmt.Errorf("op %d (%d bytes) = %d, %v", op, len(chunk), n, err)
		}
		if op == 3 {
			return nil
		}
	}
	return nil
}

// readPlanned reads one message. Without stream it uses ReadMessage.
// Otherwise it reads the payload with Reader.Read, sizing each buffer
// (1 to 256 bytes) from plan, and a plan byte divisible by 8 reads the rest
// with WriteTo instead.
func readPlanned(c *Conn, stream bool, plan []byte) ([]byte, MessageType, error) {
	if !stream {
		return c.ReadMessage(nil)
	}
	var got []byte
	var mt MessageType
	err := c.Read(nil, func(r *Reader) error {
		mt = r.Type()
		for i := 0; ; i++ {
			size := 512
			if len(plan) > 0 {
				b := plan[len(plan)-1-i%len(plan)]
				if b%8 == 0 {
					var buf bytes.Buffer
					_, err := r.WriteTo(&buf)
					got = append(got, buf.Bytes()...)
					return err
				}
				size = 1 + int(b)
			}
			buf := make([]byte, size)
			n, err := r.Read(buf)
			got = append(got, buf[:n]...)
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
		}
	})
	return got, mt, err
}

// FuzzRoundTrip writes a message through one endpoint and reads it back
// through the other, requiring the type and payload to survive. The input
// picks the direction, the writer's buffer size and its sequence of Write,
// WriteString, ReadFrom, and Final calls, how many bytes each transport read
// returns, and whether the reader uses ReadMessage or streams with Read and
// WriteTo. An independent decoder checks the frames the writer produced. A
// text payload that is not valid UTF-8 must instead be rejected on read
// (RFC 6455 §8.1), which fuzzes the streaming validator across frame,
// buffer, and transport-read boundaries.
func FuzzRoundTrip(f *testing.F) {
	f.Add([]byte("hello"), false, false, false, 4096, []byte(nil), []byte(nil))
	f.Add([]byte(nil), true, true, true, 64, []byte(nil), []byte{1})
	f.Add(bytes.Repeat([]byte("x"), 125), false, false, true, 128, []byte{0, 5, 1, 7, 2, 9}, []byte{0, 3})                         // 7-bit length boundary
	f.Add(bytes.Repeat([]byte("y"), 126), true, true, false, 130, []byte{2, 11, 3, 1}, []byte{200})                                // 16-bit length boundary
	f.Add(bytes.Repeat([]byte("z"), 65536), false, true, true, 256, []byte{1, 255, 0, 100}, []byte{255, 16})                       // large, in many small frames
	f.Add([]byte("h\xc3\xa9llo \xe2\x82\xac \xf0\x9f\x98\x80"), false, false, true, 64, []byte{0, 1, 1, 2, 2, 3}, []byte{0, 1, 2}) // UTF-8 split everywhere
	f.Add([]byte("abc\xf4\x90\x80\x80def"), false, true, true, 64, []byte{0, 2}, []byte{0, 1})                                     // invalid UTF-8 (Autobahn 6.4.3)
	f.Add(bytes.Repeat([]byte("z"), 65536), true, false, false, 256, []byte(nil), []byte(nil))                                     // 64-bit length boundary
	f.Add([]byte("abc\xe2\x82"), false, false, true, 64, []byte(nil), []byte(nil))                                                 // text ends within a rune
	f.Add(bytes.Repeat([]byte("x"), 80), true, true, true, 64, []byte{0, 6, 0, 6}, []byte(nil))                                    // a small write overflows the buffer
	f.Add([]byte("abc"), true, true, true, 64, []byte{1, 0}, []byte(nil))                                                          // empty WriteString

	f.Fuzz(func(t *testing.T, payload []byte, isBinary, fromServer, stream bool, bufSize int, writePlan, readPlan []byte) {
		if len(payload) > 1<<17 {
			payload = payload[:1<<17] // bound the cost of byte-at-a-time plans
		}
		bufSize &= 0xffff // 0..64 KiB; newConn clamps anything below the minimum up

		mt, opcode := MessageText, opText
		if isBinary {
			mt, opcode = MessageBinary, opBinary
		}

		orig := bytes.Clone(payload)
		var wire bytes.Buffer
		writer := newConn(&fakeRWC{w: &wire}, nil, fromServer, ConnOptions{
			ControlReplyTimeout: time.Hour,
			ShutdownTimeout:     time.Hour,
			MaxMessageSize:      1 << 20,
			WriteBufferSize:     bufSize,
		})
		err := writer.Write(context.Background(), mt, nil, func(w *Writer) error {
			return writePlanned(w, payload, writePlan)
		})
		writer.Close()
		if err != nil {
			t.Fatalf("Write: %v", err)
		}
		if !bytes.Equal(payload, orig) {
			t.Fatal("Write modified the caller's payload")
		}

		frames, err := parseWire(wire.Bytes(), !fromServer)
		if err != nil {
			t.Fatalf("parseWire: %v", err)
		}
		sent, err := messageFromFrames(frames, opcode)
		if err != nil {
			t.Fatalf("frames: %v", err)
		}
		if !bytes.Equal(sent, payload) {
			t.Fatalf("frames carry %d bytes, want the %d-byte payload", len(sent), len(payload))
		}

		reader := fuzzConn(&fakeRWC{r: &chunkReader{r: bytes.NewReader(wire.Bytes()), plan: readPlan}}, !fromServer, 4096)
		got, gotType, err := readPlanned(reader, stream, readPlan)
		reader.Close()

		if mt == MessageText && !utf8.Valid(payload) {
			if !errors.Is(err, ErrProtocol) {
				t.Fatalf("invalid-UTF-8 text: err = %v, want ErrProtocol", err)
			}
			return
		}
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if gotType != mt {
			t.Errorf("type = %v, want %v", gotType, mt)
		}
		if !bytes.Equal(got, payload) {
			t.Errorf("payload mismatch: got %d bytes, want %d", len(got), len(payload))
		}
	})
}

// planReader decodes fuzz input as a sequence of choices. Once the input runs
// out, every choice is zero.
type planReader struct{ b []byte }

func (p *planReader) next() int {
	if len(p.b) == 0 {
		return 0
	}
	v := p.b[0]
	p.b = p.b[1:]
	return int(v)
}

func (p *planReader) bool() bool { return p.next()&1 != 0 }

// limitedWriter fails the write that would exceed n bytes, after writing part of
// it, and every later write.
type limitedWriter struct {
	w      *bytes.Buffer
	n      int
	failed bool
}

var errTransport = errors.New("transport failed")

func (l *limitedWriter) Write(p []byte) (int, error) {
	if l.failed || len(p) > l.n {
		n := 0
		if !l.failed {
			n, _ = l.w.Write(p[:l.n])
		}
		l.failed = true
		return n, errTransport
	}
	l.n -= len(p)
	return l.w.Write(p)
}

var (
	errCallback = errors.New("callback failed")
	errSource   = errors.New("source failed")
)

// writeOpsRun is the state of one FuzzWriteOps callback, kept independently of
// the Writer.
type writeOpsRun struct {
	ran      bool
	w        *Writer
	sent     []byte // the data the Writer accepted
	final    bool   // Final was called
	finished bool   // data was written after Final, ending the message
	late     bool   // data was offered after the message ended
	source   bool   // a ReadFrom source failed
	flushErr bool   // an operation failed for a reason outside the callback
}

// run performs up to 7 operations chosen by plan and returns the callback's
// error.
func (s *writeOpsRun) run(t *testing.T, w *Writer, plan *planReader) error {
	s.ran, s.w = true, w
	control := plan.next()
	ignoreErrors, fail := control&8 != 0, control&16 != 0
	for range control & 7 {
		op, size := plan.next()%6, plan.next()
		size = size * size / 16 // 0 to 4064
		data := make([]byte, size)
		for i := range data {
			data[i] = byte(len(s.sent) + i*7)
		}
		orig := bytes.Clone(data)
		wasFinished, wasSource, wasFlushErr := s.finished, s.source, s.flushErr
		var n int
		var err error
		switch op {
		case 0, 1:
			if op == 0 {
				n, err = w.Write(data)
			} else {
				n, err = w.WriteString(string(data))
			}
			s.late = s.late || wasFinished && size > 0
			s.finished = s.finished || s.final && err == nil
		case 2, 3:
			src := io.Reader(bytes.NewReader(data))
			if op == 3 {
				src = io.MultiReader(src, iotest.ErrReader(errSource))
			}
			var n64 int64
			n64, err = w.ReadFrom(src)
			n = int(n64)
			s.late = s.late || wasFinished
			s.source = s.source || err == errSource
		case 4:
			w.Final()
			s.final = s.final || !wasFinished && !wasSource && !wasFlushErr
			continue
		case 5:
			err = w.SetWriteDeadline(time.Time{})
		}
		if !bytes.Equal(data, orig) {
			t.Fatalf("op %d modified the caller's data", op)
		}
		s.sent = append(s.sent, data[:n]...)
		switch {
		case op == 5 || wasFlushErr:
		case wasFinished:
			if n != 0 || !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("op %d after the message ended = %d, %v; want ErrInvalidArgument", op, n, err)
			}
		case wasSource:
			if n != 0 || err != errSource {
				t.Fatalf("op %d after a source error = %d, %v; want the source error", op, n, err)
			}
		case err == nil && n != size:
			t.Fatalf("op %d accepted %d of %d bytes", op, n, size)
		case err != nil && err != errSource:
			s.flushErr = true
		}
		if err != nil && !ignoreErrors {
			return err
		}
	}
	if fail {
		return errCallback
	}
	return nil
}

// FuzzWriteOps sends several messages through one Conn. Each callback runs an
// arbitrary sequence of operations: writes, sources that fail, Final, writes
// after the message has ended, and returning or ignoring errors. Between messages
// the input may start a shutdown, and the transport may fail at any byte. The
// test decodes the frames each call wrote and requires the documented result:
//
//   - a callback that succeeds sends exactly the data it wrote;
//   - a callback that fails before anything is sent, or after a complete
//     message, gives a CallbackError and leaves the connection usable;
//   - a message cut off or extended after its end gives a 1011 close;
//   - after a close or a transport failure, nothing more is sent, and no error
//     claims that the connection is usable.
func FuzzWriteOps(f *testing.F) {
	// Each message is a kind (0 is a normal write), a type, a control byte with
	// the number of operations, and an operation and size for each.
	const ignoreErrors, fail = 8, 16
	const write, writeString, readFrom, readFromBad, final, setDeadline = 0, 1, 2, 3, 4, 5
	good := []byte{0, 0, 1, write, 9}
	add := func(isServer bool, bufSize, failAfter uint16, message ...byte) {
		f.Add(append(message, good...), isServer, bufSize, failAfter)
	}
	add(false, 64, 0, 0, 1, 3, write, 20, writeString, 9, readFrom, 200)
	add(true, 64, 0, 0, 0, 1|fail, write, 9)                                      // fails with nothing sent
	add(false, 64, 0, 0, 0, 1|fail, write, 200)                                   // fails partway
	add(false, 64, 0, 0, 0, 2|fail, final, 0, write, 20)                          // fails after the end
	add(false, 64, 0, 0, 0, 3|ignoreErrors, final, 0, write, 20, writeString, 20) // ignores a late write
	add(true, 64, 0, 0, 0, 1|ignoreErrors, readFromBad, 9)                        // ignores a source error
	add(true, 64, 0, 0, 0, 1|ignoreErrors, readFromBad, 200)                      // ignores one partway
	add(false, 64, 9, 0, 0, 1, write, 200)                                        // the transport fails
	add(true, 0, 0, 1)                                                            // shuts down first
	add(false, 0, 0, 2, 0)                                                        // canceled context
	add(false, 64, 0, 0, 0, 3, setDeadline, 0, writeString, 0, write, 9)          // sets a deadline; empty string
	add(false, 64, 0, 0, 0, 2, write, 24, write, 24)                              // a small write overflows the buffer
	add(true, 64, 9, 0, 0, 2, write, 24, write, 24)                               // the transport fails on that overflow
	add(false, 64, 9, 0, 0, 1, readFrom, 200)                                     // the transport fails within ReadFrom
	add(true, 64, 80, 0, 0, 1, write, 200)                                        // the transport fails after the buffered part
	add(true, 0, 1, 1)                                                            // the transport fails on the close
	add(true, 0, 0, 1, 1)                                                         // shuts down twice

	f.Fuzz(func(t *testing.T, input []byte, isServer bool, bufSize, failAfter uint16) {
		plan := &planReader{input}
		bufSize &= 0x0fff
		var wire bytes.Buffer
		transport := &limitedWriter{w: &wire, n: int(failAfter)}
		if failAfter == 0 {
			transport.n = 1 << 30
		}
		c := newConn(&fakeRWC{w: transport}, nil, isServer, ConnOptions{WriteBufferSize: int(bufSize)})
		defer c.Close()
		capacity := int(bufSize)
		if capacity == 0 {
			capacity = 4096
		}
		capacity = max(capacity, 64) - 14 // the largest frame header

		closed := false // a close frame has been sent
		// written returns the frames sent since the last call. After a
		// transport failure the last frame may be cut short.
		written := func() []wireFrame {
			frames, err := parseWire(wire.Bytes(), !isServer)
			if err != nil && !transport.failed {
				t.Fatalf("written frames: %v", err)
			}
			wire.Reset()
			return frames
		}
		isClose := func(f wireFrame, code CloseCode) bool {
			return f.fin && f.opcode == opClose && len(f.payload) >= 2 &&
				CloseCode(f.payload[0])<<8|CloseCode(f.payload[1]) == code
		}

		for msg := 0; msg < 8 && len(plan.b) > 0; msg++ {
			unusable := closed || transport.failed
			ctx := context.Background()
			switch plan.next() % 8 {
			case 1:
				err := c.Shutdown(CloseGoingAway, "")
				frames := written()
				switch {
				case transport.failed:
				case err != nil:
					t.Fatalf("Shutdown = %v", err)
				case closed && len(frames) != 0, !closed && (len(frames) != 1 || !isClose(frames[0], CloseGoingAway)):
					t.Fatalf("Shutdown wrote %+v, already closed: %v", frames, closed)
				}
				closed = true
				continue
			case 2:
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = canceled
			}

			mt, opcode := MessageBinary, opBinary
			if plan.bool() {
				mt, opcode = MessageText, opText
			}
			var run writeOpsRun
			var ret error
			err := c.Write(ctx, mt, nil, func(w *Writer) error {
				ret = run.run(t, w, plan)
				return ret
			})
			frames := written()
			ce, wrapped := err.(*CallbackError)

			if ctx.Err() != nil {
				if run.ran || !errors.Is(err, context.Canceled) || len(frames) != 0 {
					t.Fatalf("Write with a canceled context = %v, callback ran: %v, frames %+v", err, run.ran, frames)
				}
				continue
			}
			if run.ran {
				if _, err := run.w.Write([]byte("x")); !errors.Is(err, ErrInvalidArgument) || wire.Len() != 0 {
					t.Fatalf("retained Writer = %v, wrote %d bytes", err, wire.Len())
				}
			}
			if unusable || transport.failed {
				if err == nil || wrapped {
					t.Fatalf("Write = %#v on a connection that cannot be written", err)
				}
				if unusable && (run.ran || len(frames) != 0) {
					t.Fatalf("after end of connection: callback ran=%v, wrote %+v", run.ran, frames)
				}
				continue
			}
			if run.flushErr {
				t.Fatalf("an operation failed on a working connection; Write = %v", err)
			}

			data := frames
			sentClose := len(frames) > 0 && isClose(frames[len(frames)-1], CloseInternalError)
			if sentClose {
				data = frames[:len(frames)-1]
			}
			complete := len(data) > 0 && data[len(data)-1].fin
			if len(data) > 0 {
				check := slices.Clone(data)
				check[len(check)-1].fin = true // messageFromFrames wants a complete message
				payload, ferr := messageFromFrames(check, opcode)
				if ferr != nil {
					t.Fatalf("frames: %v", ferr)
				}
				if !bytes.HasPrefix(run.sent, payload) || complete && len(payload) != len(run.sent) {
					t.Fatalf("sent %d bytes (complete: %v), callback wrote %d", len(payload), complete, len(run.sent))
				}
			}

			if ret == nil && !run.source && !run.late {
				if err != nil || !complete || sentClose {
					t.Fatalf("Write = %v, complete: %v, close: %v; want a complete message", err, complete, sentClose)
				}
				continue
			}
			if complete != run.finished {
				t.Fatalf("complete = %v, but the callback ended the message: %v", complete, run.finished)
			}
			// ReadFrom flushes a full buffer to make room for the next read.
			if len(data) > 0 && !run.finished && len(run.sent) < capacity {
				t.Fatalf("sent part of a failed %d-byte message that does not fill the %d-byte buffer", len(run.sent), capacity)
			}
			usable := len(data) == 0 || complete && !run.late
			got := err
			if wrapped {
				got = ce.Err
			}
			switch {
			case wrapped != usable:
				t.Fatalf("Write = %#v, want a CallbackError: %v", err, usable)
			case sentClose == usable:
				t.Fatalf("sent a close: %v, connection usable: %v", sentClose, usable)
			case ret != nil && got != ret, ret == nil && run.source && got != errSource,
				ret == nil && run.late && !errors.Is(got, ErrInvalidArgument):
				t.Fatalf("Write = %v; callback returned %v, source failed: %v", err, ret, run.source)
			}
			closed = closed || sentClose
		}
	})
}

// upgradeConn is the hijacked connection in FuzzUpgradeHeaders. It records
// what Upgrade writes and reports EOF on read. Upgrade uses only Read,
// Write, and Close, so the embedded net.Conn is nil.
type upgradeConn struct {
	net.Conn
	w bytes.Buffer
}

func (c *upgradeConn) Read([]byte) (int, error)    { return 0, io.EOF }
func (c *upgradeConn) Write(p []byte) (int, error) { return c.w.Write(p) }
func (c *upgradeConn) Close() error                { return nil }
func (c *upgradeConn) LocalAddr() net.Addr         { return nil }
func (c *upgradeConn) RemoteAddr() net.Addr        { return nil }

// owsTokens returns the elements of comma-separated header values, with
// optional whitespace (RFC 7230 §3.2.3: space and tab) trimmed.
func owsTokens(values []string) []string {
	var tokens []string
	for _, v := range values {
		for _, t := range strings.Split(v, ",") {
			tokens = append(tokens, strings.Trim(t, " \t"))
		}
	}
	return tokens
}

func hasTokenFold(values []string, token string) bool {
	return slices.ContainsFunc(owsTokens(values), func(t string) bool { return strings.EqualFold(t, token) })
}

// wantKey states RFC 6455 §4.2.1's key rule as a pattern: the base64
// encoding of 16 bytes is 22 characters of the standard alphabet and "==".
func wantKey(k string) bool {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
	return len(k) == 24 && k[22:] == "==" && strings.Trim(k[:22], alphabet) == ""
}

// wantUpgrade states, independently of Upgrade, the status for rejecting r,
// or 0 to accept it. glob selects the AllowedOrigins(true, "*.example.com")
// check instead of the default same-host check.
func wantUpgrade(r *http.Request, glob bool) int {
	switch {
	case !hasTokenFold(r.Header.Values("Connection"), "upgrade"),
		!hasTokenFold(r.Header.Values("Upgrade"), "websocket"),
		len(r.Header.Values("Sec-WebSocket-Version")) != 1,
		r.Header.Get("Sec-WebSocket-Version") != "13",
		len(r.Header.Values("Sec-WebSocket-Key")) != 1,
		!wantKey(r.Header.Get("Sec-WebSocket-Key")):
		return http.StatusBadRequest
	}
	origins := r.Header.Values("Origin")
	if len(origins) == 0 {
		return 0
	}
	if len(origins) > 1 {
		return http.StatusForbidden
	}
	origin := origins[0]
	if origin == "" {
		return 0
	}
	u, err := url.Parse(origin)
	switch {
	case err != nil || u.Host == "":
		return http.StatusForbidden
	case strings.EqualFold(u.Host, r.Host):
		return 0
	case glob:
		if ok, _ := path.Match("*.example.com", strings.ToLower(u.Host)); ok {
			return 0
		}
	}
	return http.StatusForbidden
}

// FuzzUpgradeHeaders drives the server handshake with arbitrary values in
// every header Upgrade inspects, repeated or not (see setHeaderLines), with the default host check and with a
// glob CheckOrigin and subprotocol selection. An independent statement of
// the rules says whether to accept. A rejection must return the expected
// status, with ErrBadHandshake for a protocol error and without it for a
// refused origin, which is the server's policy. An acceptance must write a 101 response that
// net/http parses, with only the handshake headers, the RFC 6455 accept key
// for the request's key, and the client's first supported subprotocol.
func FuzzUpgradeHeaders(f *testing.F) {
	f.Add("Upgrade", "websocket", "13", "dGhlIHNhbXBsZSBub25jZQ==", "https://example.com", "chat, superchat")
	f.Add("keep-alive, Upgrade", "WebSocket", "8", "", "http://example.com:8080", "chat")
	f.Add("upgrade", "websocket", "13", "dGhlIHNhbXBsZSBub25jZQ==", "://bad\x00origin", "a,,b,")             // origin does not parse
	f.Add("Upgrade", "websocket", "13", "AAAAAAAAAAAAAAAAAAAAAA==", "https://chat.example.com", "superchat") // glob origin match
	f.Add("", "", "", "", "", "")
	f.Add("Upgrade", "websocket", "13", "key\r\nX-Injected: 1", "", "x, superchat,chat")                   // not base64 of 16 bytes
	f.Add("Upgrade", "websocket", "13", "dGhlIHNhbXBsZSBub25jZQ=\n", "", "chat")                           // decoder skips the LF
	f.Add("Upgrade", "websocket", "13", "dGhlIHNhbXBsZSBub25jZR==", "", "chat")                            // non-zero trailing bits
	f.Add("\rUpgrAde", "weBsoCket", "13", "dGhlIHNhbXBsZSBub25jZQ==", "", "0")                             // CR is not optional whitespace
	f.Add("upgrade\u00a0", "websocket", "13", "dGhlIHNhbXBsZSBub25jZQ==", "", "\tchat\u00a0, superchat\t") // nor is NBSP; tab is
	f.Add("keep-alive\x00Upgrade", "h2c\x00websocket", "13", "dGhlIHNhbXBsZSBub25jZQ==", "", "x\x00chat")  // tokens on later lines
	f.Add("Upgrade", "websocket", "13", "dGhlIHNhbXBsZSBub25jZQ==\x00dGhlIHNhbXBsZSBub25jZQ==", "", "")    // repeated key
	f.Add("Upgrade", "websocket", "13", "", "", "")                                                        // missing key
	f.Add("Upgrade", "websocket", "13", "dGhlIHNhbXBsZSBub25jZQ==", "null", "")                            // opaque origin
	f.Add("Upgrade", "websocket", "13", "dGhlIHNhbXBsZSBub25jZQ==", "", "mqtt")                            // offers nothing supported

	check := AllowedOrigins(true, "*.example.com")
	f.Fuzz(func(t *testing.T, connection, upgrade, version, key, origin, protocols string) {
		for _, glob := range []bool{false, true} {
			var opts *UpgradeOptions // default host check
			if glob {
				opts = &UpgradeOptions{CheckOrigin: check, SelectSubprotocol: SupportedSubprotocols("chat", "superchat")}
			}
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			setHeaderLines(r.Header, "Connection", connection)
			setHeaderLines(r.Header, "Upgrade", upgrade)
			setHeaderLines(r.Header, "Sec-WebSocket-Version", version)
			setHeaderLines(r.Header, "Sec-WebSocket-Key", key)
			setHeaderLines(r.Header, "Origin", origin)
			setHeaderLines(r.Header, "Sec-WebSocket-Protocol", protocols)

			rec, conn := httptest.NewRecorder(), &upgradeConn{}
			c, err := Upgrade(&hijackRecorder{rec, conn}, r, opts)
			if status := wantUpgrade(r, glob); status != 0 {
				if c != nil {
					c.Close()
					t.Fatalf("glob=%v: Upgrade accepted, want status %d", glob, status)
				}
				if err == nil || rec.Code != status {
					t.Fatalf("glob=%v: Upgrade = %v with status %d, want an error with %d", glob, err, rec.Code, status)
				}
				if got, want := errors.Is(err, ErrBadHandshake), status != http.StatusForbidden; got != want {
					t.Fatalf("glob=%v: status %d: errors.Is(%v, ErrBadHandshake) = %v, want %v", glob, status, err, got, want)
				}
				continue
			}
			if err != nil {
				t.Fatalf("glob=%v: Upgrade = %v, want success", glob, err)
			}
			c.Close()

			raw := conn.w.Bytes()
			resp, err := http.ReadResponse(bufio.NewReader(bytes.NewReader(raw)), r)
			if err != nil {
				t.Fatalf("glob=%v: parse 101 response %q: %v", glob, raw, err)
			}
			sum := sha1.Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
			var wantProto string
			if glob {
				for _, p := range owsTokens(r.Header.Values("Sec-WebSocket-Protocol")) {
					if p == "chat" || p == "superchat" {
						wantProto = p
						break
					}
				}
			}
			switch {
			case resp.StatusCode != http.StatusSwitchingProtocols:
				t.Fatalf("glob=%v: status %d, want 101", glob, resp.StatusCode)
			case resp.Header.Get("Upgrade") != "websocket" || resp.Header.Get("Connection") != "Upgrade":
				t.Fatalf("glob=%v: Upgrade %q, Connection %q", glob, resp.Header.Get("Upgrade"), resp.Header.Get("Connection"))
			case resp.Header.Get("Sec-WebSocket-Accept") != base64.StdEncoding.EncodeToString(sum[:]):
				t.Fatalf("glob=%v: Sec-WebSocket-Accept %q is wrong for key %q", glob, resp.Header.Get("Sec-WebSocket-Accept"), key)
			case resp.Header.Get("Sec-WebSocket-Protocol") != wantProto:
				t.Fatalf("glob=%v: subprotocol %q, want %q for offer %q", glob, resp.Header.Get("Sec-WebSocket-Protocol"), wantProto, protocols)
			}
			for k := range resp.Header {
				switch k {
				case "Upgrade", "Connection", "Sec-Websocket-Accept", "Sec-Websocket-Protocol":
				default:
					t.Fatalf("glob=%v: unexpected response header %q in %q", glob, k, raw)
				}
			}
		}
	})
}

// wantDial states, independently of Dial, the result of a response: nil, or the
// error that must be wrapped. offered is the only subprotocol offered, if any.
func wantDial(h http.Header, status int, echoAccept, writableBody bool, offered string) error {
	accepts, protocols := h.Values("Sec-WebSocket-Accept"), h.Values("Sec-WebSocket-Protocol")
	switch {
	case status != 101:
		return ErrBadStatus
	case !hasTokenFold(h.Values("Upgrade"), "websocket"),
		!hasTokenFold(h.Values("Connection"), "upgrade"),
		!echoAccept || len(accepts) != 1,
		strings.Join(h.Values("Sec-WebSocket-Extensions"), "") != "",
		len(protocols) > 1,
		len(protocols) == 1 && protocols[0] != "" && protocols[0] != offered:
		return ErrBadHandshake
	case !writableBody:
		return ErrInvalidArgument // the Transport's fault, not the server's
	}
	return nil
}

var tokenPattern = regexp.MustCompile("^[-!#$%&'*+.^_`|~0-9A-Za-z]+$")

// FuzzDialResponse drives the client half of the handshake (Dial vetting the
// server's response status and headers) with arbitrary values in every field
// Dial inspects, repeated or not (see setHeaderLines). wantDial, an independent
// statement of the rules, says whether to accept, and if not, which error to
// return.
func FuzzDialResponse(f *testing.F) {
	f.Add(101, "websocket", "Upgrade", "", true, "", "chat", "chat", true)
	f.Add(101, "WebSocket", "keep-alive, upgrade", "", true, "", "", "", true)
	f.Add(101, "websocket", "Upgrade", "", true, "permessage-deflate", "", "", true)
	f.Add(101, "websocket", "Upgrade", "dGhlIHNhbXBsZSBub25jZQ==", false, "", "", "", true)
	f.Add(101, "websocket", "Upgrade", "", true, "", "superchat", "chat", true) // selected an unoffered subprotocol
	f.Add(101, "websocket", "Upgrade", "", true, "", "", "", false)             // good handshake, unwritable body
	f.Add(403, "", "", "", false, "", "", "", false)
	f.Add(101, "websocket", "Upgrade", "", true, "", "", "chat", true)                      // selected none of the offer
	f.Add(101, "websocket", "Upgrade", "", true, "", "chat", "not a token", true)           // invalid offer
	f.Add(101, "h2c\x00websocket", "keep-alive\x00upgrade", "", true, "\x00", "", "", true) // tokens on later lines
	f.Add(101, "websocket", "Upgrade", "\x00", true, "", "", "", true)                      // repeated accept
	f.Add(101, "websocket", "Upgrade", "", true, "", "chat\x00chat", "chat", true)          // repeated subprotocol
	f.Add(101, "websocket", "Upgrade", "", true, "\x00x-ext", "", "", true)                 // extension on a later line
	f.Add(101, "h2c", "Upgrade", "", true, "", "", "", true)                                // wrong Upgrade
	f.Add(101, "websocket", "keep-alive", "", true, "", "", "", true)                       // wrong Connection
	f.Add(101, "websocket", "Upgrade", "", true, "", "v1.chat", "v1.chat", true)            // subprotocol with punctuation

	f.Fuzz(func(t *testing.T, status int, upgrade, connection, accept string, echoAccept bool, extensions, subprotocol, offered string, writableBody bool) {
		rt := &dialResponseRT{
			status: status, upgrade: upgrade, connection: connection,
			accept: accept, extensions: extensions, subprotocol: subprotocol,
			echoAccept: echoAccept, writableBody: writableBody,
		}
		opts := &DialOptions{
			Transport:         rt,
			ResponseBodyLimit: 64,
		}
		if offered != "" {
			opts.Subprotocols = []string{offered}
		}

		c, resp, err := Dial(context.Background(), "ws://example.com/", opts, nil)
		if c != nil {
			defer c.Close()
		}
		if (c == nil) != (err != nil) {
			t.Fatalf("Dial = %v, _, %v; want a Conn or an error", c, err)
		}
		if offered != "" && !tokenPattern.MatchString(offered) {
			if resp != nil || !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("Dial offering %q = %v, %v; want ErrInvalidArgument before the request", offered, resp, err)
			}
			return
		}
		if resp == nil {
			t.Fatalf("Dial returned no response: %v", err)
		}

		want := wantDial(resp.Header, status, echoAccept, writableBody, offered)
		if want == nil {
			if err != nil {
				t.Fatalf("Dial = %v, want success", err)
			}
			if got := c.Subprotocol(); got != resp.Header.Get("Sec-WebSocket-Protocol") {
				t.Fatalf("Subprotocol = %q, server selected %q", got, resp.Header.Get("Sec-WebSocket-Protocol"))
			}
			return
		}
		for _, e := range []error{ErrBadStatus, ErrBadHandshake, ErrInvalidArgument} {
			// ErrBadStatus wraps ErrBadHandshake.
			if got := errors.Is(err, e); got != errors.Is(want, e) {
				t.Fatalf("Dial = %v; want only %v", err, want)
			}
		}
		// Only an HTTP error response has a body to capture, and
		// dialResponseRT's writable body is empty.
		wantBody := ""
		if status != 101 && !writableBody {
			wantBody = "rejected"
		}
		if body, err := io.ReadAll(resp.Body); err != nil || string(body) != wantBody {
			t.Fatalf("response body = %q, %v; want %q", body, err, wantBody)
		}
	})
}

// FuzzClosePayload checks the close-frame payload helpers: truncateUTF8 must
// return a UTF-8-validity-preserving prefix within the limit, buildClosePayload
// must fit the control-frame cap, and a payload built from a valid wire code
// and reason must round-trip through parseClosePayload while anything else is
// rejected. closePayload, which Shutdown and Abort use, must turn any
// arguments into a close that round-trips and keep valid arguments.
func FuzzClosePayload(f *testing.F) {
	f.Add(uint16(1000), "normal closure")
	f.Add(uint16(1015), "")                       // receive-only code: invalid on the wire
	f.Add(uint16(3000), strings.Repeat("é", 100)) // multi-byte rune spanning the truncation cut
	f.Add(uint16(65535), "\xff\xfe")              // out-of-range code, invalid UTF-8 reason
	f.Add(uint16(1005), "bye")                    // sent as a close without status; reason dropped
	f.Add(uint16(1000), "bye\xff")                // valid code, invalid UTF-8 reason

	f.Fuzz(func(t *testing.T, code uint16, reason string) {
		trunc := truncateUTF8(reason, maxControlPayload-2)
		if len(trunc) > maxControlPayload-2 {
			t.Fatalf("truncateUTF8 returned %d bytes, limit %d", len(trunc), maxControlPayload-2)
		}
		if !strings.HasPrefix(reason, trunc) {
			t.Fatalf("truncateUTF8 result %q is not a prefix of %q", trunc, reason)
		}
		if utf8.ValidString(reason) && !utf8.ValidString(trunc) {
			t.Fatalf("truncateUTF8 broke valid UTF-8: %q", trunc)
		}

		p := buildClosePayload(CloseCode(code), reason)
		if len(p) > maxControlPayload {
			t.Fatalf("close payload is %d bytes, limit %d", len(p), maxControlPayload)
		}
		gotCode, gotReason, err := parseClosePayload(p)
		switch {
		case !validWireCloseCode(CloseCode(code)) || !utf8.ValidString(trunc):
			if err == nil {
				t.Fatalf("parseClosePayload accepted code %d, reason %q", code, trunc)
			}
		case err != nil:
			t.Fatalf("parseClosePayload: %v", err)
		case gotCode != CloseCode(code) || gotReason != trunc:
			t.Fatalf("round trip = (%d, %q), want (%d, %q)", gotCode, gotReason, code, trunc)
		}

		// The uint16 input cannot express codes beyond the wire format.
		for _, in := range []CloseCode{CloseCode(code), CloseCode(code) + 1<<16} {
			wire := closePayload(in, reason)
			if in == CloseNoStatusReceived {
				if len(wire) != 0 {
					t.Fatalf("closePayload(%d, %q) = %q, want an empty payload", in, reason, wire)
				}
				continue
			}
			c, r, perr := parseClosePayload(wire)
			validCode, validReason := validWireCloseCode(in), utf8.ValidString(reason)
			switch {
			case perr != nil:
				t.Fatalf("closePayload(%d, %q) sends %q, which does not parse: %v", in, reason, wire, perr)
			case validCode && c != in, !validCode && c != CloseInternalError:
				t.Fatalf("closePayload(%d, %q) code = %d", in, reason, c)
			case validReason && r != trunc:
				t.Fatalf("closePayload(%d, %q) reason = %q", in, reason, r)
			}
		}
	})
}

// refMask is the naive per-byte reference for maskCopy.
func refMask(b []byte, key [4]byte, pos int) int {
	pos &= 3
	for i := range b {
		b[i] ^= key[(pos+i)&3]
	}
	return (pos + len(b)) & 3
}

// FuzzMaskCopy checks maskCopy (out-of-place and in-place) against the
// naive per-byte reference (refMask) for arbitrary payloads, keys, and
// starting positions.
//
// maskCopy steps by 32, 16, and 8 bytes before its byte loop, so the seeds
// straddle those sizes and their multiples.
func FuzzMaskCopy(f *testing.F) {
	f.Add([]byte("hello, world!"), byte(0x37), byte(0xfa), byte(0x21), byte(0x3d), 0)
	f.Add(bytes.Repeat([]byte("0123456789"), 13), byte(1), byte(2), byte(3), byte(4), 2)
	f.Add([]byte(nil), byte(0), byte(0), byte(0), byte(0), 0)
	for i, n := range []int{7, 8, 15, 16, 23, 24, 31, 32, 33, 47, 56, 63, 64, 65, 72, 79, 80, 95, 96, 127, 128, 129, 200} {
		b := make([]byte, n)
		for j := range b {
			b[j] = byte(j)
		}
		f.Add(b, byte(0x37), byte(0xfa), byte(0x21), byte(0x3d), i%4)
	}

	f.Fuzz(func(t *testing.T, b []byte, k0, k1, k2, k3 byte, pos int) {
		key := [4]byte{k0, k1, k2, k3}
		want := append([]byte(nil), b...)
		wantPos := refMask(want, key, pos)

		dst := make([]byte, len(b))
		if got := maskCopy(dst, b, key, pos); got != wantPos {
			t.Fatalf("position = %d, want %d", got, wantPos)
		}
		if !bytes.Equal(dst, want) {
			t.Fatal("out-of-place maskCopy disagrees with reference")
		}

		work := append([]byte(nil), b...)
		maskCopy(work, work, key, pos)
		if !bytes.Equal(work, want) {
			t.Fatal("in-place maskCopy disagrees with reference")
		}
	})
}

// FuzzUTF8Validate fuzzes the streaming UTF-8 check against utf8.Valid:
// whole-buffer and prefix validity must match it, and feeding the bytes in two
// pieces (split at every offset) must reach the same final state as feeding
// them whole, the carry-across-chunks property the streaming read path relies
// on. The split loop is O(n^2), so it is capped; the whole-buffer check always
// runs.
func FuzzUTF8Validate(f *testing.F) {
	for _, tc := range utf8Cases {
		f.Add(tc.bytes)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		whole := utf8Validate(utf8Accept, data)
		if got, want := whole == utf8Accept, utf8.Valid(data); got != want {
			t.Fatalf("accept = %v, utf8.Valid = %v for %x", got, want, data)
		}
		if len(data) > 1024 {
			return // bound the O(n^2) split check on large inputs
		}
		for i := 0; i <= len(data); i++ {
			s := utf8Validate(utf8Accept, data[:i])
			if got, want := s == utf8Accept, utf8.Valid(data[:i]); got != want {
				t.Fatalf("prefix accept = %v, utf8.Valid = %v for %x of %x", got, want, data[:i], data)
			}
			if s = utf8Validate(s, data[i:]); s != whole {
				t.Fatalf("split at %d gave state %d, whole = %d for %x", i, s, whole, data)
			}
		}
	})
}
