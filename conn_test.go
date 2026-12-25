package websocket

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"
)

// TestMain fails the package if Go 1.27's runtime profile finds an unreachable
// goroutine blocked on a synchronization primitive after the tests finish.
func TestMain(m *testing.M) {
	code := m.Run()
	if code == 0 {
		profile := pprof.Lookup("goroutineleak")
		var leaks bytes.Buffer
		_ = profile.WriteTo(&leaks, 1) // bytes.Buffer never returns a write error.
		if profile.Count() != 0 {
			fmt.Fprintf(os.Stderr, "runtime goroutineleak profile:\n%s", leaks.Bytes())
			code = 1
		}
	}
	os.Exit(code)
}

// TestServerReadsZeroMaskKey verifies the server accepts a masked frame whose
// mask key is all zeros.
func TestServerReadsZeroMaskKey(t *testing.T) {
	c, peer := connPair(t, withServer(true))
	payload := "hello, world"
	go func() {
		// Text frame, fin, mask bit set, all-zero key, payload in the clear.
		frame := []byte{0x80 | opText, 0x80 | byte(len(payload)), 0, 0, 0, 0}
		frame = append(frame, payload...)
		_, _ = peer.Write(frame)
	}()

	wantMessage(t, c, nil, MessageText, payload)
}

// frameBytes serializes frames as the peer would put them on the wire.
func frameBytes(frames []peerFrame) []byte {
	var wire []byte
	for _, f := range frames {
		wire = appendFrame(wire, false, f.fin, f.opcode, f.payload)
	}
	return wire
}

// deliveries are the transport segmentations every framing case runs under.
// The read path parses with io.ReadFull loops over a bufio.Reader, so the
// message delivered must not depend on how the bytes were chopped into
// writes: one write per frame (the typical arrival), the whole conversation
// in a single write (several frames sitting in the read buffer at once), and
// 3-byte chunks (frame headers, extended length fields, and multi-byte UTF-8
// runes all split across transport reads).
var deliveries = []struct {
	name  string
	write func(w io.Writer, frames []peerFrame) error
}{
	{"PerFrame", func(w io.Writer, frames []peerFrame) error {
		for _, f := range frames {
			if err := writePeerFrame(w, f.fin, f.opcode, f.payload); err != nil {
				return err
			}
		}
		return nil
	}},
	{"OneWrite", func(w io.Writer, frames []peerFrame) error {
		_, err := w.Write(frameBytes(frames))
		return err
	}},
	{"Chunked", func(w io.Writer, frames []peerFrame) error {
		for wire := frameBytes(frames); len(wire) > 0; {
			n := min(3, len(wire))
			if _, err := w.Write(wire[:n]); err != nil {
				return err
			}
			wire = wire[n:]
		}
		return nil
	}},
}

// TestReadMessageFramingVariants reads one message from hand-built peer
// frames — fragmentation, empty fragments, each length encoding, and control
// frames interleaved mid-message — delivered under every segmentation in
// deliveries, and expects the same (type, payload) from all of them.
func TestReadMessageFramingVariants(t *testing.T) {
	short := []byte("hello, world")
	thousand := bytes.Repeat([]byte("X"), 1000)
	medium := bytes.Repeat([]byte("x"), 500)   // forces 16-bit length
	large := bytes.Repeat([]byte("y"), 70_000) // forces 64-bit length
	combo := bytes.Repeat([]byte("z"), 4*30_000)

	cases := []struct {
		name        string
		frames      []peerFrame
		wantOp      MessageType
		wantPayload []byte
	}{
		{
			name:   "SingleFrame",
			frames: []peerFrame{{fin: true, opcode: opText, payload: short}},
			wantOp: MessageText, wantPayload: short,
		},
		{
			name:   "EmptySingleFrame",
			frames: []peerFrame{{fin: true, opcode: opText}},
			wantOp: MessageText, wantPayload: nil,
		},
		{
			name:   "TwoFragments",
			frames: fragments(opText, short, 5, 7),
			wantOp: MessageText, wantPayload: short,
		},
		{
			name:   "ManyFragments",
			frames: fragments(opBinary, thousand, 100, 100, 100, 100, 100, 100, 100, 100, 100, 100),
			wantOp: MessageBinary, wantPayload: thousand,
		},
		{
			name:   "EmptyFirstFragment",
			frames: fragments(opText, short, 0, 12),
			wantOp: MessageText, wantPayload: short,
		},
		{
			name:   "EmptyMiddleFragment",
			frames: fragments(opText, short, 5, 0, 7),
			wantOp: MessageText, wantPayload: short,
		},
		{
			name:   "EmptyLastFragment",
			frames: fragments(opText, short, 12, 0),
			wantOp: MessageText, wantPayload: short,
		},
		{
			name:   "AllEmptyFragments",
			frames: fragments(opText, nil, 0, 0, 0),
			wantOp: MessageText, wantPayload: nil,
		},
		{
			name:   "SixteenBitLength",
			frames: []peerFrame{{fin: true, opcode: opBinary, payload: medium}},
			wantOp: MessageBinary, wantPayload: medium,
		},
		{
			name:   "SixtyFourBitLength",
			frames: []peerFrame{{fin: true, opcode: opBinary, payload: large}},
			wantOp: MessageBinary, wantPayload: large,
		},
		{
			name:   "BinaryArbitraryBytes",
			frames: []peerFrame{{fin: true, opcode: opBinary, payload: []byte{0x00, 0x01, 0xfe, 0xff}}},
			wantOp: MessageBinary, wantPayload: []byte{0x00, 0x01, 0xfe, 0xff},
		},
		{
			name: "PingBetweenFragments",
			frames: []peerFrame{
				{fin: false, opcode: opText, payload: []byte("hello, ")},
				{fin: true, opcode: opPing, payload: []byte("p1")},
				{fin: true, opcode: opContinuation, payload: []byte("world")},
			},
			wantOp: MessageText, wantPayload: []byte("hello, world"),
		},
		{
			name: "EmptyPingBetweenFragments",
			frames: []peerFrame{
				{fin: false, opcode: opText, payload: []byte("hello, ")},
				{fin: true, opcode: opPing},
				{fin: true, opcode: opContinuation, payload: []byte("world")},
			},
			wantOp: MessageText, wantPayload: []byte("hello, world"),
		},
		{
			// Unsolicited Pong is allowed (RFC 6455 §5.5.3).
			name: "PongBetweenFragments",
			frames: []peerFrame{
				{fin: false, opcode: opText, payload: []byte("hello, ")},
				{fin: true, opcode: opPong, payload: []byte("unsolicited")},
				{fin: true, opcode: opContinuation, payload: []byte("world")},
			},
			wantOp: MessageText, wantPayload: []byte("hello, world"),
		},
		{
			name: "MultipleControlsBetweenFragments",
			frames: []peerFrame{
				{fin: false, opcode: opText, payload: []byte("hel")},
				{fin: true, opcode: opPing, payload: []byte("p1")},
				{fin: true, opcode: opPong, payload: []byte("unsolicited")},
				{fin: true, opcode: opContinuation, payload: []byte("lo")},
			},
			wantOp: MessageText, wantPayload: []byte("hello"),
		},
		{
			// 4 fragments of 30 KiB (each requires 16-bit length on the
			// wire) with pings interleaved; total payload > 64 KiB.
			name:        "PingWithLargeFragmentedMessage",
			frames:      interleavePings(fragments(opBinary, combo, 30_000, 30_000, 30_000, 30_000)),
			wantOp:      MessageBinary,
			wantPayload: combo,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, d := range deliveries {
				t.Run(d.name, func(t *testing.T) {
					c, peer := connPair(t)
					errc := make(chan error, 1)
					go func() { errc <- d.write(peer, tc.frames) }()
					// The conn answers inbound Pings inline with ReadMessage,
					// and net.Pipe is unbuffered: drain the peer side
					// concurrently so any auto-Pong write doesn't block the
					// read path.
					go drainPeer(peer)

					got, op, err := c.ReadMessage(nil)
					if err != nil {
						t.Fatalf("ReadMessage: %v", err)
					}
					if op != tc.wantOp {
						t.Errorf("op = %v, want %v", op, tc.wantOp)
					}
					if !bytes.Equal(got, tc.wantPayload) {
						t.Errorf("payload len %d, want %d", len(got), len(tc.wantPayload))
					}
					if err := <-errc; err != nil {
						t.Errorf("peer write: %v", err)
					}
				})
			}
		})
	}
}

// interleavePings returns a frame list with a 1-byte Ping inserted
// before every data frame except the first.
func interleavePings(data []peerFrame) []peerFrame {
	out := make([]peerFrame, 0, 2*len(data)-1)
	out = append(out, data[0])
	for _, f := range data[1:] {
		out = append(out, peerFrame{fin: true, opcode: opPing, payload: []byte("p")})
		out = append(out, f)
	}
	return out
}

// TestPeerProtocolViolation covers peer input that the conn must reject above
// the header-parse layer: bad opcodes and control frames, bad data-frame
// sequencing, messages over MaxMessageSize (rejected on the frame header,
// before any payload is read), malformed close payloads, and text that is not
// valid UTF-8 (RFC 6455 §8.1). In each case the read fails with ErrProtocol,
// its message names the violation, and the peer receives a close frame with
// the matching code (RFC 6455 §7.1.7). Malformed frame headers are tested
// against readHeader in protocol_test.go.
func TestPeerProtocolViolation(t *testing.T) {
	tenByteFragment := append([]byte{0x02, 0x0a}, make([]byte, 10)...) // Binary, no FIN
	cases := []struct {
		name     string
		maxMsg   int // 0 = unlimited
		wire     []byte
		wantSub  string
		wantCode CloseCode
	}{
		{"RSVBit", 0, []byte{0xc1, 0x00}, "RSV bits set", CloseProtocolError},
		{"ReservedDataOpcode", 0, []byte{0x83, 0x00}, "expected data frame", CloseProtocolError},
		{"ReservedControlOpcode", 0, []byte{0x8b, 0x00}, "unknown control opcode", CloseProtocolError},
		{"FragmentedControlFrame", 0, []byte{0x09, 0x00}, "fragmented control", CloseProtocolError},
		// A ping declaring a 126-byte payload, over the 125-byte limit.
		{"OversizedControlFrame", 0, []byte{0x89, 126, 0x00, 0x7e}, "oversized control", CloseProtocolError},
		{"ContinuationAsFirstFrame", 0, []byte{0x80, 0x00}, "expected data frame", CloseProtocolError},
		// A non-FIN text fragment followed by a new text frame where a
		// continuation is required (RFC 6455 §5.4).
		{"NonContinuationBetweenFragments", 0,
			[]byte{0x01, 0x05, 'h', 'e', 'l', 'l', 'o', 0x81, 0x05, 'w', 'o', 'r', 'l', 'd'},
			"expected continuation", CloseProtocolError},
		{"MessageTooBig", 16, []byte{0x82, 0x20}, "exceeds MaxMessageSize", CloseMessageTooBig},
		// 10 bytes sent + 30 declared > 20.
		{"CumulativeTooBig", 20, append(tenByteFragment, 0x00, 30), "exceeds MaxMessageSize", CloseMessageTooBig},
		{"CloseTooShort", 0, []byte{0x88, 0x01, 0x03}, "shorter than 2 bytes", CloseProtocolError},
		// Code 1004 is reserved on the wire.
		{"CloseReservedCode", 0, []byte{0x88, 0x02, 0x03, 0xec}, "invalid inbound close code", CloseProtocolError},
		{"InvalidUTF8", 0, []byte{0x81, 0x01, 0xff}, "invalid UTF-8", CloseInvalidData},
		// The message ends in the middle of a 2-byte rune.
		{"IncompleteUTF8", 0, []byte{0x81, 0x03, 'a', 'b', 0xc3}, "incomplete UTF-8", CloseInvalidData},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, peer := connPair(t, withMaxMsg(tc.maxMsg))
			got := make(chan peerFrame, 1)
			go func() {
				_, _ = peer.Write(tc.wire)
				got <- readPeerFrame(t, peer)
			}()
			_, _, err := c.ReadMessage(nil)
			if !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("ReadMessage err = %v, want ErrProtocol with %q", err, tc.wantSub)
			}
			wantClose(t, <-got, tc.wantCode)
		})
	}
}

// TestReaderAbort covers Reader.Abort: the read half stops without draining
// the message (the promised payload bytes are never sent), the peer receives
// a close frame with the given code, and the enclosing Read returns the
// callback's error, or an ErrClosed-wrapping error when the callback
// returns nil.
func TestReaderAbort(t *testing.T) {
	sentinel := errors.New("reject message")
	cases := []struct {
		name        string
		callbackErr error
		wantErr     error
	}{
		{"CallbackError", sentinel, sentinel},
		{"NilCallbackError", nil, ErrClosed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, peer := connPair(t)
			errCh := make(chan error, 1)
			go func() {
				errCh <- c.Read(nil, func(r *Reader) error {
					if err := r.Abort(ClosePolicyViolation, "bad message"); err != nil {
						return err
					}
					return tc.callbackErr
				})
			}()

			// Start a message but do not send the promised payload. A
			// non-aborted Reader.close would try to drain those 5 bytes
			// before Read returns.
			if _, err := peer.Write([]byte{0x82, 0x05}); err != nil {
				t.Fatalf("peer write header: %v", err)
			}
			wantClose(t, readPeerFrame(t, peer), ClosePolicyViolation)
			if err := <-errCh; !errors.Is(err, tc.wantErr) {
				t.Fatalf("Read err = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

// TestReaderAbortAfterFailure checks that Abort on a connection that has
// already failed preserves the cause: Read reports the write timeout, not the
// abort, unless the callback returns its own error, and later reads report the
// timeout in either case.
func TestReaderAbortAfterFailure(t *testing.T) {
	sentinel := errors.New("reject message")
	cases := []struct {
		name        string
		callbackErr error
		wantErr     error
	}{
		{"CallbackError", sentinel, sentinel},
		{"NilCallbackError", nil, ErrTimeout},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, peer := connPair(t)
				go func() {
					// Start a message but do not send its payload.
					_, _ = peer.Write([]byte{0x82, 0x05})
				}()
				err := c.Read(nil, func(r *Reader) error {
					// The peer never reads, so the write times out.
					opts := &WriteOptions{MessageTimeout: time.Second}
					if err := c.WriteMessage(t.Context(), MessageText, opts, []byte("x")); !errors.Is(err, ErrTimeout) {
						t.Errorf("WriteMessage = %v, want ErrTimeout", err)
					}
					if err := r.Abort(ClosePolicyViolation, "bad message"); err != nil {
						t.Errorf("Abort = %v, want nil", err)
					}
					return tc.callbackErr
				})
				if !errors.Is(err, tc.wantErr) {
					t.Errorf("Read = %v, want %v", err, tc.wantErr)
				}
				if _, _, err := c.ReadMessage(nil); !errors.Is(err, ErrTimeout) {
					t.Errorf("later ReadMessage = %v, want ErrTimeout", err)
				}
			})
		})
	}
}

func TestPingFromPeerAnsweredWithPong(t *testing.T) {
	c, peer := connPair(t)

	go func() {
		// Peer sends a ping, reads our pong, then sends data so the
		// reader returns.
		if err := writePeerFrame(peer, true, opPing, []byte("ping data")); err != nil {
			return
		}
		f := readPeerFrame(t, peer)
		if f.opcode != opPong || string(f.payload) != "ping data" {
			t.Errorf("expected pong %q, got %+v", "ping data", f)
		}
		_ = writePeerFrame(peer, true, opText, []byte("hi"))
	}()

	wantMessage(t, c, nil, MessageText, "hi")
}

// TestWriteSingleFrame covers writes whose whole message goes out as one FIN
// frame: WriteMessage for each type (FIN folded onto the data frame, no empty
// terminator), empty messages, coalescing of small Write/WriteString calls,
// and Final folding FIN onto a payload far larger than the staging buffer.
// Reading exactly one frame and requiring FIN on it proves nothing
// fragmented.
func TestWriteSingleFrame(t *testing.T) {
	large := strings.Repeat("z", 300) // >> the 64 B minimum buffer
	// exact fills the minimum buffer's payload room to the byte.
	exact := strings.Repeat("e", minWriteBufferSize-maxHeaderLen)

	cases := []struct {
		name    string
		bufSize int // 0 = default
		write   func(t *testing.T, c *Conn) error
		wantOp  int
		want    string
	}{
		{
			name: "WriteMessageBinary",
			write: func(t *testing.T, c *Conn) error {
				return c.WriteMessage(context.Background(), MessageBinary, nil, []byte("hello, world"))
			},
			wantOp: opBinary, want: "hello, world",
		},
		{
			name: "WriteMessageText",
			write: func(t *testing.T, c *Conn) error {
				return c.WriteMessage(context.Background(), MessageText, nil, []byte("x"))
			},
			wantOp: opText, want: "x",
		},
		{
			// Empty WriteMessage: w.Write of an empty slice is a no-op, so
			// the writer's close emits a single empty FIN frame.
			name: "EmptyMessage",
			write: func(t *testing.T, c *Conn) error {
				return c.WriteMessage(context.Background(), MessageBinary, nil, nil)
			},
			wantOp: opBinary, want: "",
		},
		{
			// Small writes that fit the staging buffer coalesce into a
			// single final frame rather than one frame per Write.
			name: "CoalescedWrites",
			write: func(t *testing.T, c *Conn) error {
				return c.Write(context.Background(), MessageText, nil, func(w *Writer) error {
					if _, err := w.Write([]byte("part1")); err != nil {
						return err
					}
					_, err := w.Write([]byte("part2"))
					return err
				})
			},
			wantOp: opText, want: "part1part2",
		},
		{
			name: "CoalescedWriteStrings",
			write: func(t *testing.T, c *Conn) error {
				return c.Write(context.Background(), MessageText, nil, func(w *Writer) error {
					if _, err := w.WriteString("foo"); err != nil {
						return err
					}
					_, err := io.WriteString(w, "bar") // exercises the io.StringWriter path
					return err
				})
			},
			wantOp: opText, want: "foobar",
		},
		{
			// The headline of coalescing: Final() followed by one write much
			// larger than the staging buffer still goes out as exactly one
			// frame carrying the whole payload, chunked masked through the
			// buffer on this client-mode conn. If it had fragmented, this
			// frame would hold only a buffer's worth without FIN.
			name:    "FinalThenLargeWrite",
			bufSize: minWriteBufferSize,
			write: func(t *testing.T, c *Conn) error {
				return c.Write(context.Background(), MessageText, nil, func(w *Writer) error {
					w.Final()
					_, err := w.Write([]byte(large))
					return err
				})
			},
			wantOp: opText, want: large,
		},
		{
			// WriteString shares Write's Final semantics: the data through
			// this call finishes the message.
			name: "FinalThenWriteString",
			write: func(t *testing.T, c *Conn) error {
				return c.Write(context.Background(), MessageText, nil, func(w *Writer) error {
					w.Final()
					_, err := w.WriteString("last")
					return err
				})
			},
			wantOp: opText, want: "last",
		},
		{
			// A write that fills the buffer exactly is held until the message
			// ends or more arrives; flushing it at once would cost a second,
			// empty final frame.
			name:    "ExactBufferFill",
			bufSize: minWriteBufferSize,
			write: func(t *testing.T, c *Conn) error {
				return c.Write(context.Background(), MessageText, nil, func(w *Writer) error {
					_, err := w.Write([]byte(exact))
					return err
				})
			},
			wantOp: opText, want: exact,
		},
		{
			name:    "ExactBufferFillAcrossWrites",
			bufSize: minWriteBufferSize,
			write: func(t *testing.T, c *Conn) error {
				return c.Write(context.Background(), MessageText, nil, func(w *Writer) error {
					if _, err := w.Write([]byte(exact[:20])); err != nil {
						return err
					}
					_, err := w.WriteString(exact[20:])
					return err
				})
			},
			wantOp: opText, want: exact,
		},
		{
			name:    "ExactBufferFillReadFrom",
			bufSize: minWriteBufferSize,
			write: func(t *testing.T, c *Conn) error {
				return c.Write(context.Background(), MessageText, nil, func(w *Writer) error {
					// iotest.DataErrReader delivers the last bytes with io.EOF;
					// they must not be lost.
					_, err := w.ReadFrom(iotest.DataErrReader(strings.NewReader(exact)))
					return err
				})
			},
			wantOp: opText, want: exact,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, peer := connPair(t, withBufSize(tc.bufSize))
			done := make(chan peerFrame, 1)
			go func() { done <- readPeerFrame(t, peer) }()
			if err := tc.write(t, c); err != nil {
				t.Fatalf("write: %v", err)
			}
			f := <-done
			if !f.fin || f.opcode != tc.wantOp || string(f.payload) != tc.want {
				t.Errorf("frame = {fin:%v opcode:%d payload:%q}, want FIN, opcode %d, payload %q",
					f.fin, f.opcode, f.payload, tc.wantOp, tc.want)
			}
		})
	}
}

// readerOnly hides any io.WriterTo on the wrapped reader (only io.Reader's
// Read is promoted through the interface field), forcing io.Copy to use
// the destination's ReadFrom.
type readerOnly struct{ io.Reader }

func TestWriterReadFrom(t *testing.T) {
	// io.Copy into a Writer uses Writer.ReadFrom. With a small staging
	// buffer it streams many frames (the io.Copy fallback would emit just
	// one data frame + terminator), which must reassemble to the source.
	c, peer := connPair(t, withBufSize(minWriteBufferSize)) // 64 B buffer

	payload := bytes.Repeat([]byte("abcdefgh"), 200) // 1600 B
	done := make(chan struct{})
	var frames []peerFrame
	var got []byte
	go func() {
		defer close(done)
		frames, got = readPeerMessage(t, peer)
	}()

	err := c.Write(context.Background(), MessageBinary, nil, func(w *Writer) error {
		n, err := io.Copy(w, readerOnly{bytes.NewReader(payload)})
		if err != nil {
			return err
		}
		if n != int64(len(payload)) {
			t.Errorf("io.Copy n = %d, want %d", n, len(payload))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	<-done

	if len(frames) <= 2 {
		t.Errorf("got %d frames, want many (ReadFrom should stream through the buffer)", len(frames))
	}
	if !bytes.Equal(got, payload) {
		t.Errorf("reassembled %d bytes, want %d", len(got), len(payload))
	}
}

func TestWriterReadFromSourceErrorFailsMessage(t *testing.T) {
	// A non-EOF read error from the source must fail the message so it cannot be
	// silently completed: even when the callback discards the error and returns
	// nil, Conn.Write reports it and sends nothing more of the message. What the
	// source returned before the error is still buffered, so the message is
	// dropped and the connection stays usable.
	c, peer := connPair(t)
	sentinel := errors.New("source read failed")

	got := make(chan peerFrame, 1)
	go func() { got <- readPeerFrame(t, peer) }()

	var readFromErr error
	err := c.Write(context.Background(), MessageBinary, nil, func(w *Writer) error {
		_, readFromErr = w.ReadFrom(io.MultiReader(strings.NewReader("partial"), iotest.ErrReader(sentinel)))
		return nil // swallow it; the message must still not complete
	})
	if !errors.Is(readFromErr, sentinel) {
		t.Errorf("ReadFrom err = %v, want sentinel", readFromErr)
	}
	if !errors.Is(err, sentinel) {
		t.Errorf("Write err = %v, want sentinel (message must not silently complete)", err)
	}
	if err := c.WriteMessage(context.Background(), MessageText, nil, []byte("next")); err != nil {
		t.Fatalf("WriteMessage after the dropped message: %v", err)
	}
	if f := <-got; f.opcode != opText || !f.fin || string(f.payload) != "next" {
		t.Errorf("peer received %+v, want only the next message", f)
	}
}

func TestWriterReadFromSourceTimeout(t *testing.T) {
	for _, size := range []int{0, 10, 100} {
		for _, swallow := range []bool{false, true} {
			t.Run(fmt.Sprintf("bytes=%d/swallow=%v", size, swallow), func(t *testing.T) {
				var wire bytes.Buffer
				rwc := &closeTrackingRwc{ReadWriteCloser: &fakeRWC{w: &wire}}
				c := newTestConn(t, rwc, withBufSize(minWriteBufferSize))
				sourceErr := fmt.Errorf("source connection: %w", ErrTimeout)
				err := c.Write(context.Background(), MessageBinary, nil, func(w *Writer) error {
					_, err := w.ReadFrom(io.MultiReader(
						strings.NewReader(strings.Repeat("x", size)), iotest.ErrReader(sourceErr)))
					if err != sourceErr {
						t.Errorf("ReadFrom = %v, want source error", err)
					}
					if swallow {
						return nil
					}
					return err
				})
				buffered := size < minWriteBufferSize-maxHeaderLen
				if buffered {
					wantCallbackError(t, err, sourceErr)
				} else if err != sourceErr {
					t.Errorf("Write = %v, want unwrapped source error", err)
				}
				if rwc.closed.Load() || c.loadTerminalErr() != nil {
					t.Fatalf("source timeout tore down destination: %v", c.loadTerminalErr())
				}
				if buffered {
					if wire.Len() != 0 {
						t.Fatalf("failed buffered message wrote %d bytes", wire.Len())
					}
					if err := c.WriteMessage(context.Background(), MessageText, nil, []byte("next")); err != nil {
						t.Fatal(err)
					}
					if f := readPeerFrame(t, &wire); f.opcode != opText || !f.fin || string(f.payload) != "next" {
						t.Errorf("next message = %+v", f)
					}
					return
				}
				// A failed source after a partial send still requires a graceful
				// close, so the peer can abandon the incomplete message.
				for wire.Len() > 0 {
					f := readPeerFrame(t, &wire)
					if wire.Len() == 0 {
						if f.opcode != opClose || !bytes.Equal(f.payload, buildClosePayload(CloseInternalError, "")) {
							t.Errorf("last frame = %+v, want internal-error close", f)
						}
					} else if f.fin {
						t.Errorf("failed message was completed: %+v", f)
					}
				}
				if err := c.WriteMessage(context.Background(), MessageText, nil, []byte("next")); !errors.Is(err, ErrCloseSent) {
					t.Errorf("write after partial source failure = %v, want ErrCloseSent", err)
				}
			})
		}
	}
}

// TestConcurrentWriteMessages checks that concurrent writers each deliver
// whole messages, each as its own single frame.
func TestConcurrentWriteMessages(t *testing.T) {
	const writers, perWriter = 8, 50
	c, peer := connPair(t)

	done := make(chan map[string]int)
	go func() {
		seen := make(map[string]int)
		for range writers * perWriter {
			f := readPeerFrame(t, peer)
			if !f.fin || f.opcode != opText {
				t.Errorf("frame fin=%v opcode=%d, want a single text frame", f.fin, f.opcode)
			}
			seen[string(f.payload)]++
		}
		done <- seen
	}()

	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() {
			msg := []byte(fmt.Sprintf("writer-%d", i))
			for range perWriter {
				if err := c.WriteMessage(context.Background(), MessageText, nil, msg); err != nil {
					t.Errorf("WriteMessage: %v", err)
					return
				}
			}
		})
	}
	wg.Wait()

	seen := <-done
	for i := range writers {
		if n := seen[fmt.Sprintf("writer-%d", i)]; n != perWriter {
			t.Errorf("writer-%d: got %d messages, want %d", i, n, perWriter)
		}
	}
}

func TestConcurrentReadRejected(t *testing.T) {
	c, peer := connPair(t)

	// Claim the reader to simulate a read already in progress. A
	// connection has a single read loop, so a second concurrent Read is a
	// caller bug: it fails fast rather than blocking behind the in-flight read.
	c.reader.busy.Store(true)

	_, _, err := c.ReadMessage(nil)
	if !errors.Is(err, errConcurrentRead) {
		t.Errorf("concurrent read: err = %v, want errConcurrentRead", err)
	}
	if !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("err = %v, want it to wrap ErrInvalidArgument", err)
	}

	// The rejection is non-destructive: releasing the reader leaves the
	// connection fully usable.
	c.reader.busy.Store(false)
	go func() { _ = writePeerFrame(peer, true, opText, []byte("ok")) }()
	wantMessage(t, c, nil, MessageText, "ok")
}

// TestWriteCanceledContext checks that a done context fails writer
// acquisition, whether the writer is free or held, without touching the
// connection.
func TestWriteCanceledContext(t *testing.T) {
	c, peer := connPair(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	write := func() error {
		return c.Write(ctx, MessageText, nil, func(*Writer) error {
			t.Error("callback ran with a canceled context")
			return nil
		})
	}
	if err := write(); !errors.Is(err, context.Canceled) {
		t.Errorf("Write with free writer = %v, want context.Canceled", err)
	}
	c.writer.mu <- struct{}{} // hold the writer
	if err := write(); !errors.Is(err, context.Canceled) {
		t.Errorf("Write with held writer = %v, want context.Canceled", err)
	}
	<-c.writer.mu

	done := make(chan struct{})
	go func() { defer close(done); _ = readPeerFrame(t, peer) }()
	if err := c.WriteMessage(context.Background(), MessageText, nil, []byte("ok")); err != nil {
		t.Errorf("WriteMessage after canceled writes = %v, want nil", err)
	}
	<-done
}

func TestReaderWriteTo(t *testing.T) {
	// io.Copy out of a Reader uses Reader.WriteTo. The peer sends a
	// fragmented message; WriteTo must drain every fragment into dst.
	c, peer := connPair(t)

	part1 := bytes.Repeat([]byte("x"), 100)
	part2 := bytes.Repeat([]byte("y"), 100)
	go func() {
		_ = writePeerFrame(peer, false, opBinary, part1)
		_ = writePeerFrame(peer, true, opContinuation, part2)
	}()

	var buf bytes.Buffer
	err := c.Read(nil, func(r *Reader) error {
		n, err := io.Copy(&buf, r) // r implements io.WriterTo
		if err != nil {
			return err
		}
		if n != 200 {
			t.Errorf("io.Copy n = %d, want 200", n)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	want := append(append([]byte{}, part1...), part2...)
	if !bytes.Equal(buf.Bytes(), want) {
		t.Errorf("copied %d bytes, want %d", buf.Len(), len(want))
	}
}

// TestPeerInitiatedClose covers a close frame from the peer, with a payload
// and without (CloseNoStatusReceived): the conn echoes it, the read reports a
// *CloseError, and later reads report the same error. Malformed close
// payloads are in TestPeerProtocolViolation.
func TestPeerInitiatedClose(t *testing.T) {
	cases := []struct {
		name     string
		payload  []byte
		wantCode CloseCode
		wantText string
	}{
		{"WithCodeAndReason", []byte{0x03, 0xe8, 'b', 'y', 'e'}, CloseNormalClosure, "bye"},
		{"Empty", nil, CloseNoStatusReceived, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, peer := connPair(t)
			go func() {
				_ = writePeerFrame(peer, true, opClose, tc.payload)
				if f := readPeerFrame(t, peer); f.opcode != opClose || !bytes.Equal(f.payload, tc.payload) {
					t.Errorf("peer got %+v, want its close echoed", f)
				}
			}()
			_, _, err := c.ReadMessage(nil)
			ce, ok := errors.AsType[*CloseError](err)
			if !ok || ce.Code != tc.wantCode || ce.Text != tc.wantText {
				t.Fatalf("ReadMessage err = %v, want CloseError{%d %q}", err, tc.wantCode, tc.wantText)
			}
			if _, _, err2 := c.ReadMessage(nil); err2 != err {
				t.Errorf("second ReadMessage err = %v, want the same error %v", err2, err)
			}
		})
	}
}

// TestShutdown covers Shutdown through the peer's echo. Arguments that cannot
// be sent are replaced (see TestClosePayload) and the close is still sent.
// Once it is out, a second Shutdown is a no-op and a data write is rejected
// with ErrCloseSent.
func TestShutdown(t *testing.T) {
	c, peer := connPair(t)

	go func() {
		f := readPeerFrame(t, peer)
		// The receive-only code was replaced, and the oversized reason was
		// truncated to the control-frame cap (2-byte code + 123 reason bytes).
		wantClose(t, f, CloseInternalError)
		if len(f.payload) != maxControlPayload {
			t.Errorf("close payload len = %d, want %d", len(f.payload), maxControlPayload)
		}
		_ = writePeerFrame(peer, true, opClose, f.payload)
	}()

	if err := c.Shutdown(CloseAbnormalClosure, strings.Repeat("x", 200)); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := c.Shutdown(CloseNormalClosure, ""); err != nil {
		t.Errorf("second Shutdown: %v, want nil", err)
	}
	err := c.WriteMessage(context.Background(), MessageText, nil, []byte("nope"))
	if !errors.Is(err, ErrCloseSent) {
		t.Errorf("WriteMessage after Shutdown: %v, want ErrCloseSent", err)
	}
	_, _, err = c.ReadMessage(nil)
	wantCloseError(t, err, CloseInternalError)
}

// TestManualCloseResponse covers ManualCloseResponse: the read loop reports the
// peer's close as a *CloseError but does not echo it, leaving the write half
// open so the application can flush a pending message and then respond with
// Shutdown.
func TestManualCloseResponse(t *testing.T) {
	c, peer := connPair(t, withManualCloseResponse())

	done := make(chan struct{})
	go func() {
		defer close(done)
		// Send a close; the conn must not echo it automatically.
		if err := writePeerFrame(peer, true, opClose, []byte{0x03, 0xe8, 'b', 'y', 'e'}); err != nil {
			t.Errorf("peer write close: %v", err)
			return
		}
		// The application flushes a queued data message before responding;
		// an automatic echo would instead arrive here as a close.
		if f := readPeerFrame(t, peer); f.opcode != opText || string(f.payload) != "after close" {
			t.Errorf("peer got %+v, want text %q", f, "after close")
			return
		}
		// The application's Shutdown then sends the close response.
		if f := readPeerFrame(t, peer); f.opcode != opClose {
			t.Errorf("peer got %+v, want close response", f)
		}
	}()

	_, _, err := c.ReadMessage(nil)
	ce, ok := errors.AsType[*CloseError](err)
	if !ok || ce.Code != CloseNormalClosure || ce.Text != "bye" {
		t.Fatalf("ReadMessage err = %v, want CloseError{%d %q}", err, CloseNormalClosure, "bye")
	}

	// No automatic echo means frame.closeSent is clear, so the write half is
	// still open: the application can finish writing. An auto-echo would fail
	// this with ErrCloseSent.
	if err := c.WriteMessage(context.Background(), MessageText, nil, []byte("after close")); err != nil {
		t.Fatalf("WriteMessage after manual close: %v", err)
	}
	// Complete the handshake by echoing the peer's code and reason.
	if err := c.Shutdown(ce.Code, ce.Text); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	<-done
}

// TestClosePayload covers the payload Shutdown and Reader.Abort send. A valid
// code and reason are sent as given. Arguments that cannot be sent are
// replaced, so the peer still gets a close frame: receive-only, reserved, and
// out-of-range codes (full classification in TestValidWireCloseCode) become
// CloseInternalError, and invalid UTF-8 in the reason (RFC 6455 §8.1) becomes
// U+FFFD. CloseNoStatusReceived is sent as an empty payload, dropping any
// reason.
func TestClosePayload(t *testing.T) {
	cases := []struct {
		name       string
		code       CloseCode
		reason     string
		wantCode   CloseCode // CloseNoStatusReceived means an empty payload
		wantReason string
	}{
		{"Valid", CloseGoingAway, "bye", CloseGoingAway, "bye"},
		{"NoStatusReceived", CloseNoStatusReceived, "", CloseNoStatusReceived, ""},
		{"NoStatusReceivedReason", CloseNoStatusReceived, "bye", CloseNoStatusReceived, ""},
		{"AbnormalClosure", CloseAbnormalClosure, "", CloseInternalError, ""},
		{"BelowRange", 999, "", CloseInternalError, ""},
		{"ReservedRange", 1016, "", CloseInternalError, ""},
		{"PrivateBelowRange", 2999, "", CloseInternalError, ""},
		{"AboveRange", 5000, "", CloseInternalError, ""},
		{"InvalidReasonUTF8", CloseNormalClosure, "a\xff\xfeb", CloseNormalClosure, "a\uFFFDb"},
		{"Both", 5000, "\xff", CloseInternalError, "\uFFFD"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var want []byte
			if tc.wantCode != CloseNoStatusReceived {
				want = buildClosePayload(tc.wantCode, tc.wantReason)
			}
			if got := closePayload(tc.code, tc.reason); !bytes.Equal(got, want) {
				t.Errorf("closePayload(%d, %q) = %q, want %q", tc.code, tc.reason, got, want)
			}
		})
	}
}

func TestIdleTriggersPingAndPongResets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, peer := connPair(t)
		opts := &ReadOptions{KeepaliveInterval: 40 * time.Millisecond, KeepaliveTimeout: 500 * time.Millisecond}

		done := make(chan struct{})
		go func() {
			defer close(done)
			// Expect a keepalive ping after KeepaliveInterval of silence.
			f := readPeerFrame(t, peer)
			if f.opcode != opPing {
				t.Errorf("expected ping, got %+v", f)
				return
			}
			// Pong it back. A control frame resets the cadence.
			_ = writePeerFrame(peer, true, opPong, f.payload)
			// Then send data so the read returns.
			_ = writePeerFrame(peer, true, opText, []byte("hi"))
		}()

		wantMessage(t, c, opts, MessageText, "hi")
		<-done
	})
}

func TestSoftKeepaliveNoPongRequired(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, peer := connPair(t)
		opts := &ReadOptions{KeepaliveInterval: 40 * time.Millisecond} // KeepaliveTimeout 0 → soft
		go func() {
			// The conn pings on cadence; we never pong, and soft keepalive must
			// not tear the connection down. After a few pings, send data.
			for i := range 3 {
				if f := readPeerFrame(t, peer); f.opcode != opPing {
					t.Errorf("frame %d opcode = %d, want ping", i, f.opcode)
					return
				}
			}
			_ = writePeerFrame(peer, true, opText, []byte("ok"))
		}()
		wantMessage(t, c, opts, MessageText, "ok")
	})
}

// TestSoftKeepaliveMissedSendNotFatal verifies that when a soft-keepalive ping
// cannot be placed on the wire in time (here a blocked application write holds
// the frame lock for the whole interval) the connection is not torn down: the
// ping is skipped and the connection stays usable.
func TestSoftKeepaliveMissedSendNotFatal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, peer := connPair(t)
		opts := &ReadOptions{KeepaliveInterval: 40 * time.Millisecond} // soft: no KeepaliveTimeout

		// net.Pipe is unbuffered and the peer does not read, so this WriteMessage
		// parks inside rwc.Write holding the frame lock; every keepalive ping that
		// fires while it is parked will fail to acquire the lock and time out.
		writeDone := goWrite(c, nil, "blocked")
		synctest.Wait() // let the write reach rwc.Write holding the lock

		go func() {
			// Several intervals pass with the lock held, so the soft ping send
			// repeatedly times out. A fatal send timeout would tear the connection
			// down here; soft keepalive must survive. Then prove it is still usable
			// by sending data, and drain the held write so its goroutine finishes.
			time.Sleep(200 * time.Millisecond)
			_ = writePeerFrame(peer, true, opText, []byte("ok"))
			drainPeer(peer)
		}()

		wantMessage(t, c, opts, MessageText, "ok")
		if err := <-writeDone; err != nil {
			t.Errorf("WriteMessage: %v", err)
		}
	})
}

// TestSoftKeepaliveStuckPingFatal verifies that a soft-keepalive ping blocked in
// its own transport write ends the connection. Unlike a ping that never gets the
// frame lock, it holds the lock and would block every later write.
func TestSoftKeepaliveStuckPingFatal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := connPair(t) // the peer never reads
		const interval = 100 * time.Millisecond
		readDone := goRead(c, &ReadOptions{KeepaliveInterval: interval})
		// The ping starts after one interval and may block for another.
		time.Sleep(3 * interval)
		synctest.Wait()
		select {
		case err := <-readDone:
			if !errors.Is(err, ErrTimeout) {
				t.Errorf("ReadMessage = %v, want ErrTimeout", err)
			}
		default:
			t.Error("read still blocked behind a stuck soft-keepalive ping")
			c.Close()
			<-readDone
		}
	})
}

// TestHardKeepaliveStuckPingFatal verifies that KeepaliveTimeout bounds a ping
// blocked in its own transport write even after the read completes: it holds
// the frame lock and would block every later write.
func TestHardKeepaliveStuckPingFatal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, peer := connPair(t)
		readDone := goRead(c, &ReadOptions{KeepaliveInterval: 100 * time.Millisecond, KeepaliveTimeout: 100 * time.Millisecond})
		time.Sleep(150 * time.Millisecond)
		if err := writePeerFrame(peer, true, opText, []byte("inbound")); err != nil {
			t.Fatal(err)
		}
		if err := <-readDone; err != nil {
			t.Fatal(err)
		}
		if err := c.loadTerminalErr(); err != nil {
			t.Fatalf("teardown before KeepaliveTimeout: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
		if err := c.loadTerminalErr(); !errors.Is(err, ErrTimeout) {
			t.Errorf("terminal error = %v, want ErrTimeout", err)
		}
	})
}

// TestPendingKeepalivePingAfterRead verifies that a ping waiting behind a data
// frame when its read completes does not end the connection, and is sent once
// the frame is.
func TestPendingKeepalivePingAfterRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, peer := connPair(t)
		writeDone := goWrite(c, nil, "outbound")
		readDone := goRead(c, &ReadOptions{KeepaliveInterval: 100 * time.Millisecond, KeepaliveTimeout: 100 * time.Millisecond})
		// The ping starts waiting at 100 ms. Inbound data completes the read
		// before the keepalive deadline at 200 ms.
		time.Sleep(150 * time.Millisecond)
		if err := writePeerFrame(peer, true, opText, []byte("inbound")); err != nil {
			t.Fatal(err)
		}
		if err := <-readDone; err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if err := c.loadTerminalErr(); err != nil {
			t.Fatalf("successful read followed by teardown: %v", err)
		}
		for _, want := range []int{opText, opPing} {
			if f := readPeerFrame(t, peer); f.opcode != want {
				t.Fatalf("frame opcode = %d, want %d", f.opcode, want)
			}
		}
		if err := <-writeDone; err != nil {
			t.Errorf("WriteMessage: %v", err)
		}
		time.Sleep(time.Second)
		if err := c.loadTerminalErr(); err != nil {
			t.Errorf("late ping followed by teardown: %v", err)
		}
	})
}

func TestPendingKeepalivePingAfterControl(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, peer := connPair(t)
		writeDone := goWrite(c, nil, "outbound")
		readDone := goRead(c, &ReadOptions{KeepaliveInterval: 100 * time.Millisecond, KeepaliveTimeout: 100 * time.Millisecond})
		synctest.Wait()
		time.Sleep(150 * time.Millisecond)
		if err := writePeerFrame(peer, true, opPong, nil); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		// The pong resets keepalive, so the old ping's response deadline at
		// 200 ms no longer applies. The next interval ends at 250 ms.
		time.Sleep(75 * time.Millisecond)
		if err := c.loadTerminalErr(); err != nil {
			t.Errorf("pong followed by premature teardown: %v", err)
		}
		c.Close()
		<-readDone
		<-writeDone
	})
}

// TestKeepalivePingsDoNotAccumulate verifies that several intervals spent behind
// one blocked data frame leave a single pending ping.
func TestKeepalivePingsDoNotAccumulate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, peer := connPair(t)
		const interval = 100 * time.Millisecond
		writeDone := goWrite(c, nil, "outbound")
		readDone := goRead(c, &ReadOptions{KeepaliveInterval: interval})
		time.Sleep(5*interval + interval/2)
		start := time.Now()
		for i, want := range []struct {
			opcode int
			after  time.Duration
		}{{opText, 0}, {opPing, 0}, {opPing, interval / 2}} {
			f := readPeerFrame(t, peer)
			if after := time.Since(start); f.opcode != want.opcode || after != want.after {
				t.Errorf("frame %d: opcode %d after %v, want %d after %v", i, f.opcode, after, want.opcode, want.after)
			}
		}
		c.Close()
		<-readDone
		<-writeDone
	})
}

func TestStalledReadTimesOut(t *testing.T) {
	// A peer that goes silent, at once or after the start of a frame, must time out,
	// whichever bound the reader set: a wait cap while the message has not yet
	// begun, or a body deadline once the body is awaited. (0x82 = binary
	// FIN; the trailing 0x64 declares a 100-byte payload that never arrives.)
	// Partial control frames park the read goroutine in handleControlFrame's
	// payload read instead, under the same watchdog: a truncated frame never
	// reaches noteControl, so it cannot refresh liveness.
	cases := []struct {
		name   string
		header []byte // bytes the peer sends before stalling
		opts   *ReadOptions
	}{
		// The peer reads the keepalive ping but never answers it.
		{"KeepaliveTimeout (nothing sent)", nil, &ReadOptions{KeepaliveInterval: 30 * time.Millisecond, KeepaliveTimeout: 60 * time.Millisecond}},
		{"IdleTimeout while waiting (partial header)", []byte{0x82}, &ReadOptions{IdleTimeout: 40 * time.Millisecond}},
		{"MessageTimeout on the body (full header)", []byte{0x82, 0x64}, &ReadOptions{MessageTimeout: 40 * time.Millisecond}},
		// Ping (0x89) declaring 5 payload bytes, only 2 arrive.
		{"IdleTimeout while waiting (partial control payload)", []byte{0x89, 0x05, 'h', 'i'}, &ReadOptions{IdleTimeout: 40 * time.Millisecond}},
		// Pong (0x8A) declaring 5 payload bytes, only 2 arrive: the truncated
		// pong must not satisfy the pong wait for the keepalive ping.
		{"KeepaliveTimeout (partial pong payload)", []byte{0x8A, 0x05, 'h', 'i'}, &ReadOptions{KeepaliveInterval: 30 * time.Millisecond, KeepaliveTimeout: 60 * time.Millisecond}},
		// A complete non-FIN binary fragment ("hi"), then a ping declaring 5
		// payload bytes of which 1 arrives: the body deadline covers a stall
		// inside an interleaved control frame.
		{"MessageTimeout with partial control frame mid-body", []byte{0x02, 0x02, 'h', 'i', 0x89, 0x05, 'x'}, &ReadOptions{MessageTimeout: 40 * time.Millisecond}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, peer := connPair(t)
				defer peer.Close()
				go func() {
					if len(tc.header) > 0 {
						_, _ = peer.Write(tc.header)
					}
					drainPeer(peer)
				}()
				if _, _, err := c.ReadMessage(tc.opts); !errors.Is(err, ErrTimeout) {
					t.Errorf("ReadMessage = %v, want ErrTimeout", err)
				}
			})
		})
	}
}

func TestSetReadDeadlineBoundsBody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, peer := connPair(t)
		defer peer.Close()
		go func() {
			_, _ = peer.Write([]byte{0x82, 0x64}) // binary FIN, 100 bytes; no payload follows
			drainPeer(peer)
		}()
		err := c.Read(&ReadOptions{}, func(r *Reader) error {
			if e := r.SetReadDeadline(time.Now().Add(40 * time.Millisecond)); e != nil {
				return e
			}
			_, e := io.ReadAll(r)
			return e
		})
		if !errors.Is(err, ErrTimeout) {
			t.Errorf("Read = %v, want ErrTimeout", err)
		}
	})
}

// TestBodyBoundStopsAtBodyEnd checks that MessageTimeout and SetReadDeadline
// bound receiving the body, not the callback's own work: once the whole body
// has arrived, whether or not the application has read it, the bound no
// longer fires.
func TestBodyBoundStopsAtBodyEnd(t *testing.T) {
	const bound = 50 * time.Millisecond
	for _, tc := range []struct {
		name    string
		payload string
		consume bool
	}{
		{"empty", "", true},
		// Longer than the read buffer, so the body is still arriving when
		// the callback starts.
		{"consumed", strings.Repeat("x", 1000), true},
		{"buffered unread", "complete", false},
	} {
		for _, useDeadline := range []bool{false, true} {
			name, opts := tc.name+"/MessageTimeout", &ReadOptions{MessageTimeout: bound}
			if useDeadline {
				name, opts = tc.name+"/SetReadDeadline", nil
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					wire := frameBytes([]peerFrame{{true, opText, []byte(tc.payload)}})
					c := newTestConn(t, &fakeRWC{r: bytes.NewReader(wire)})

					err := c.Read(opts, func(r *Reader) error {
						if tc.consume {
							if _, err := io.ReadAll(r); err != nil {
								return err
							}
						}
						if useDeadline {
							if err := r.SetReadDeadline(time.Now().Add(bound)); err != nil {
								return err
							}
						}
						time.Sleep(2 * bound)
						return nil
					})
					if err != nil {
						t.Fatalf("Read: %v", err)
					}
					if err := c.loadTerminalErr(); err != nil {
						t.Fatalf("terminal error after complete body = %v", err)
					}
				})
			})
		}
	}
}

// TestSetWriteDeadlineExtendsBody covers SetWriteDeadline's supported use:
// extending the deadline forward mid-message so a transmission that would
// miss the seeded MessageTimeout completes.
func TestSetWriteDeadlineExtendsBody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, peer := connPair(t)
		defer peer.Close() // unblocks a drain still parked in Read before synctest waits
		// Drain the frame (1000-byte payload, 8-byte header) slowly: it takes
		// about a second to transmit, far past the 250 ms seeded deadline.
		go func() {
			buf := make([]byte, 100)
			for got := 0; got < 1008; {
				time.Sleep(100 * time.Millisecond)
				n, err := peer.Read(buf)
				got += n
				if err != nil {
					return
				}
			}
		}()

		err := c.Write(context.Background(), MessageBinary,
			&WriteOptions{MessageTimeout: 250 * time.Millisecond}, func(w *Writer) error {
				if err := w.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
					return err
				}
				_, err := w.Write(make([]byte, 1000))
				return err
			})
		if err != nil {
			t.Fatalf("Write: %v", err)
		}
	})
}

func TestCloseIdempotentAndSticky(t *testing.T) {
	c, peer := connPair(t)
	go drainPeer(peer)
	if err := c.Close(); err != nil {
		t.Errorf("first Close: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
	// A read after a local Close must report ErrClosed specifically,
	// the documented signal for telling a deliberate local close apart
	// from a peer or transport failure.
	if _, _, err := c.ReadMessage(nil); !errors.Is(err, ErrClosed) {
		t.Errorf("ReadMessage after Close = %v, want ErrClosed", err)
	}
}

// TestDiscardMessages covers the documented contract: data messages are
// discarded, control frames are still handled, and the first read error is
// returned after the connection is closed.
func TestDiscardMessages(t *testing.T) {
	t.Run("PeerClose", func(t *testing.T) {
		c, peer := connPair(t)
		go func() {
			_ = writePeerFrame(peer, true, opText, []byte("one"))
			_ = writePeerFrame(peer, false, opBinary, []byte("two"))
			_ = writePeerFrame(peer, true, opContinuation, []byte("three"))
			_ = writePeerFrame(peer, true, opPing, []byte("p"))
			if f := readPeerFrame(t, peer); f.opcode != opPong || string(f.payload) != "p" {
				t.Errorf("expected pong %q, got %+v", "p", f)
			}
			_ = writePeerFrame(peer, true, opClose, []byte{0x03, 0xe8}) // code 1000
			if f := readPeerFrame(t, peer); f.opcode != opClose {
				t.Errorf("expected close reply, got %+v", f)
			}
		}()
		wantCloseError(t, DiscardMessages(c, nil), CloseNormalClosure)
		// The transport is closed, so the peer reads EOF.
		_ = peer.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := peer.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
			t.Errorf("peer read after DiscardMessages = %v, want io.EOF", err)
		}
	})

	t.Run("InvalidOptions", func(t *testing.T) {
		c, peer := connPair(t)
		go drainPeer(peer)
		err := DiscardMessages(c, &ReadOptions{IdleTimeout: -1})
		if !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("DiscardMessages = %v, want ErrInvalidArgument", err)
		}
		// Unlike Read, DiscardMessages closes the connection on every return.
		if _, _, err := c.ReadMessage(nil); !errors.Is(err, ErrClosed) {
			t.Errorf("ReadMessage after DiscardMessages = %v, want ErrClosed", err)
		}
	})
}

func TestReaderDrainsOnClose(t *testing.T) {
	c, peer := connPair(t)

	first := []byte("first message — partially consumed by user")
	second := []byte("second message")

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = writePeerFrame(peer, true, opText, first)
		_ = writePeerFrame(peer, true, opText, second)
	}()

	// Consume only the first 5 bytes of the first message, then return.
	// Conn.Read defers r.Close, which must drain the remaining bytes so
	// the next ReadMessage starts on a clean frame boundary.
	if err := c.Read(nil, func(r *Reader) error {
		buf := make([]byte, 5)
		_, err := io.ReadFull(r, buf)
		return err
	}); err != nil {
		t.Fatalf("first Read: %v", err)
	}

	wantMessage(t, c, nil, MessageText, string(second))
	<-done
}

// TestWriteCallbackError covers fn returning an error. If nothing has been
// sent, whether or not fn wrote to the buffer, the message is dropped and the
// connection stays usable. If a frame is on the wire, the message cannot be
// completed, so Write starts a closing handshake with CloseInternalError.
func TestWriteCallbackError(t *testing.T) {
	sentinel := errors.New("user gave up")
	cases := []struct {
		name  string
		write int // bytes fn writes before it fails
		sent  bool
	}{
		{"BeforeAnyWrite", 0, false},
		{"BufferedWrite", 10, false},
		{"AfterFrameOnWire", 200, true}, // more than the buffer holds
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, peer := connPair(t, withBufSize(minWriteBufferSize))
			wantFrames := 1 // the next message
			if tc.sent {
				wantFrames = 2 // the partial message and a close
			}
			frames := make(chan peerFrame, wantFrames)
			go func() {
				for range wantFrames {
					frames <- readPeerFrame(t, peer)
				}
			}()

			err := c.Write(context.Background(), MessageBinary, nil, func(w *Writer) error {
				if _, err := w.Write(bytes.Repeat([]byte("x"), tc.write)); err != nil {
					return err
				}
				return sentinel
			})
			if !tc.sent {
				wantCallbackError(t, err, sentinel)
			} else if err != sentinel {
				t.Errorf("Write = %v, want unwrapped sentinel", err)
			}

			next := c.WriteMessage(context.Background(), MessageText, nil, []byte("next"))
			if !tc.sent {
				if next != nil {
					t.Fatalf("WriteMessage after the dropped message: %v", next)
				}
				if f := <-frames; f.opcode != opText || !f.fin || string(f.payload) != "next" {
					t.Errorf("peer received %+v, want only the next message", f)
				}
				return
			}
			if !errors.Is(next, ErrCloseSent) {
				t.Errorf("WriteMessage after a partial message = %v, want ErrCloseSent", next)
			}
			if f := <-frames; f.opcode != opBinary || f.fin {
				t.Errorf("first frame = %+v, want an unfinished binary frame", f)
			}
			wantClose(t, <-frames, CloseInternalError)
		})
	}
}

// unreadableSource fails the test if it is read.
type unreadableSource struct{ t *testing.T }

func (s unreadableSource) Read([]byte) (int, error) {
	s.t.Error("source was read")
	return 0, io.EOF
}

// TestWriteErrorAfterFinal covers a callback that fails after the final frame is
// sent. The peer has the complete message, so the connection stays usable,
// unless the callback tried to add data to the finished message.
func TestWriteErrorAfterFinal(t *testing.T) {
	sentinel := errors.New("later step failed")
	cases := []struct {
		name       string
		after      func(w *Writer) error // runs after the final frame is sent
		want       error
		wantClosed bool
	}{
		{"Error", func(*Writer) error { return sentinel }, sentinel, false},
		{"EmptyWrites", func(w *Writer) error {
			w.Write(nil)
			w.WriteString("")
			return nil
		}, nil, false},
		{"Write", func(w *Writer) error {
			_, err := w.Write([]byte("more"))
			return err
		}, errWriterScope, true},
		{"WriteIgnored", func(w *Writer) error {
			w.Write([]byte("more"))
			return nil
		}, errWriterScope, true},
		{"WriteStringIgnored", func(w *Writer) error {
			w.WriteString("more")
			return nil
		}, errWriterScope, true},
		{"ReadFromIgnored", func(w *Writer) error {
			w.ReadFrom(strings.NewReader("more"))
			return nil
		}, errWriterScope, true},
		{"ReadFromDoesNotReadSource", func(w *Writer) error {
			// Reading the source could block or lose the caller's data.
			w.ReadFrom(unreadableSource{t})
			return nil
		}, errWriterScope, true},
		{"WriteThenError", func(w *Writer) error {
			w.Write([]byte("more"))
			return sentinel
		}, sentinel, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var wire bytes.Buffer
			c := newTestConn(t, &fakeRWC{w: &wire})
			err := c.Write(t.Context(), MessageText, nil, func(w *Writer) error {
				w.Final()
				if _, err := w.WriteString("done"); err != nil {
					return err
				}
				return tc.after(w)
			})
			if tc.want != nil && !tc.wantClosed {
				wantCallbackError(t, err, tc.want)
			} else if err != tc.want {
				t.Errorf("Write = %v, want unwrapped %v", err, tc.want)
			}
			if f := readPeerFrame(t, &wire); !f.fin || string(f.payload) != "done" {
				t.Errorf("first frame = %+v, want the complete message", f)
			}

			next := c.WriteMessage(t.Context(), MessageText, nil, []byte("next"))
			f := readPeerFrame(t, &wire)
			if tc.wantClosed {
				wantClose(t, f, CloseInternalError)
				if !errors.Is(next, ErrCloseSent) {
					t.Errorf("next write = %v, want ErrCloseSent", next)
				}
			} else if next != nil || string(f.payload) != "next" {
				t.Errorf("next write = %v, frame %+v; want the next message", next, f)
			}
		})
	}
}

// TestWriteCallbackErrorAfterEnd checks that a callback error is not reported as
// recoverable once the connection cannot be written, even if nothing was sent.
func TestWriteCallbackErrorAfterEnd(t *testing.T) {
	sentinel := errors.New("user gave up")
	for name, end := range map[string]func(*Conn){
		"Shutdown": func(c *Conn) { c.Shutdown(CloseNormalClosure, "") },
		"Close":    func(c *Conn) { c.Close() },
	} {
		t.Run(name, func(t *testing.T) {
			c := newTestConn(t, &fakeRWC{})
			err := c.Write(t.Context(), MessageText, nil, func(*Writer) error {
				end(c)
				return sentinel
			})
			if err != sentinel {
				t.Errorf("Write = %v, want unwrapped sentinel", err)
			}
			if _, ok := c.WriteMessage(t.Context(), MessageText, nil, []byte("x")).(*CallbackError); ok {
				t.Error("WriteMessage returned a *CallbackError")
			}
		})
	}
}

// TestReadCallbackError checks that Read wraps a callback error only if the
// connection can still be read.
func TestReadCallbackError(t *testing.T) {
	sentinel := errors.New("bad message")
	fail := func(*Reader) error { return sentinel }
	full := appendFrame(nil, false, true, opText, []byte("first"))
	partial := full[:len(full)-2]
	badUTF8 := appendFrame(nil, false, true, opText, []byte("\xff"))
	cases := []struct {
		name   string
		first  []byte
		fn     func(c *Conn, r *Reader) error
		usable bool
	}{
		{"Unread", full, func(_ *Conn, r *Reader) error { return fail(r) }, true},
		{"FullyRead", full, func(_ *Conn, r *Reader) error {
			io.ReadAll(r)
			return sentinel
		}, true},
		{"ReadFailed", partial, func(_ *Conn, r *Reader) error {
			if _, err := io.ReadAll(r); err == nil {
				t.Error("read of a truncated message succeeded")
			}
			return sentinel
		}, false},
		{"DrainFailed", partial, func(_ *Conn, r *Reader) error { return fail(r) }, false},
		{"DrainInvalidUTF8", badUTF8, func(_ *Conn, r *Reader) error { return fail(r) }, false},
		{"Abort", full, func(_ *Conn, r *Reader) error {
			r.Abort(ClosePolicyViolation, "")
			return sentinel
		}, false},
		{"AbortAfterFullyRead", full, func(_ *Conn, r *Reader) error {
			io.ReadAll(r)
			r.Abort(ClosePolicyViolation, "")
			return sentinel
		}, false},
		{"Close", full, func(c *Conn, _ *Reader) error {
			c.Close()
			return sentinel
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := bytes.NewBuffer(bytes.Clone(tc.first))
			if tc.usable {
				in.Write(appendFrame(nil, false, true, opText, []byte("second")))
			}
			c := newTestConn(t, &fakeRWC{r: in})
			err := c.Read(nil, func(r *Reader) error { return tc.fn(c, r) })
			if tc.usable {
				wantCallbackError(t, err, sentinel)
				wantMessage(t, c, nil, MessageText, "second")
			} else if err != sentinel {
				t.Errorf("Read = %#v, want unwrapped sentinel", err)
			}
		})
	}
}

func TestFailedStreamHoldsWriterUntilShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, peer := connPair(t, withBufSize(minWriteBufferSize))
		boom := errors.New("source failed")
		fail := make(chan struct{})
		firstDone := make(chan error, 1)
		go func() {
			firstDone <- c.Write(context.Background(), MessageBinary, nil, func(w *Writer) error {
				if _, err := w.Write(make([]byte, 100)); err != nil {
					return err
				}
				<-fail
				return boom
			})
		}()
		if f := readPeerFrame(t, peer); f.opcode != opBinary || f.fin {
			t.Fatalf("first frame = %+v, want unfinished binary message", f)
		}

		// A control write holds the frame lock so the failing writer cannot
		// commit its close frame yet.
		pingDone := make(chan error, 1)
		go func() { pingDone <- c.writeControlFrame(opPing, nil, time.Time{}) }()
		synctest.Wait()
		close(fail)
		synctest.Wait()

		entered := make(chan struct{})
		nextDone := make(chan error, 1)
		go func() {
			nextDone <- c.Write(context.Background(), MessageText, nil, func(w *Writer) error {
				close(entered)
				_, err := w.WriteString("next")
				return err
			})
		}()
		synctest.Wait()
		select {
		case <-entered:
			t.Error("next writer entered before the failed stream started shutdown")
		default:
		}

		if f := readPeerFrame(t, peer); f.opcode != opPing {
			t.Errorf("control frame opcode = %d, want ping", f.opcode)
		}
		if err := <-pingDone; err != nil {
			t.Fatal(err)
		}
		wantClose(t, readPeerFrame(t, peer), CloseInternalError)
		if err := <-firstDone; err != boom {
			t.Errorf("failed stream returned %v, want source error", err)
		}
		if err := <-nextDone; !errors.Is(err, ErrCloseSent) {
			t.Errorf("next write = %v, want ErrCloseSent", err)
		}
	})
}

// closeTrackingRwc wraps an io.ReadWriteCloser and records whether
// Close was invoked, for tests that need to confirm the conn tore down
// the underlying transport.
type closeTrackingRwc struct {
	io.ReadWriteCloser
	closed atomic.Bool
}

func (c *closeTrackingRwc) Close() error {
	c.closed.Store(true)
	return c.ReadWriteCloser.Close()
}

func TestConnCloseInvokesRWCClose(t *testing.T) {
	// Conn.Close must call rwc.Close so the application's single
	// Close releases the transport. (terminateRead only marks the read
	// half; closing the transport always goes through terminateConn,
	// here via Conn.Close.)
	a, b := net.Pipe()
	wrapped := &closeTrackingRwc{ReadWriteCloser: a}
	c := newTestConn(t, wrapped)
	t.Cleanup(func() { _ = b.Close() })

	if err := c.Close(); err != nil {
		t.Fatalf("Conn.Close: %v", err)
	}
	if !wrapped.closed.Load() {
		t.Error("rwc.Close was not invoked by Conn.Close")
	}
}

func TestReadEOFLeavesWriteSideOpen(t *testing.T) {
	// A peer that half-closes its write side (io.EOF on the transport without
	// a close frame) ends only our read side, which reports
	// CloseAbnormalClosure on every read. The write side stays usable so the
	// application can finish sending before it calls Close.
	var wire bytes.Buffer
	c := newTestConn(t, &fakeRWC{w: &wire})

	_, _, err := c.ReadMessage(nil)
	wantCloseError(t, err, CloseAbnormalClosure)

	if err := c.WriteMessage(context.Background(), MessageText, nil, []byte("hello after EOF")); err != nil {
		t.Fatalf("WriteMessage after read EOF: %v", err)
	}
	if wire.Len() == 0 {
		t.Error("no bytes written after read EOF; want a text frame on the wire")
	}

	_, _, err = c.ReadMessage(nil)
	wantCloseError(t, err, CloseAbnormalClosure)
}

func TestReadLastBytesWithEOF(t *testing.T) {
	// A transport may return the last bytes together with io.EOF. If they
	// complete the message, it is delivered, and the next read reports the EOF.
	// The payload is larger than the read buffer, so that Reader.Read gets both
	// from the transport.
	payload := strings.Repeat("x", 1000)
	wire := appendFrame(nil, false, true, opText, []byte(payload))
	c := newTestConn(t, &fakeRWC{r: iotest.DataErrReader(bytes.NewReader(wire))})
	wantMessage(t, c, nil, MessageText, payload)
	_, _, err := c.ReadMessage(nil)
	wantCloseError(t, err, CloseAbnormalClosure)
}

func TestReadEOFKinds(t *testing.T) {
	// EOF placement decides the read error: at a frame boundary it is a
	// CloseError with CloseAbnormalClosure (the peer vanished without a
	// close frame); inside a frame (header or payload cut short) it is
	// io.ErrUnexpectedEOF. Within a fragmented message, either way the
	// partial message is never reported as complete, by ReadMessage or by
	// the streaming Reader.
	textFrame := []byte{0x81, 0x05, 'h', 'e', 'l', 'l', 'o'} // unmasked Text "hello", fin
	firstFragment := []byte{0x01, 0x03, 'h', 'e', 'l'}       // unmasked Text "hel", no fin
	cases := []struct {
		name  string
		wire  []byte
		first bool // a whole message precedes the EOF
		mid   bool // the EOF is inside a frame
	}{
		{"boundary after message", textFrame, true, false},
		{"truncated header", []byte{0x81}, false, true},
		{"truncated payload", []byte{0x81, 0x05, 'h', 'e'}, false, true},
		{"between fragments", firstFragment, false, false},
		{"truncated continuation header", append(slices.Clip(firstFragment), 0x80), false, true},
		{"truncated continuation payload", append(slices.Clip(firstFragment), 0x80, 0x02, 'l'), false, true},
	}
	reads := []struct {
		name string
		read func(c *Conn) error
	}{
		{"ReadMessage", func(c *Conn) error {
			_, _, err := c.ReadMessage(nil)
			return err
		}},
		{"Read", func(c *Conn) error {
			return c.Read(nil, func(r *Reader) error {
				_, err := io.ReadAll(r)
				return err
			})
		}},
	}
	for _, tc := range cases {
		for _, rd := range reads {
			t.Run(tc.name+"/"+rd.name, func(t *testing.T) {
				c := newTestConn(t, &fakeRWC{r: bytes.NewReader(tc.wire)})
				if tc.first {
					if err := rd.read(c); err != nil {
						t.Fatalf("read before EOF: %v", err)
					}
				}
				err := rd.read(c)
				if !tc.mid {
					wantCloseError(t, err, CloseAbnormalClosure)
				} else if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Errorf("read err = %v, want %v", err, io.ErrUnexpectedEOF)
				}
			})
		}
	}
}

func TestZeroMaxMessageSizeUnlimited(t *testing.T) {
	// maxMsg == 0 imposes no limit beyond the protocol's: a message
	// larger than the former 1 MiB default reads in full.
	payload := bytes.Repeat([]byte("x"), 1<<20+1)
	wire := frameBytes([]peerFrame{{true, opBinary, payload}})
	c := newTestConn(t, &fakeRWC{r: bytes.NewReader(wire)}, withMaxMsg(0))
	msg, _, err := c.ReadMessage(nil)
	if err != nil {
		t.Fatalf("ReadMessage: %v", err)
	}
	if len(msg) != len(payload) {
		t.Errorf("ReadMessage len = %d, want %d", len(msg), len(payload))
	}
}

func TestReadMessageAllocation(t *testing.T) {
	// ReadMessage takes the size of its buffer from the frame header, so a
	// single-frame message of up to maxExactAlloc bytes comes back with no
	// spare capacity. A larger one is still read in full.
	for _, size := range []int{0, 1, 3000, maxExactAlloc, maxExactAlloc + 1} {
		payload := bytes.Repeat([]byte("x"), size)
		c := newTestConn(t, &fakeRWC{r: bytes.NewReader(frameBytes([]peerFrame{{true, opBinary, payload}}))})
		msg, _, err := c.ReadMessage(nil)
		if err != nil || msg == nil || !bytes.Equal(msg, payload) {
			t.Fatalf("ReadMessage = %d bytes, %v; want the %d-byte payload", len(msg), err, size)
		}
		if size <= maxExactAlloc && cap(msg) != size {
			t.Errorf("cap = %d, want %d", cap(msg), size)
		}
	}

	// A large declared length is not trusted: a header for 1 GiB followed by a few bytes must not make
	// ReadMessage allocate the gigabyte.
	var hdr [maxHeaderLen]byte
	n := buildHeader(hdr[:], true, opBinary, true, 1<<30, [4]byte{})
	wire := append(hdr[:n:n], make([]byte, 1000)...)
	c := newTestConn(t, &fakeRWC{r: bytes.NewReader(wire)}, withMaxMsg(0))
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, _, err := c.ReadMessage(nil)
	runtime.ReadMemStats(&after)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("ReadMessage err = %v, want %v", err, io.ErrUnexpectedEOF)
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > 16<<20 {
		t.Errorf("ReadMessage allocated %d bytes for a 1000-byte partial payload", got)
	}
}

// errReadWriteRwc fails Read with readErr and Write with writeErr on
// every call; Close is a no-op. The distinct errors make it identifiable
// which half's reason a caller ends up reporting.
type errReadWriteRwc struct {
	readErr  error
	writeErr error
}

func (e *errReadWriteRwc) Read(p []byte) (int, error)  { return 0, e.readErr }
func (e *errReadWriteRwc) Write(p []byte) (int, error) { return 0, e.writeErr }
func (e *errReadWriteRwc) Close() error                { return nil }

func TestWriteFailureClosesConnAndReadReportsReason(t *testing.T) {
	// Once a frame write is attempted and fails, writeFrame tears the whole
	// connection down with that reason (closing the transport and terminating
	// both halves), so a parked or subsequent read reports why the connection
	// closed rather than its own transport error. writeControlFrame is the
	// simplest way to trigger a bare write attempt failure.
	readErr := errors.New("synthetic read failure")
	writeErr := errors.New("synthetic write failure")
	rwc := &errReadWriteRwc{readErr: readErr, writeErr: writeErr}
	c := newTestConn(t, rwc)

	if err := c.writeControlFrame(opPing, nil, c.frame.controlDeadline()); !errors.Is(err, writeErr) {
		t.Errorf("writeControlFrame err = %v, want %v", err, writeErr)
	}
	if _, _, err := c.ReadMessage(nil); !errors.Is(err, writeErr) {
		t.Errorf("ReadMessage err = %v, want %v (read reports the write failure that closed the connection)", err, writeErr)
	}
}

func TestWriteTransportFailureWithinMessage(t *testing.T) {
	// The transport fails while a full buffer is sent to make room for more
	// data. The operation reports it, and so does Conn.Write, even if the
	// callback ignores it: never as a CallbackError, which would claim that the
	// connection is usable.
	half := bytes.Repeat([]byte("x"), 40) // the 64-byte buffer holds one, not two
	cases := []struct {
		name  string
		write func(w *Writer) error
	}{
		{"Write", func(w *Writer) error {
			if _, err := w.Write(half); err != nil {
				t.Errorf("buffered Write = %v", err)
			}
			_, err := w.Write(half)
			return err
		}},
		{"ReadFrom", func(w *Writer) error {
			_, err := w.ReadFrom(bytes.NewReader(slices.Concat(half, half)))
			return err
		}},
	}
	for _, tc := range cases {
		for _, ignore := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/ignore=%v", tc.name, ignore), func(t *testing.T) {
				c := newTestConn(t, &fakeRWC{
					r: iotest.ErrReader(net.ErrClosed), // read only after the failure closes the connection
					w: &limitedWriter{w: new(bytes.Buffer), n: 9},
				}, withBufSize(64))
				err := c.Write(context.Background(), MessageBinary, nil, func(w *Writer) error {
					err := tc.write(w)
					if !errors.Is(err, errTransport) {
						t.Errorf("%s = %v, want %v", tc.name, err, errTransport)
					}
					if ignore {
						return nil
					}
					return err
				})
				if _, ok := err.(*CallbackError); ok || !errors.Is(err, errTransport) {
					t.Errorf("Conn.Write = %#v, want %v and not a CallbackError", err, errTransport)
				}
				if _, _, err := c.ReadMessage(nil); !errors.Is(err, errTransport) {
					t.Errorf("ReadMessage = %v, want %v", err, errTransport)
				}
			})
		}
	}
}

// TestRetainedHandlesRejected verifies the documented scope promise: once
// the Read/Write callback returns, every method on a retained Reader or
// Writer fails with ErrInvalidArgument, and the connection itself is
// untouched — it can never reach a later message.
func TestRetainedHandlesRejected(t *testing.T) {
	c, peer := connPair(t)
	go drainPeer(peer)

	go func() { _ = writePeerFrame(peer, true, opText, []byte("hi")) }()
	var r *Reader
	if err := c.Read(nil, func(rr *Reader) error { r = rr; return nil }); err != nil {
		t.Fatalf("Read: %v", err)
	}
	var w *Writer
	if err := c.Write(context.Background(), MessageText, nil, func(ww *Writer) error { w = ww; return nil }); err != nil {
		t.Fatalf("Write: %v", err)
	}

	calls := []struct {
		name string
		call func() error
	}{
		{"Reader.Read", func() error { _, err := r.Read(make([]byte, 1)); return err }},
		{"Reader.WriteTo", func() error { _, err := r.WriteTo(io.Discard); return err }},
		{"Reader.SetReadDeadline", func() error { return r.SetReadDeadline(time.Now()) }},
		{"Reader.Abort", func() error { return r.Abort(CloseNormalClosure, "late") }},
		{"Writer.Write", func() error { _, err := w.Write([]byte("x")); return err }},
		{"Writer.WriteString", func() error { _, err := w.WriteString("x"); return err }},
		{"Writer.ReadFrom", func() error { _, err := w.ReadFrom(strings.NewReader("x")); return err }},
		{"Writer.SetWriteDeadline", func() error { return w.SetWriteDeadline(time.Now()) }},
	}
	for _, tc := range calls {
		if err := tc.call(); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s on retained handle = %v, want ErrInvalidArgument", tc.name, err)
		}
	}

	// The connection is untouched: a fresh read still delivers the next
	// message.
	go func() { _ = writePeerFrame(peer, true, opText, []byte("again")) }()
	wantMessage(t, c, nil, MessageText, "again")
}

// TestRetainedHandlesRejectedDuringLaterMessages checks that a handle kept
// from one message is rejected while each of the next len(readers)-1
// messages is in progress: the ring does not hand its slot to them.
func TestRetainedHandlesRejectedDuringLaterMessages(t *testing.T) {
	c := newTestConn(t, &loopRWC{data: messageStream(false, opText, []byte("hi"), 1, false)})
	ctx := context.Background()

	var staleR *Reader
	if err := c.Read(nil, func(r *Reader) error { staleR = r; return nil }); err != nil {
		t.Fatalf("Read: %v", err)
	}
	var staleW *Writer
	if err := c.Write(ctx, MessageText, nil, func(w *Writer) error { staleW = w; return nil }); err != nil {
		t.Fatalf("Write: %v", err)
	}

	if len(c.reader.readers) != len(c.writer.writers) {
		t.Fatalf("ring sizes differ: %d readers, %d writers", len(c.reader.readers), len(c.writer.writers))
	}
	for i := 1; i < len(c.reader.readers); i++ {
		err := c.Read(nil, func(r *Reader) error {
			if r == staleR {
				t.Errorf("message %d: got the retained Reader's slot", i)
			}
			if _, err := staleR.Read(make([]byte, 1)); !errors.Is(err, ErrInvalidArgument) {
				t.Errorf("message %d: retained Reader.Read = %v, want ErrInvalidArgument", i, err)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("message %d: Read: %v", i, err)
		}
		err = c.Write(ctx, MessageText, nil, func(w *Writer) error {
			if w == staleW {
				t.Errorf("message %d: got the retained Writer's slot", i)
			}
			if _, err := staleW.Write([]byte("x")); !errors.Is(err, ErrInvalidArgument) {
				t.Errorf("message %d: retained Writer.Write = %v, want ErrInvalidArgument", i, err)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("message %d: Write: %v", i, err)
		}
	}
}

func TestWriterWriteAfterCloseReturnsScopeError(t *testing.T) {
	c, peer := connPair(t)

	done := make(chan struct{})
	go func() {
		defer close(done)
		// The buffered "hi" plus the close coalesce into one FIN frame.
		f := readPeerFrame(t, peer)
		if !f.fin || string(f.payload) != "hi" {
			t.Errorf("frame = %+v, want fin \"hi\"", f)
		}
	}()

	err := c.Write(context.Background(), MessageText, nil, func(w *Writer) error {
		if _, err := w.Write([]byte("hi")); err != nil {
			return err
		}
		if err := w.close(nil); err != nil {
			t.Errorf("inner close: %v", err)
		}
		// Subsequent Write must fail with errWriterScope.
		_, werr := w.Write([]byte("nope"))
		if !errors.Is(werr, errWriterScope) {
			t.Errorf("w.Write after close = %v, want errWriterScope", werr)
		}
		// Second close is a no-op.
		if err := w.close(nil); err != nil {
			t.Errorf("second close: %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	<-done
}

func TestWriteTimeoutFiresWhenPeerStalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// With a 50 ms message deadline and no peer reader, the conn's rwc.Write
		// blocks and the frame watchdog must fire to tear down the connection.
		c, _ := connPair(t)
		err := c.WriteMessage(context.Background(), MessageText,
			&WriteOptions{MessageTimeout: 50 * time.Millisecond}, []byte("hello"))

		if !errors.Is(err, ErrTimeout) {
			t.Errorf("WriteMessage = %v, want ErrTimeout", err)
		}
	})
}

func TestWriteTimeoutBeforeFirstFrameTearsDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// An expired message deadline must not enter an unbounded shutdown.
		c, _ := connPair(t, withShutdownTimeout(0))
		done := make(chan error, 1)
		go func() {
			done <- c.Write(context.Background(), MessageText,
				&WriteOptions{MessageTimeout: 50 * time.Millisecond}, func(*Writer) error {
					time.Sleep(100 * time.Millisecond)
					return nil
				})
		}()

		select {
		case err := <-done:
			if !errors.Is(err, ErrTimeout) {
				t.Errorf("Write = %v, want ErrTimeout", err)
			}
			if terminal := c.loadTerminalErr(); !errors.Is(terminal, ErrTimeout) {
				t.Errorf("terminal error = %v, want ErrTimeout", terminal)
			}
		case <-time.After(time.Second):
			t.Fatal("Write remained blocked sending a graceful close after its message timeout")
		}
	})
}

func TestCloseHandshakeTimeoutFiresWhenPeerDoesNotEcho(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// We Shutdown, but the peer reads our close and never echoes. The
		// shutdown timer (armed for the shutdown timeout) terminates both halves
		// with errShutdownTimeout and closes the transport, so the parked read
		// surfaces a meaningful ErrTimeout, not a raw transport error.
		c, peer := connPair(t, withShutdownTimeout(time.Second))

		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = readPeerFrame(t, peer) // our close
			drainPeer(peer)
		}()

		if err := c.Shutdown(CloseNormalClosure, ""); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		_, _, err := c.ReadMessage(nil)
		if !errors.Is(err, ErrTimeout) {
			t.Errorf("c.ReadMessage(nil) err = %v, want ErrTimeout after the close-echo timeout", err)
		}
		<-done
	})
}

// TestShutdownTimeoutUnsentCloseTearsDown covers the other way the shutdown
// budget can expire: the close frame never reaches the wire because a blocked
// data write holds the frame lock for the whole budget. Shutdown must then
// tear the connection down (its contract is teardown on expiry), so the
// parked read and the blocked write both unblock with an ErrTimeout.
func TestShutdownTimeoutUnsentCloseTearsDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := connPair(t, withShutdownTimeout(time.Second))

		// net.Pipe is unbuffered and the peer does not read, so this write
		// parks inside rwc.Write holding the frame lock.
		writeDone := goWrite(c, nil, "blocked")
		synctest.Wait() // let the write reach rwc.Write holding the lock
		readDone := goRead(c, nil)

		if err := c.Shutdown(CloseNormalClosure, ""); !errors.Is(err, ErrTimeout) {
			t.Errorf("Shutdown = %v, want ErrTimeout", err)
		}
		if err := <-readDone; !errors.Is(err, ErrTimeout) {
			t.Errorf("parked read = %v, want ErrTimeout", err)
		}
		if err := <-writeDone; !errors.Is(err, ErrTimeout) {
			t.Errorf("blocked write = %v, want ErrTimeout", err)
		}
	})
}

// TestCallbackPanic checks that a panicking Read or Write callback tears the
// connection down and releases the reader or writer as the panic propagates.
// A caller that recovers (as net/http does for handler panics) sees the
// teardown reason on the next call, not a wedged reader or a writer blocked on
// writer.mu, and the write side does not flush a truncated final frame.
func TestCallbackPanic(t *testing.T) {
	wantPanic := func(t *testing.T, f func()) {
		t.Helper()
		defer func() {
			if v := recover(); v != "boom" {
				t.Errorf("recovered %v, want the callback's panic value", v)
			}
		}()
		f()
	}
	t.Run("Read", func(t *testing.T) {
		c, peer := connPair(t)
		go func() { _ = writePeerFrame(peer, true, opText, []byte("boom")) }()
		wantPanic(t, func() { _ = c.Read(nil, func(*Reader) error { panic("boom") }) })
		if _, _, err := c.ReadMessage(nil); !errors.Is(err, errCallbackPanic) {
			t.Errorf("ReadMessage after panic = %v, want errCallbackPanic", err)
		}
	})
	t.Run("Write", func(t *testing.T) {
		c, _ := connPair(t)
		wantPanic(t, func() {
			_ = c.Write(context.Background(), MessageText, nil, func(*Writer) error { panic("boom") })
		})
		err := c.WriteMessage(context.Background(), MessageText, nil, []byte("x"))
		if !errors.Is(err, errCallbackPanic) {
			t.Errorf("WriteMessage after panic = %v, want errCallbackPanic", err)
		}
	})
}

func TestPongStillSentDuringCloseHandshake(t *testing.T) {
	// RFC 6455 §5.5.2: a Pong MUST be sent in response to a Ping
	// unless the peer's close has already been received. Specifically,
	// a Ping that arrives between our Shutdown and the peer's echoed
	// close still needs to be answered.
	c, peer := connPair(t)

	done := make(chan struct{})
	go func() {
		defer close(done)
		// Read our close (sent via Shutdown).
		f1 := readPeerFrame(t, peer)
		if f1.opcode != opClose {
			t.Errorf("expected our close, got %+v", f1)
			return
		}
		// Send a ping before echoing the close.
		if err := writePeerFrame(peer, true, opPing, []byte("p")); err != nil {
			t.Errorf("peer write ping: %v", err)
			return
		}
		// We expect a Pong even though we're mid-close-handshake.
		f2 := readPeerFrame(t, peer)
		if f2.opcode != opPong || string(f2.payload) != "p" {
			t.Errorf("expected Pong with payload \"p\", got %+v", f2)
		}
		// Now echo the close so the conn finishes the handshake.
		_ = writePeerFrame(peer, true, opClose, f1.payload)
	}()

	if err := c.Shutdown(CloseNormalClosure, "bye"); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	_, _, err := c.ReadMessage(nil)
	wantCloseError(t, err, CloseNormalClosure)
	<-done
}

func TestReaderWithPongWaitingKilledByWriteTimer(t *testing.T) {
	// If a user write is stuck holding the frame lock (peer not reading)
	// and the reader receives a Ping that needs a Pong response, the pong
	// waits for the frame lock. The frame timer armed by the stuck user
	// write must fire and kill the connection, which ends the read and the
	// waiting pong.
	synctest.Test(t, func(t *testing.T) {
		c, peer := connPair(t, withWriteTimeout(60*time.Millisecond))

		// Peer never drains this; rwc.Write will block until the frame
		// watchdog (the message deadline) fires and tears the conn down.
		userWrite := goWrite(c, &WriteOptions{MessageTimeout: 60 * time.Millisecond}, "stuck")
		synctest.Wait() // let the write reach rwc.Write holding the frame lock

		// Peer sends a Ping. The reader reads it and leaves the Pong waiting
		// for the frame lock held by the user write above.
		go func() { _ = writePeerFrame(peer, true, opPing, []byte("p")) }()

		// The reader fails on the transport the frame watchdog closed.
		_, _, err := c.ReadMessage(nil)
		if err == nil {
			t.Error("ReadMessage err = nil, want an error after teardown")
		}
		if werr := <-userWrite; !errors.Is(werr, ErrTimeout) {
			t.Errorf("user WriteMessage err = %v, want ErrTimeout", werr)
		}
	})
}

// errRead returns the stored read error, non-nil exactly when the read side is
// terminal. reader.terminalErr is guarded by reader.busy; claim it (the test calls
// this with no read in progress).
func (c *Conn) errRead() error {
	if !c.reader.busy.CompareAndSwap(false, true) {
		panic("read in progress")
	}
	defer c.reader.busy.Store(false)
	return c.reader.terminalErr
}

// writeControlFrame writes one control frame before deadline. payload is at
// most maxControlPayload bytes.
func (c *Conn) writeControlFrame(op int, payload []byte, deadline time.Time) error {
	return c.writeFrame(op, true, c.frame.control[:maxHeaderLen], payload, deadline, errWriteTimeout)
}

func TestContendedFrameLockTimeoutTearsDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A write that cannot acquire the frame lock within its budget tears
		// down the connection with ErrTimeout so the stalled holder is released.
		c, _ := connPair(t, withWriteTimeout(50*time.Millisecond))

		c.frame.mu <- struct{}{} // hold the frame lock

		// writeControlFrame is bounded by the control write timeout; the bubble's
		// fake clock advances the 50 ms while the lock remains occupied.
		err := c.writeControlFrame(opPing, []byte("blocked"), c.frame.controlDeadline())
		if !errors.Is(err, ErrTimeout) {
			t.Fatalf("contended writeControlFrame = %v, want ErrTimeout", err)
		}
		if c.frame.closeSent.Load() {
			t.Error("close marked sent after a contended lock timeout")
		}
		if werr := c.loadTerminalErr(); !errors.Is(werr, ErrTimeout) {
			t.Errorf("terminalErr = %v, want ErrTimeout", werr)
		}

		<-c.frame.mu

		if err := c.WriteMessage(context.Background(), MessageText, nil, []byte("after timeout")); !errors.Is(err, ErrTimeout) {
			t.Fatalf("WriteMessage after lock timeout = %v, want ErrTimeout", err)
		}
	})
}

func TestPostCloseWritesDoNotTearDownOnContendedFrameLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, peer := connPair(t, withShutdownTimeout(50*time.Millisecond))

		// Start a writer before Shutdown so it passes nextWriter's closeSent
		// check and reaches writeFrame only after the close frame is sent.
		inCallback := make(chan struct{})
		proceed := make(chan struct{})
		writeDone := make(chan error, 1)
		go func() {
			writeDone <- c.Write(context.Background(), MessageText, &WriteOptions{MessageTimeout: 10 * time.Millisecond}, func(w *Writer) error {
				close(inCallback)
				<-proceed
				_, err := w.Write([]byte("late"))
				return err
			})
		}()
		<-inCallback

		go func() { _ = readPeerFrame(t, peer) }()
		if err := c.Shutdown(CloseNormalClosure, ""); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}

		// Hold frame.mu (as a ping or pong during the close handshake could).
		c.frame.mu <- struct{}{}

		// A second Shutdown must be an immediate no-op without tearing down.
		if err := c.Shutdown(CloseNormalClosure, ""); err != nil {
			t.Fatalf("second Shutdown = %v, want nil", err)
		}
		if err := c.loadTerminalErr(); err != nil {
			t.Fatalf("second Shutdown tore down connection: %v", err)
		}

		// The in-flight writer's flush must return ErrCloseSent rather than
		// timing out on frame.mu and tearing down the close handshake.
		close(proceed)
		if err := <-writeDone; !errors.Is(err, ErrCloseSent) {
			t.Fatalf("in-flight Write after Shutdown = %v, want ErrCloseSent", err)
		}
		if err := c.loadTerminalErr(); err != nil {
			t.Fatalf("post-close Write tore down connection: %v", err)
		}

		<-c.frame.mu
	})
}

func TestReadAfterCloseDoesNotDeliverBufferedMessage(t *testing.T) {
	// Two messages arrive together so both sit in c.br. Closing c after the
	// first must stop the next ReadMessage from delivering the buffered second.
	var wire bytes.Buffer
	_ = writePeerFrame(&wire, true, opText, []byte("msg1"))
	_ = writePeerFrame(&wire, true, opText, []byte("msg2"))
	c := newTestConn(t, &fakeRWC{r: bytes.NewReader(wire.Bytes())})

	wantMessage(t, c, nil, MessageText, "msg1")
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, _, err := c.ReadMessage(nil); !errors.Is(err, ErrClosed) {
		t.Errorf("ReadMessage after Close = %v, want ErrClosed", err)
	}
}

func TestCallbackPanicWithBufferedFrames(t *testing.T) {
	wantPanic := func(t *testing.T, f func()) {
		t.Helper()
		defer func() {
			if v := recover(); v != "boom" {
				t.Errorf("recovered %v, want \"boom\"", v)
			}
		}()
		f()
	}

	t.Run("PipelinedNextMessage", func(t *testing.T) {
		var wire bytes.Buffer
		_ = writePeerFrame(&wire, true, opText, []byte("msg1"))
		_ = writePeerFrame(&wire, true, opText, []byte("msg2"))
		c := newTestConn(t, &fakeRWC{r: bytes.NewReader(wire.Bytes())})

		wantPanic(t, func() { _ = c.Read(nil, func(*Reader) error { panic("boom") }) })
		if _, _, err := c.ReadMessage(nil); !errors.Is(err, errCallbackPanic) {
			t.Errorf("ReadMessage after panic = %v, want errCallbackPanic", err)
		}
	})

	t.Run("UnreadInvalidUTF8NotDrained", func(t *testing.T) {
		var wire bytes.Buffer
		_ = writePeerFrame(&wire, true, opText, []byte{0xff, 0xfe})
		c := newTestConn(t, &fakeRWC{r: bytes.NewReader(wire.Bytes())})

		wantPanic(t, func() { _ = c.Read(nil, func(*Reader) error { panic("boom") }) })
		if _, _, err := c.ReadMessage(nil); !errors.Is(err, errCallbackPanic) {
			t.Errorf("ReadMessage after panic = %v, want errCallbackPanic", err)
		}
	})
}

func TestPongTimeoutDoesNotDeliverBufferedMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Peer pipelines a Ping followed by a Data message in one write, then
		// never reads so the Pong reply hits ControlReplyTimeout. ReadMessage
		// must fail with ErrTimeout rather than delivering the buffered data.
		c, peer := connPair(t, withWriteTimeout(50*time.Millisecond))
		var wire bytes.Buffer
		_ = writePeerFrame(&wire, true, opPing, []byte("p"))
		_ = writePeerFrame(&wire, true, opText, []byte("after"))
		go func() { _, _ = peer.Write(wire.Bytes()) }()

		if _, _, err := c.ReadMessage(nil); !errors.Is(err, ErrTimeout) {
			t.Errorf("ReadMessage = %v, want ErrTimeout", err)
		}
	})
}

func TestWriteFinalWithEmptyWrite(t *testing.T) {
	sentinel := errors.New("after finish")
	var wire bytes.Buffer
	c := newTestConn(t, &fakeRWC{w: &wire})

	err := c.Write(t.Context(), MessageText, nil, func(w *Writer) error {
		if _, err := w.Write([]byte("hi")); err != nil {
			return err
		}
		w.Final()
		if _, err := w.Write(nil); err != nil {
			return err
		}
		return sentinel
	})
	wantCallbackError(t, err, sentinel)
	if f := readPeerFrame(t, &wire); !f.fin || string(f.payload) != "hi" {
		t.Errorf("frame = %+v, want FIN \"hi\"", f)
	}
	// Connection remains usable after the complete message + callback error.
	if err := c.WriteMessage(t.Context(), MessageText, nil, []byte("next")); err != nil {
		t.Fatalf("WriteMessage after Final+empty Write: %v", err)
	}
	if f := readPeerFrame(t, &wire); !f.fin || string(f.payload) != "next" {
		t.Errorf("next frame = %+v, want FIN \"next\"", f)
	}
}

func TestWriteStringFlushErrorReturnsZeroCount(t *testing.T) {
	_, pw := io.Pipe()
	pw.Close()
	c := newTestConn(t, &fakeRWC{w: pw}, withBufSize(minWriteBufferSize))
	var gotN int
	err := c.Write(t.Context(), MessageText, nil, func(w *Writer) error {
		var werr error
		gotN, werr = w.WriteString(strings.Repeat("a", minWriteBufferSize*2))
		return werr
	})
	if !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("Write err = %v, want io.ErrClosedPipe", err)
	}
	if gotN != 0 {
		t.Errorf("WriteString n = %d, want 0 on flush error", gotN)
	}
}

func TestWriteSkipsCallbackWhenClosed(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  func(*Conn)
		want error
	}{
		{"Close", func(c *Conn) { c.Close() }, ErrClosed},
		{"Shutdown", func(c *Conn) { c.Shutdown(CloseNormalClosure, "") }, ErrCloseSent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestConn(t, &fakeRWC{})
			tc.end(c)
			called := false
			err := c.Write(t.Context(), MessageText, nil, func(*Writer) error {
				called = true
				return nil
			})
			if !errors.Is(err, tc.want) {
				t.Errorf("Write err = %v, want %v", err, tc.want)
			}
			if called {
				t.Error("Write invoked callback after connection ended")
			}
		})
	}
}

func TestBoundReplyDisarmsSoftKeepalive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := connPair(t)
		c.monitor.startRead(&ReadOptions{KeepaliveInterval: 50 * time.Millisecond})
		c.monitor.boundReply()

		m := &c.monitor
		m.mu.Lock()
		keepalive := m.keepalive
		m.mu.Unlock()
		if !keepalive.IsZero() {
			t.Errorf("keepalive = %v, want zero after boundReply", keepalive)
		}
		if c.monitor.timer.Stop() {
			t.Error("monitor timer still armed after boundReply with soft keepalive only")
		}
	})
}

func TestFailedPongReplyDisarmsReadWatchdog(t *testing.T) {
	// A pong-reply failure that aborts nextReader (here a transport
	// failure, which unlike a timeout does propagate) must not leak an
	// armed read watchdog: after Read returns there is no read in progress,
	// so a later fire would tear down the connection with nobody reading.
	synctest.Test(t, func(t *testing.T) {
		c, peer := connPair(t)

		// Deliver a ping, then close the peer side so the pong reply fails
		// with a transport error.
		go func() {
			_ = writePeerFrame(peer, true, opPing, []byte("p"))
			peer.Close()
		}()

		_, _, err := c.ReadMessage(&ReadOptions{IdleTimeout: time.Hour})
		if err == nil || errors.Is(err, ErrTimeout) {
			t.Fatalf("ReadMessage err = %v, want a transport error", err)
		}
		m := &c.monitor
		m.mu.Lock()
		armed := !m.deadline.IsZero()
		m.mu.Unlock()
		terminal := c.errRead() != nil
		if armed && !terminal {
			t.Error("read watchdog left armed with no read in progress")
		}
	})
}

func TestTimersStoppedAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Close must leave no AfterFunc timer pending: the read watchdog, the frame
		// timer, and the shutdown timer. A timer left armed would fire its callback on
		// an already-dead connection and, worse, keep the Conn reachable from the
		// runtime timer heap until it fires (up to an hour for the watchdog),
		// defeating GC. terminateConn stops the shutdown timer directly but does not
		// touch the watchdog, which relies on the read exit to disarm,
		// so arm it via a parked read first, to prove that path runs.
		c, _ := connPair(t)

		readDone := make(chan error, 1)
		go func() {
			readDone <- c.Read(&ReadOptions{IdleTimeout: time.Hour}, func(*Reader) error { return nil })
		}()

		// The read arms the watchdog before parking on the in-memory transport.
		synctest.Wait()
		m := &c.monitor
		m.mu.Lock()
		armed := !m.deadline.IsZero()
		m.mu.Unlock()
		if !armed {
			t.Fatal("read watchdog never armed")
		}

		if err := c.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		<-readDone // the read exits and disarms the watchdog before returning

		m.mu.Lock()
		deadline := m.deadline
		m.mu.Unlock()
		if !deadline.IsZero() {
			t.Errorf("read watchdog still armed after Close (deadline = %v)", deadline)
		}
		// Timer.Stop reports false when the timer is already stopped or fired, i.e.
		// not pending; it doubles as cleanup, since nothing should fire after it.
		if c.monitor.timer.Stop() {
			t.Error("read watchdog timer still pending after Close")
		}
		if c.frame.timer.Stop() {
			t.Error("frame timer still pending after Close")
		}
		if c.shutdownTimer.Stop() {
			t.Error("shutdown timer still pending after Close")
		}
	})
}

func TestWaitingPongDoesNotDelayRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A pong reply that cannot get the frame lock must not hold up the
		// read, which goes on to deliver the next message at once.
		c, peer := connPair(t, withWriteTimeout(50*time.Millisecond))

		// Occupy frame.mu so the pong reply has to wait.
		c.frame.mu <- struct{}{}
		defer func() { <-c.frame.mu }()

		go func() {
			_ = writePeerFrame(peer, true, opPing, []byte("p"))
			_ = writePeerFrame(peer, true, opText, []byte("data"))
		}()

		start := time.Now()
		wantMessage(t, c, nil, MessageText, "data")
		if d := time.Since(start); d != 0 {
			t.Errorf("read waited %v for the pong", d)
		}
	})
}

func TestCloseEchoFailureStillReportsCloseError(t *testing.T) {
	// The echo's outcome never changes the read result: even when the echo
	// hits a dead transport, the read that consumed the peer's close (and
	// every later one) reports the CloseError: the peer's close code is
	// more useful to the application than the echo's transport error.
	c, peer := connPair(t)

	go func() {
		_ = writePeerFrame(peer, true, opClose, buildClosePayload(CloseNormalClosure, "bye"))
		peer.Close()
	}()

	for i := range 2 {
		_, _, err := c.ReadMessage(nil)
		var ce *CloseError
		if !errors.As(err, &ce) || ce.Code != CloseNormalClosure || ce.Text != "bye" {
			t.Errorf("ReadMessage #%d err = %v, want CloseError(1000, \"bye\")", i+1, err)
		}
	}
}

func TestWriteCallbackErrorParkedReadTerminates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Conn.Write's contract on a callback error: either the transport is closed
		// and the reader is unblocked, or a graceful shutdown is in progress and the
		// reader terminates. Here the transport is healthy, so Write starts a close
		// handshake; a parked read terminates with the CloseError once the peer
		// echoes the close.
		c, peer := connPair(t, withBufSize(minWriteBufferSize))

		// Peer drains frames and echoes the close so the handshake completes.
		go func() {
			for {
				f := readPeerFrame(t, peer)
				if f.opcode == opClose {
					_ = writePeerFrame(peer, true, opClose, f.payload)
					return
				}
			}
		}()

		readErr := goRead(c, nil)
		// Let both the peer and reader park on their transport reads.
		synctest.Wait()

		boom := errors.New("boom")
		err := c.Write(context.Background(), MessageBinary, nil, func(w *Writer) error {
			// 100 B overflows the 64 B staging buffer: a frame goes out.
			if _, err := w.Write(make([]byte, 100)); err != nil {
				return err
			}
			return boom
		})
		if !errors.Is(err, boom) {
			t.Fatalf("Write err = %v, want %v", err, boom)
		}
		wantCloseError(t, <-readErr, CloseInternalError)
	})
}

func TestShutdownAfterEchoConsumedClosesCleanly(t *testing.T) {
	// Shutdown can lose the race with the peer's close echo: the read goroutine may
	// consume the echo (reader.terminalErr = CloseError) before Shutdown arms the
	// close-echo timer. Shutdown arms unconditionally and only consults the
	// connection-wide terminalErr (still nil after a clean read-half close), so it
	// does arm, but the app's Close then tears the connection down with ErrClosed
	// and stops the timer, so no bogus errShutdownTimeout fires.
	c, peer := connPair(t, withShutdownTimeout(time.Hour))
	go drainPeer(peer) // consume the close frame

	c.terminateRead(&CloseError{Code: CloseNormalClosure})
	if err := c.Shutdown(CloseNormalClosure, "bye"); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Close won the teardown: the connection-wide reason is ErrClosed, never a bogus
	// shutdown timeout, and Close stopped the timer (Stop reports it inactive).
	if got := c.loadTerminalErr(); !errors.Is(got, ErrClosed) {
		t.Errorf("terminalErr = %v, want ErrClosed", got)
	}
	if c.shutdownTimer.Stop() {
		t.Error("close-echo timer still armed after Close")
	}
}

// TestWriteRejectsInvalidArgument checks that a write rejects a bad argument
// (an invalid message type or option) with ErrInvalidArgument
// before touching the connection: the specific reason is reported, nothing
// reaches the wire, and the connection stays usable, so a valid write still
// succeeds afterward. (The zero value MessageType is MessageBinary, which is
// legal, so a forgotten type is not rejected.)
func TestWriteRejectsInvalidArgument(t *testing.T) {
	for _, tc := range []struct {
		name string
		mt   MessageType
		opts *WriteOptions
		want error
	}{
		{"ControlOpcodeType", MessageType(opClose), nil, errInvalidMessageType},
		{"ArbitraryType", MessageType(99), nil, errInvalidMessageType},
		{"NegativeTimeout", MessageText, &WriteOptions{MessageTimeout: -1}, errWriteOptsNegative},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, peer := connPair(t)

			err := c.WriteMessage(context.Background(), tc.mt, tc.opts, []byte("x"))
			if !errors.Is(err, tc.want) {
				t.Fatalf("WriteMessage err = %v, want %v", err, tc.want)
			}
			if !errors.Is(err, ErrInvalidArgument) {
				t.Errorf("WriteMessage err = %v, want it to wrap ErrInvalidArgument", err)
			}

			// The connection is untouched and retryable: a valid write still
			// succeeds and the peer receives exactly it.
			done := make(chan peerFrame, 1)
			go func() { done <- readPeerFrame(t, peer) }()
			if err := c.WriteMessage(context.Background(), MessageText, nil, []byte("ok")); err != nil {
				t.Fatalf("WriteMessage after rejection: %v", err)
			}
			if f := <-done; f.opcode != opText || string(f.payload) != "ok" {
				t.Errorf("peer got %+v, want text %q", f, "ok")
			}
		})
	}
}

// TestReadRejectsInvalidArgument mirrors TestWriteRejectsInvalidArgument for the
// read side: an invalid ReadOptions is rejected with ErrInvalidArgument
// before touching the connection, and the connection stays usable, so a valid
// read still succeeds afterward.
func TestReadRejectsInvalidArgument(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts *ReadOptions
		want error
	}{
		{"NegativeTimeout", &ReadOptions{MessageTimeout: -1}, errReadOptsNegative},
		{"TimeoutWithoutInterval", &ReadOptions{KeepaliveTimeout: time.Second}, errKeepaliveTimeoutWithoutPing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, peer := connPair(t)

			if _, _, err := c.ReadMessage(tc.opts); !errors.Is(err, tc.want) {
				t.Fatalf("ReadMessage err = %v, want %v", err, tc.want)
			} else if !errors.Is(err, ErrInvalidArgument) {
				t.Errorf("ReadMessage err = %v, want it to wrap ErrInvalidArgument", err)
			}

			// The connection is untouched and retryable: a valid read still
			// succeeds and receives the peer's message.
			go func() { _ = writePeerFrame(peer, true, opText, []byte("ok")) }()
			wantMessage(t, c, nil, MessageText, "ok")
		})
	}
}

// writeRecipes hand the same payload to a Writer in different shapes: one
// call or many, bytes or strings or a reader, chunk sizes that straddle
// buffer boundaries, and Final marked or not. Whatever the shape, the peer
// must reassemble exactly the payload.
var writeRecipes = []struct {
	name  string
	write func(w *Writer, p []byte) error
}{
	{"OneWrite", func(w *Writer, p []byte) error {
		_, err := w.Write(p)
		return err
	}},
	{"FinalThenOneWrite", func(w *Writer, p []byte) error {
		w.Final()
		_, err := w.Write(p)
		return err
	}},
	{"SmallByteChunks", func(w *Writer, p []byte) error {
		for len(p) > 0 {
			n := min(7, len(p))
			if _, err := w.Write(p[:n]); err != nil {
				return err
			}
			p = p[n:]
		}
		return nil
	}},
	{"SmallStringChunks", func(w *Writer, p []byte) error {
		for len(p) > 0 {
			n := min(5, len(p))
			if _, err := w.WriteString(string(p[:n])); err != nil {
				return err
			}
			p = p[n:]
		}
		return nil
	}},
	{"MixedBytesAndStrings", func(w *Writer, p []byte) error {
		for i := 0; len(p) > 0; i++ {
			n := min(7, len(p))
			var err error
			if i%2 == 0 {
				_, err = w.Write(p[:n])
			} else {
				_, err = io.WriteString(w, string(p[:n])) // the io.StringWriter path
			}
			if err != nil {
				return err
			}
			p = p[n:]
		}
		return nil
	}},
	{"OverflowingByteChunks", func(w *Writer, p []byte) error {
		// Each 100-byte chunk overflows the minimum staging buffer.
		for len(p) > 0 {
			n := min(100, len(p))
			if _, err := w.Write(p[:n]); err != nil {
				return err
			}
			p = p[n:]
		}
		return nil
	}},
	{"FinalBeforeLastChunk", func(w *Writer, p []byte) error {
		for len(p) > 7 {
			if _, err := w.Write(p[:7]); err != nil {
				return err
			}
			p = p[7:]
		}
		w.Final()
		_, err := w.Write(p)
		return err
	}},
	{"ReadFrom", func(w *Writer, p []byte) error {
		_, err := w.ReadFrom(bytes.NewReader(p))
		return err
	}},
}

// TestWriteRecipesReassemble writes one fixed payload via every recipe in
// writeRecipes, under a buffer that coalesces everything and one that
// fragments heavily. Frame boundaries are the recipe's and the buffer's
// business; the invariants are the frame shape (message opcode first,
// continuations after) and that the frame payloads concatenate back to the
// original.
func TestWriteRecipesReassemble(t *testing.T) {
	payload := make([]byte, 1000) // ragged against the 5/7/100-byte chunks and both buffers
	for i := range payload {
		payload[i] = byte(i)
	}
	bufSizes := []struct {
		name string
		size int
	}{
		{"DefaultBuffer", 0},              // 4 KiB: everything coalesces
		{"MinBuffer", minWriteBufferSize}, // 64 B: everything fragments
	}
	for _, r := range writeRecipes {
		t.Run(r.name, func(t *testing.T) {
			for _, bs := range bufSizes {
				t.Run(bs.name, func(t *testing.T) {
					c, peer := connPair(t, withBufSize(bs.size))

					done := make(chan struct{})
					var frames []peerFrame
					var got []byte
					go func() {
						defer close(done)
						frames, got = readPeerMessage(t, peer)
					}()

					err := c.Write(context.Background(), MessageBinary, nil, func(w *Writer) error {
						return r.write(w, payload)
					})
					if err != nil {
						t.Fatalf("Write: %v", err)
					}
					<-done

					// The collector stops at the FIN frame, so FIN-on-last is
					// structural; a premature FIN surfaces below as a short
					// reassembled message.
					if frames[0].opcode != opBinary {
						t.Errorf("first frame opcode = %d, want opBinary", frames[0].opcode)
					}
					for i, f := range frames[1:] {
						if f.opcode != opContinuation {
							t.Errorf("frame %d opcode = %d, want opContinuation", i+1, f.opcode)
						}
					}
					if !bytes.Equal(got, payload) {
						t.Errorf("reassembled %d bytes, want %d", len(got), len(payload))
					}
				})
			}
		})
	}
}

// raceEnabled reports whether the test binary was built with -race. The race
// detector makes sync.Pool drop one item in four on Put, so code that borrows
// a pooled buffer allocates.
func raceEnabled() bool {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range bi.Settings {
		if s.Key == "-race" {
			return s.Value == "true"
		}
	}
	return false
}

// checkNoAllocs fails t if f allocates on average once per 100 calls or
// more, measured over 1000 calls after a warm-up. testing.AllocsPerRun rounds
// the average down to an integer, which hides an allocation that happens on
// only some calls; counting exactly catches it. The count is process-wide, so
// goroutines left behind by earlier tests can inflate it; such noise is
// sporadic while an allocation in f repeats, so the check fails only if three
// measurements in a row are over the limit.
func checkNoAllocs(t *testing.T, what string, f func()) {
	t.Helper()
	const n = 1000
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	for range 3 {
		f() // warm up pools and buffers
	}
	var allocs uint64
	for range 3 {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range n {
			f()
		}
		runtime.ReadMemStats(&after)
		allocs = after.Mallocs - before.Mallocs
		if allocs*100 < n {
			return
		}
	}
	t.Errorf("%s allocates %d times in %d messages, want fewer than %d", what, allocs, n, n/100)
}

// loopRWC serves data cyclically to reads and discards writes, so a
// connection over it can read the same messages forever without allocating
// in the transport.
type loopRWC struct {
	data []byte
	off  int
}

func (l *loopRWC) Read(p []byte) (int, error) {
	n := copy(p, l.data[l.off:])
	l.off = (l.off + n) % len(l.data)
	return n, nil
}

func (l *loopRWC) Write(p []byte) (int, error) { return len(p), nil }
func (l *loopRWC) Close() error                { return nil }

// messageStream returns the wire bytes of one message split into fragments
// frames of equal size (the last takes the remainder), with a ping before the
// last frame when ping is set.
func messageStream(isServer bool, op int, payload []byte, fragments int, ping bool) []byte {
	var out []byte
	size := len(payload) / fragments
	for i := 0; i < fragments; i++ {
		last := i == fragments-1
		if last && ping {
			out = appendFrame(out, isServer, true, opPing, []byte("ping"))
		}
		chunk := payload[i*size : (i+1)*size]
		if last {
			chunk = payload[i*size:]
		}
		frameOp := opContinuation
		if i == 0 {
			frameOp = op
		}
		out = appendFrame(out, isServer, last, frameOp, chunk)
	}
	return out
}

// TestConnReadDoesNotAllocate checks that reading a message with Conn.Read
// allocates nothing in steady state, for both roles, text and binary,
// fragmented messages, interleaved control frames, and each kind of
// ReadOptions. Each message is read to the end by the callback, and, with nil
// options, also left unread for the connection to discard. Text messages skip
// UTF-8 validation.
func TestConnReadDoesNotAllocate(t *testing.T) {
	small := []byte(strings.Repeat("hello, world ", 8)) // 104 bytes
	large := bytes.Repeat([]byte("0123456789abcdef"), 100<<10/16)

	optCases := []struct {
		name string
		opts *ReadOptions
	}{
		{"NilOptions", nil},
		{"Keepalive", &ReadOptions{IdleTimeout: time.Hour, KeepaliveInterval: time.Minute, KeepaliveTimeout: time.Minute}},
		{"MessageTimeout", &ReadOptions{MessageTimeout: time.Hour}},
	}
	msgCases := []struct {
		name      string
		op        int
		payload   []byte
		fragments int
		ping      bool
	}{
		{"SmallText", opText, small, 1, false},
		{"SmallBinary", opBinary, small, 1, false},
		{"LargeBinary", opBinary, large, 1, false},
		{"FragmentedText", opText, large, 3, false},
		{"PingMidMessage", opBinary, small, 2, true},
	}

	for _, isServer := range []bool{false, true} {
		role := "Client"
		if isServer {
			role = "Server"
		}
		for _, mc := range msgCases {
			for _, readAll := range []bool{true, false} {
				consume := "ReadAll"
				if !readAll {
					consume = "Unread"
				}
				for _, oc := range optCases {
					if !readAll && oc.opts != nil {
						continue // one options case is enough for the discard path
					}
					t.Run(fmt.Sprintf("%s/%s/%s/%s", role, mc.name, consume, oc.name), func(t *testing.T) {
						if !readAll && raceEnabled() {
							t.Skip("the race detector makes sync.Pool drop the buffer that discarding a message borrows")
						}
						rwc := &loopRWC{data: messageStream(isServer, mc.op, mc.payload, mc.fragments, mc.ping)}
						c := newTestConn(t, rwc, withServer(isServer))

						opts := oc.opts
						if mc.op == opText {
							// Validation is byte at a time and allocation free;
							// skip it to keep the large text case fast.
							o := ReadOptions{}
							if opts != nil {
								o = *opts
							}
							o.SkipUTF8Validation = true
							opts = &o
						}

						buf := make([]byte, 4096)
						var got int
						fn := func(r *Reader) error {
							got = 0
							if !readAll {
								return nil // Conn.Read discards the message
							}
							for {
								n, err := r.Read(buf)
								got += n
								if err == io.EOF {
									return nil
								}
								if err != nil {
									return err
								}
							}
						}
						checkNoAllocs(t, "Conn.Read", func() {
							if err := c.Read(opts, fn); err != nil {
								t.Fatalf("Read: %v", err)
							}
							if readAll && got != len(mc.payload) {
								t.Fatalf("read %d bytes, want %d", got, len(mc.payload))
							}
						})
					})
				}
			}
		}
	}
}

// TestConnWriteDoesNotAllocate checks that writing a message with Conn.Write
// allocates nothing in steady state, for both roles (the client masks), text
// and binary, messages that fit the write buffer, a single write larger than
// it, several writes that fragment the message, Writer.WriteString, and each
// kind of WriteOptions.
func TestConnWriteDoesNotAllocate(t *testing.T) {
	if raceEnabled() {
		t.Skip("the race detector makes sync.Pool drop the write buffer that each message borrows")
	}
	small := []byte(strings.Repeat("hello, world ", 8)) // 104 bytes
	large := bytes.Repeat([]byte("0123456789abcdef"), 100<<10/16)
	chunk := large[:40<<10]

	optCases := []struct {
		name string
		opts *WriteOptions
	}{
		{"NilOptions", nil},
		{"MessageTimeout", &WriteOptions{MessageTimeout: time.Hour}},
	}
	smallString := string(small)
	msgCases := []struct {
		name string
		mt   MessageType
		fn   func(w *Writer) error
	}{
		{"SmallText", MessageText, func(w *Writer) error {
			_, err := w.Write(small)
			return err
		}},
		{"SmallBinary", MessageBinary, func(w *Writer) error {
			_, err := w.Write(small)
			return err
		}},
		{"LargeBinary", MessageBinary, func(w *Writer) error {
			_, err := w.Write(large)
			return err
		}},
		{"Fragmented", MessageBinary, func(w *Writer) error {
			for range 3 {
				if _, err := w.Write(chunk); err != nil {
					return err
				}
			}
			return nil
		}},
		{"FinalThenWrite", MessageBinary, func(w *Writer) error {
			w.Final()
			_, err := w.Write(small)
			return err
		}},
		{"WriteString", MessageText, func(w *Writer) error {
			_, err := w.WriteString(smallString)
			return err
		}},
	}

	ctx := context.Background()
	for _, isServer := range []bool{false, true} {
		role := "Client"
		if isServer {
			role = "Server"
		}
		for _, mc := range msgCases {
			for _, oc := range optCases {
				t.Run(fmt.Sprintf("%s/%s/%s", role, mc.name, oc.name), func(t *testing.T) {
					rwc := &loopRWC{data: []byte{0}}
					c := newTestConn(t, rwc, withServer(isServer))

					checkNoAllocs(t, "Conn.Write", func() {
						if err := c.Write(ctx, mc.mt, oc.opts, mc.fn); err != nil {
							t.Fatalf("Write: %v", err)
						}
					})
				})
			}
		}
	}
}

func TestCloseReplyBlockedOnFrameLockBoundedByReadLiveness(t *testing.T) {
	// A peer that stops reading and then sends a close (or a frame that draws
	// a protocol-error close) parks the reply behind the stalled writer's
	// frame lock. With no ControlReplyTimeout, the read's liveness bounds
	// must still end the wait: the read reports the peer's error and the
	// stalled writer is released.
	cases := []struct {
		name  string
		frame []byte
		check func(error) bool
	}{
		{"peer close", []byte{0x88, 0x00}, func(err error) bool {
			var ce *CloseError
			return errors.As(err, &ce) && ce.Code == CloseNoStatusReceived
		}},
		{"protocol error", []byte{0x83, 0x00}, func(err error) bool { return errors.Is(err, ErrProtocol) }},
	}
	opts := []struct {
		name string
		opts *ReadOptions
	}{
		{"IdleTimeout", &ReadOptions{IdleTimeout: 50 * time.Millisecond}},
		{"Keepalive", &ReadOptions{KeepaliveInterval: 50 * time.Millisecond, KeepaliveTimeout: 50 * time.Millisecond}},
	}
	for _, tc := range cases {
		for _, o := range opts {
			t.Run(tc.name+"/"+o.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					c, peer := connPair(t, withWriteTimeout(0))

					// The peer never reads, so this holds the frame lock.
					userWrite := goWrite(c, nil, "stuck")
					synctest.Wait()

					go func() { _, _ = peer.Write(tc.frame) }()

					if _, _, err := c.ReadMessage(o.opts); !tc.check(err) {
						t.Errorf("ReadMessage err = %v, want the peer's error", err)
					}
					if err := <-userWrite; !errors.Is(err, ErrTimeout) {
						t.Errorf("stalled WriteMessage err = %v, want ErrTimeout", err)
					}
				})
			})
		}
	}
}

func TestCloseReplyKeepsPendingPongDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The ping goes out at 30s, so the pong is due at 40s. A close that
		// arrives in between must not extend the wait to the idle timeout.
		c, peer := connPair(t, withWriteTimeout(0))
		start := time.Now()
		userWrite := goWrite(c, nil, "stuck") // holds the frame lock
		read := goRead(c, &ReadOptions{
			IdleTimeout:       10 * time.Minute,
			KeepaliveInterval: 30 * time.Second,
			KeepaliveTimeout:  10 * time.Second,
		})
		time.Sleep(35 * time.Second)
		if err := writePeerFrame(peer, true, opClose, nil); err != nil {
			t.Fatal(err)
		}
		wantCloseError(t, <-read, CloseNoStatusReceived)
		if err := <-userWrite; !errors.Is(err, ErrTimeout) {
			t.Errorf("stalled WriteMessage err = %v, want ErrTimeout", err)
		}
		if d := time.Since(start); d > time.Minute {
			t.Errorf("close reply ended after %v, want about 40s", d)
		}
	})
}

func TestCloseReplySkippedDuringSlowWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A close reply that cannot get the frame lock within
		// ControlReplyTimeout is dropped. The write in progress completes.
		c, peer := connPair(t, withWriteTimeout(5*time.Second))
		userWrite := goWrite(c, &WriteOptions{MessageTimeout: time.Minute}, "slow")
		synctest.Wait()
		read := goRead(c, nil)
		if err := writePeerFrame(peer, true, opClose, nil); err != nil {
			t.Fatal(err)
		}
		wantCloseError(t, <-read, CloseNoStatusReceived)
		if err := c.loadTerminalErr(); err != nil {
			t.Fatalf("connection ended by a skipped close reply: %v", err)
		}
		if f := readPeerFrame(t, peer); string(f.payload) != "slow" {
			t.Errorf("frame = %+v, want the complete message", f)
		}
		if err := <-userWrite; err != nil {
			t.Errorf("WriteMessage = %v, want nil", err)
		}
	})
}

func TestWriteFailureDeliversBufferedFrames(t *testing.T) {
	// The peer's last message and close are buffered when a write fails. The
	// reads must still report them rather than the write error.
	var wire bytes.Buffer
	_ = writePeerFrame(&wire, true, opText, []byte("msg1"))
	_ = writePeerFrame(&wire, true, opText, []byte("msg2"))
	_ = writePeerFrame(&wire, true, opClose, buildClosePayload(ClosePolicyViolation, "bye"))
	_, pw := io.Pipe()
	pw.Close()
	c := newTestConn(t, &fakeRWC{r: &wire, w: pw})

	wantMessage(t, c, nil, MessageText, "msg1")
	if err := c.WriteMessage(t.Context(), MessageText, nil, []byte("x")); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("WriteMessage = %v, want io.ErrClosedPipe", err)
	}
	wantMessage(t, c, nil, MessageText, "msg2")
	_, _, err := c.ReadMessage(nil)
	wantCloseError(t, err, ClosePolicyViolation)
}

func TestFailedPongReplyIsStickyReadError(t *testing.T) {
	// A pong reply that fails on the transport ends the connection. The read
	// that sent it records the failure, so every later read reports the same
	// error rather than whatever the closed transport happens to return.
	c, peer := connPair(t)
	go func() {
		_ = writePeerFrame(peer, true, opPing, []byte("p"))
		peer.Close()
	}()

	_, _, err := c.ReadMessage(nil)
	if err == nil {
		t.Fatal("ReadMessage err = nil, want a transport error")
	}
	if got := c.errRead(); got != err {
		t.Errorf("sticky read error = %v, want %v", got, err)
	}
	if _, _, err2 := c.ReadMessage(nil); err2 != err {
		t.Errorf("second ReadMessage err = %v, want %v", err2, err)
	}
}

func BenchmarkReadMessage(b *testing.B) {
	for _, size := range []int{16, 128, 1 << 10, 4 << 10, 64 << 10, 1 << 20} {
		for _, nfrag := range []int{1, 4} {
			payload := make([]byte, size)
			sizes := make([]int, nfrag)
			for i := range sizes {
				sizes[i] = size / nfrag
			}
			sizes[nfrag-1] += size % nfrag
			wire := frameBytes(fragments(opBinary, payload, sizes...))
			b.Run(fmt.Sprintf("size=%d/frags=%d", size, nfrag), func(b *testing.B) {
				rwc := &loopRWC{data: wire}
				c := newConn(rwc, bufio.NewReaderSize(rwc, 4096), false, ConnOptions{})
				b.SetBytes(int64(size))
				b.ReportAllocs()
				for b.Loop() {
					p, _, err := c.ReadMessage(nil)
					if err != nil || len(p) != size {
						b.Fatal(len(p), err)
					}
				}
			})
		}
	}
}

// TestCloseAfterBufferedBodyBoundedByReadTimeouts checks that a close frame drawn
// by a message that has fully arrived, when the body no longer needs a deadline,
// cannot block forever on a peer that does not read.
func TestCloseAfterBufferedBodyBoundedByReadTimeouts(t *testing.T) {
	const timeout = 50 * time.Millisecond
	opts := map[string]*ReadOptions{
		"MessageTimeout": {MessageTimeout: timeout},
		"IdleTimeout":    {IdleTimeout: timeout},
		"Keepalive":      {KeepaliveInterval: time.Hour, KeepaliveTimeout: timeout},
		"Shortest":       {MessageTimeout: time.Hour, IdleTimeout: time.Hour, KeepaliveInterval: time.Hour, KeepaliveTimeout: timeout},
	}
	cases := []struct {
		name    string
		payload string
		fn      func(*Reader) error
		want    error
	}{
		{"InvalidUTF8", "\xff", func(r *Reader) error { _, err := io.ReadAll(r); return err }, ErrProtocol},
		{"IncompleteUTF8", "\xc3", func(r *Reader) error { _, err := io.ReadAll(r); return err }, ErrProtocol},
		{"Abort", "x", func(r *Reader) error { return r.Abort(ClosePolicyViolation, "") }, ErrClosed},
	}
	for _, tc := range cases {
		for name, o := range opts {
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					c, peer := connPair(t, withWriteTimeout(0))
					go writePeerFrame(peer, true, opText, []byte(tc.payload))
					start := time.Now()
					if err := c.Read(o, tc.fn); !errors.Is(err, tc.want) {
						t.Errorf("Read = %v, want %v", err, tc.want)
					}
					if d := time.Since(start); d != timeout {
						t.Errorf("Read took %v, want %v", d, timeout)
					}
				})
			})
		}
	}
}

// TestKeepaliveWithinMessage checks that keepalive covers a read blocked partway
// through a message, and only that.
func TestKeepaliveWithinMessage(t *testing.T) {
	const interval, timeout = 10 * time.Second, 5 * time.Second
	keepalive := &ReadOptions{KeepaliveInterval: interval, KeepaliveTimeout: timeout}
	whole := appendFrame(nil, false, true, opBinary, make([]byte, 20))
	fragment := appendFrame(nil, false, false, opBinary, []byte("ab"))

	stalls := []struct {
		name string
		sent []byte
		opts *ReadOptions
		want time.Duration
	}{
		{"InPayload", whole[:5], keepalive, interval + timeout},
		{"BeforePayload", whole[:2], keepalive, interval + timeout},
		{"BetweenFragments", fragment, keepalive, interval + timeout},
		{"InFragmentHeader", append(bytes.Clone(fragment), 0x80), keepalive, interval + timeout},
		{"MessageTimeoutFirst", whole[:5], &ReadOptions{
			KeepaliveInterval: interval, KeepaliveTimeout: timeout, MessageTimeout: interval + 1,
		}, interval + 1},
	}
	for _, tc := range stalls {
		t.Run("Stall/"+tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, peer := connPair(t)
				start := time.Now()
				done := goRead(c, tc.opts)
				if _, err := peer.Write(tc.sent); err != nil {
					t.Fatal(err)
				}
				if f := readPeerFrame(t, peer); f.opcode != opPing {
					t.Errorf("peer got %+v, want a ping", f)
				}
				if err := <-done; !errors.Is(err, ErrTimeout) {
					t.Errorf("ReadMessage = %v, want ErrTimeout", err)
				}
				if d := time.Since(start); d != tc.want {
					t.Errorf("read ended after %v, want %v", d, tc.want)
				}
			})
		})
	}

	t.Run("SlowPayload", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// Each byte arrives after the ping but before its deadline.
			c, peer := connPair(t)
			go io.Copy(io.Discard, peer)
			done := goRead(c, keepalive)
			peer.Write(whole[:2])
			for _, b := range whole[2:] {
				time.Sleep(interval + timeout/2)
				if _, err := peer.Write([]byte{b}); err != nil {
					t.Fatal(err)
				}
			}
			if err := <-done; err != nil {
				t.Errorf("ReadMessage = %v", err)
			}
		})
	})

	t.Run("PongBetweenFragments", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, peer := connPair(t)
			done := goRead(c, keepalive)
			writePeerFrame(peer, false, opBinary, []byte("ab"))
			for range 5 {
				if f := readPeerFrame(t, peer); f.opcode != opPing {
					t.Fatalf("peer got %+v, want a ping", f)
				}
				writePeerFrame(peer, true, opPong, nil)
			}
			writePeerFrame(peer, true, opContinuation, []byte("cd"))
			if err := <-done; err != nil {
				t.Errorf("ReadMessage = %v", err)
			}
		})
	})

	t.Run("BusyCallback", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// The callback works for longer than keepalive allows, before and
			// between reads, with the body still arriving.
			c, peer := connPair(t)
			go func() {
				peer.Write(whole[:5])
				peer.Write(whole[5:])
			}()
			err := c.Read(keepalive, func(r *Reader) error {
				for {
					time.Sleep(10 * (interval + timeout))
					if _, err := r.Read(make([]byte, 1)); err == io.EOF {
						return nil
					} else if err != nil {
						return err
					}
				}
			})
			if err != nil {
				t.Errorf("Read = %v", err)
			}
		})
	})
}

// TestPingsDuringLargeWritesDoNotDeadlock checks that two connections each
// writing a large frame when a ping arrives both keep reading. If a reader
// waited for its own writer in order to send the pong, neither end would read,
// and neither write could finish.
func TestPingsDuringLargeWritesDoNotDeadlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		var conns [2]*Conn
		for i, rwc := range []net.Conn{a, b} {
			isServer := i == 1
			// The peer's ping has arrived ahead of its data frame.
			ping := appendFrame(nil, isServer, true, opPing, []byte("hi"))
			br := bufio.NewReader(io.MultiReader(bytes.NewReader(ping), rwc))
			conns[i] = newConn(rwc, br, isServer, ConnOptions{})
			defer conns[i].Close()
		}

		large := strings.Repeat("x", 1<<20)
		var writes [2]<-chan error
		for i, c := range conns {
			writes[i] = goWrite(c, nil, large)
		}
		synctest.Wait() // both writers hold their frame locks
		for _, c := range conns {
			go DiscardMessages(c, nil)
		}
		for i := range writes {
			select {
			case err := <-writes[i]:
				if err != nil {
					t.Errorf("write %d: %v", i, err)
				}
			case <-time.After(time.Minute):
				t.Fatal("deadlock: neither connection is reading")
			}
		}
	})
}

// TestWaitingPongSendsMostRecentPayload checks that pings arriving while a data
// frame holds the frame lock are answered by one pong after that frame, and that
// a peer's close drops the waiting pong.
func TestWaitingPongSendsMostRecentPayload(t *testing.T) {
	for _, closing := range []bool{false, true} {
		t.Run(fmt.Sprintf("closing=%v", closing), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, peer := connPair(t)
				write := goWrite(c, nil, "data")
				synctest.Wait() // the write holds the frame lock
				read := goRead(c, nil)
				for _, p := range []string{"first", "second", "3"} {
					if err := writePeerFrame(peer, true, opPing, []byte(p)); err != nil {
						t.Fatal(err)
					}
				}
				if closing {
					writePeerFrame(peer, true, opClose, buildClosePayload(CloseNormalClosure, ""))
				} else {
					writePeerFrame(peer, true, opText, []byte("x"))
				}
				synctest.Wait()

				if f := readPeerFrame(t, peer); f.opcode != opText {
					t.Fatalf("first frame = %+v, want the data frame", f)
				}
				if err := <-write; err != nil {
					t.Fatal(err)
				}
				if closing {
					wantClose(t, readPeerFrame(t, peer), CloseNormalClosure)
					wantCloseError(t, <-read, CloseNormalClosure)
					return
				}
				if err := <-read; err != nil {
					t.Fatal(err)
				}
				if f := readPeerFrame(t, peer); f.opcode != opPong || string(f.payload) != "3" {
					t.Errorf("second frame = %+v, want a pong for the last ping", f)
				}

				// Nothing else is waiting, and a later ping gets its own pong.
				goRead(c, nil)
				writePeerFrame(peer, true, opPing, []byte("later"))
				if f := readPeerFrame(t, peer); f.opcode != opPong || string(f.payload) != "later" {
					t.Errorf("next frame = %+v, want a pong for the later ping", f)
				}
			})
		})
	}
}

// TestFailedStreamCloseBoundedByMessageTimeout checks that the close sent for an
// incomplete message cannot hold the writer past the message's deadline, even
// without a ShutdownTimeout.
func TestFailedStreamCloseBoundedByMessageTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = time.Second
		c, peer := connPair(t, withBufSize(minWriteBufferSize), withShutdownTimeout(0))
		go readPeerFrame(t, peer) // the partial message, but not the close

		sentinel := errors.New("source failed")
		done := make(chan error, 1)
		start := time.Now()
		go func() {
			opts := &WriteOptions{MessageTimeout: timeout}
			done <- c.Write(t.Context(), MessageBinary, opts, func(w *Writer) error {
				if _, err := w.Write(make([]byte, 100)); err != nil {
					return err
				}
				return sentinel
			})
		}()
		select {
		case err := <-done:
			if err != sentinel {
				t.Errorf("Write = %v, want sentinel", err)
			}
			if d := time.Since(start); d != timeout {
				t.Errorf("Write took %v, want %v", d, timeout)
			}
		case <-time.After(time.Minute):
			t.Fatal("Write blocked past its MessageTimeout")
		}
		if err := c.WriteMessage(t.Context(), MessageText, nil, nil); !errors.Is(err, ErrTimeout) {
			t.Errorf("next write = %v, want ErrTimeout", err)
		}
	})
}
