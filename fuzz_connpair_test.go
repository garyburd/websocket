package websocket

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// simHalf is one direction of a simulated network connection. It uses a
// sync.Cond, so a synctest bubble's clock advances while its users wait.
type simHalf struct {
	mu   sync.Mutex
	cond sync.Cond
	buf  []byte

	// A write returns once at most capacity bytes are undelivered.
	capacity int

	// controlNeverBlocks lets the write of a control frame return at once, as
	// if the send buffer had room.
	controlNeverBlocks bool

	// remaining is how many more bytes are delivered before the network goes
	// dead without either end being told; negative means no limit.
	remaining int

	writeClosed, readClosed bool
}

func newSimHalf(capacity int, controlNeverBlocks bool) *simHalf {
	h := &simHalf{capacity: capacity, controlNeverBlocks: controlNeverBlocks, remaining: -1}
	h.cond.L = &h.mu
	return h
}

func (h *simHalf) update(f func()) {
	h.mu.Lock()
	defer h.mu.Unlock()
	f()
	h.cond.Broadcast()
}

// broken reports whether a write must fail. The writer does not learn that the
// reader has closed if the network is dead. mu is held.
func (h *simHalf) broken() bool {
	return h.writeClosed || h.readClosed && h.remaining != 0
}

func (h *simHalf) write(p []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.broken() {
		return 0, io.ErrClosedPipe
	}
	h.buf = append(h.buf, p...)
	h.cond.Broadcast()
	if h.controlNeverBlocks && isControlFrame(p) {
		return len(p), nil
	}
	for len(h.buf) > h.capacity {
		if h.broken() {
			return 0, io.ErrClosedPipe
		}
		h.cond.Wait()
	}
	return len(p), nil
}

// isControlFrame reports whether p is exactly one control frame, which the
// package sends in one write.
func isControlFrame(p []byte) bool {
	if len(p) < 2 {
		return false
	}
	n := 2 + int(p[1]&0x7f)
	if p[1]&0x80 != 0 {
		n += 4 // mask key
	}
	return p[0]&0xf8 == 0x88 && len(p) == n
}

func (h *simHalf) read(p []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for {
		switch {
		case h.readClosed:
			return 0, io.ErrClosedPipe
		case h.remaining == 0: // dead: neither data nor EOF arrives
		case len(h.buf) > 0:
			n := min(len(p), len(h.buf))
			if h.remaining > 0 {
				n = min(n, h.remaining)
				h.remaining -= n
			}
			copy(p, h.buf[:n])
			h.buf = h.buf[n:]
			h.cond.Broadcast()
			return n, nil
		case h.writeClosed:
			return 0, io.EOF
		}
		h.cond.Wait()
	}
}

// simConn is one end of a simulated network connection.
type simConn struct{ in, out *simHalf }

func (c simConn) Read(p []byte) (int, error)  { return c.in.read(p) }
func (c simConn) Write(p []byte) (int, error) { return c.out.write(p) }

func (c simConn) Close() error {
	c.in.update(func() { c.in.readClosed = true })
	c.out.update(func() { c.out.writeClosed = true })
	return nil
}

// pairMessage builds the payload of a writer's message seq. Its first bytes
// identify it, and the rest follow from them, so a reader can check a message
// without knowing what was sent.
func pairMessage(writer, seq, size int) []byte {
	p := make([]byte, 4+size)
	p[0], p[1] = byte(writer), byte(seq)
	binary.BigEndian.PutUint16(p[2:], uint16(size))
	for i := range p[4:] {
		p[4+i] = byte((writer*31 + seq*7 + i) & 0x7f) // valid as text
	}
	for i := range p[:4] {
		p[i] &= 0x7f
	}
	return p
}

// Kinds of pairWrite. Those from pairWritePartialError on are faults.
const (
	pairWriteMessage = iota
	pairWriteStream
	pairWriteError // fails before anything is sent
	pairWritePing
	pairWriteSleep
	pairWritePartialError
	pairWriteShutdown
	pairWriteClose
	pairWriteBadText
	pairWriteKinds
)

type pairWrite struct {
	kind, size int
	sleep      time.Duration
}

// Kinds of pairRead. Those from pairReadAbort on are faults.
const (
	pairReadAll = iota
	pairReadPart
	pairReadError
	pairReadAbort
	pairReadStop // leave the connection open without a reader
	pairReadKinds
)

type pairRead struct {
	kind  int
	sleep time.Duration
}

// pairEnd is the plan for one endpoint and its results.
type pairEnd struct {
	conn    *Conn
	delay   time.Duration // before the first read
	reads   []pairRead    // one per message, repeating
	writers [2][]pairWrite
	opts    *ReadOptions
	wopts   *WriteOptions

	badText bool // a writer sends invalid text

	mu       sync.Mutex
	sent     map[[2]int]bool // {writer, seq} of each message written without error
	received map[[2]int]bool
	last     [2]int // the last seq received from each of the peer's writers
	readErr  error  // what ended the read loop; nil if it stopped early
}

// newPairEnd decodes one endpoint's plan. Without faults, delays are short enough
// that no timeout may expire.
func newPairEnd(plan *planReader, faults bool) *pairEnd {
	e := &pairEnd{
		sent: make(map[[2]int]bool), received: make(map[[2]int]bool),
		last: [2]int{-1, -1},
	}
	maxSleep := 10 * time.Millisecond
	if faults {
		maxSleep = 3 * time.Second
	}
	sleep := func() time.Duration { return maxSleep * time.Duration(plan.next()%4) / 3 }

	e.delay = sleep()
	readKinds, writeKinds := pairReadAbort, pairWritePartialError
	if faults {
		readKinds, writeKinds = pairReadKinds, pairWriteKinds
	}
	for range 1 + plan.next()%3 {
		e.reads = append(e.reads, pairRead{plan.next() % readKinds, sleep()})
	}
	for i := range e.writers {
		for range plan.next() % 6 {
			w := pairWrite{kind: plan.next() % writeKinds, sleep: sleep()}
			size := plan.next()
			w.size = size * size / 4 // to 16 KiB; more than any buffer in use
			if w.kind == pairWriteSleep && !faults {
				w.sleep *= 250 // long enough for keepalive to act
			}
			e.badText = e.badText || w.kind == pairWriteBadText
			e.writers[i] = append(e.writers[i], w)
		}
	}

	const timeout = time.Second
	keepalive := ReadOptions{KeepaliveInterval: timeout, KeepaliveTimeout: timeout}
	if !faults {
		if plan.bool() {
			e.opts = &keepalive
		}
		return e
	}
	// Every choice bounds a read on a dead network.
	e.wopts = &WriteOptions{MessageTimeout: timeout}
	switch plan.next() % 4 {
	case 0:
		e.opts = &keepalive
	case 1:
		keepalive.MessageTimeout = timeout
		e.opts = &keepalive
	case 2:
		keepalive.IdleTimeout = 2 * timeout
		e.opts = &keepalive
	case 3:
		e.opts = &ReadOptions{IdleTimeout: timeout, MessageTimeout: timeout}
	}
	return e
}

// read is the endpoint's read loop.
func (e *pairEnd) read(t *testing.T) {
	time.Sleep(e.delay)
	for i := 0; ; i++ {
		r := e.reads[i%len(e.reads)]
		stop := false
		err := e.conn.Read(e.opts, func(rd *Reader) error {
			head := make([]byte, 4)
			if _, err := io.ReadFull(rd, head); err != nil {
				return err
			}
			var body []byte
			if r.kind == pairReadAll {
				var err error
				if body, err = io.ReadAll(rd); err != nil {
					return err
				}
			}
			e.check(t, head, body, r.kind == pairReadAll)
			time.Sleep(r.sleep)
			switch r.kind {
			case pairReadError:
				return errCallback
			case pairReadAbort:
				return rd.Abort(ClosePolicyViolation, "")
			case pairReadStop:
				stop = true
			}
			return nil
		})
		if _, ok := err.(*CallbackError); ok {
			if r.kind != pairReadError {
				t.Errorf("Read = %v from a callback that did not fail", err)
			}
			continue
		}
		if err != nil {
			e.readErr = err
			return
		}
		if stop {
			return
		}
	}
}

// check verifies a message from the peer: intact, and in order for its writer.
func (e *pairEnd) check(t *testing.T, head, body []byte, whole bool) {
	writer, seq := int(head[0]), int(head[1])
	if writer >= len(e.last) {
		t.Errorf("received a message from writer %d", writer)
		return
	}
	if whole {
		want := pairMessage(writer, seq, len(body))
		if !bytes.Equal(want[:4], head) || !bytes.Equal(want[4:], body) {
			t.Errorf("message %d from writer %d is corrupt", seq, writer)
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if seq <= e.last[writer] {
		t.Errorf("message %d from writer %d arrived after message %d", seq, writer, e.last[writer])
	}
	e.last[writer] = seq
	e.received[[2]int{writer, seq}] = true
}

// write performs one writer's operations. Without faults, every one must work.
func (e *pairEnd) write(t *testing.T, writer int, faults bool) {
	for seq, w := range e.writers[writer] {
		ctx := context.Background()
		size := w.size & 0x3f7f // survives pairMessage's masking of the header
		msg := pairMessage(writer, seq, size)
		var err error
		sends, wantCallbackErr := false, false
		switch w.kind {
		case pairWriteMessage:
			sends = true
			err = e.conn.WriteMessage(ctx, MessageBinary, e.wopts, msg)
		case pairWriteStream, pairWritePartialError:
			sends = w.kind == pairWriteStream
			err = e.conn.Write(ctx, MessageText, e.wopts, func(wr *Writer) error {
				half := len(msg) / 2
				if _, err := wr.Write(msg[:half]); err != nil {
					return err
				}
				time.Sleep(w.sleep)
				if !sends {
					return errCallback
				}
				_, err := wr.Write(msg[half:])
				return err
			})
		case pairWriteError:
			wantCallbackErr = true
			err = e.conn.Write(ctx, MessageBinary, e.wopts, func(wr *Writer) error {
				wr.Write([]byte("dropped"))
				return errCallback
			})
		case pairWritePing:
			var deadline time.Time
			if faults {
				deadline = time.Now().Add(time.Second)
			}
			err = e.conn.writeControlFrame(opPing, msg[:4], deadline)
		case pairWriteSleep:
			time.Sleep(w.sleep)
		case pairWriteShutdown:
			err = e.conn.Shutdown(CloseNormalClosure, "")
		case pairWriteClose:
			err = e.conn.Close()
		case pairWriteBadText:
			err = e.conn.WriteMessage(ctx, MessageText, e.wopts, append(msg, 0xff))
		}
		if sends && err == nil {
			e.mu.Lock()
			e.sent[[2]int{writer, seq}] = true
			e.mu.Unlock()
		}
		if faults {
			continue
		}
		if _, ok := err.(*CallbackError); ok != wantCallbackErr || !ok && err != nil {
			t.Errorf("writer %d operation %d (kind %d) = %v", writer, seq, w.kind, err)
		}
	}
}

// finishes waits for wg and reports an error if that takes too long. The longest
// plan takes well under a minute of the bubble's time.
func finishes(t *testing.T, wg *sync.WaitGroup, what string) bool {
	t.Helper()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		return true
	case <-time.After(10 * time.Minute):
		t.Errorf("%s still blocked after 10 minutes", what)
		return false
	}
}

// FuzzConnPair connects a client and a server through a simulated network and
// runs a reader and two writers on each, following the input. Time is simulated,
// so it covers keepalive and every timeout.
//
// Without faults, neither end sets timeouts other than keepalive, and everything
// must work: every write succeeds, every message arrives intact and in order, and
// both ends see the other's normal close. A deadlock, or a timeout that fires on
// a healthy connection, fails the test.
//
// With faults, callbacks fail partway, readers stop or abort, either end shuts
// down or closes at any time, delays exceed the timeouts, and the network may go
// dead at any byte. Then operations may fail, but each must return in bounded
// time, messages that arrive must still be intact and in order, and neither end
// may accuse the other of a protocol error.
//
// The simulated network never blocks a control frame unless faults is set. A pong
// sent on a full network with the frame lock free does block the reader, which
// can deadlock two such ends that set no timeouts.
func FuzzConnPair(f *testing.F) {
	// The network comes first: capacity, then with faults a mode and, if it dies,
	// two byte limits, then the write buffer size. Each end follows: delay,
	// reads-1, {kind, sleep}..., then for each writer a count and {kind, sleep,
	// size}..., then read options.
	both := func(network []byte, end ...byte) []byte {
		return append(append(network, end...), end...)
	}
	f.Add(both([]byte{0, 0}, 0, 0, pairReadAll, 0,
		1, pairWriteMessage, 0, 9,
		1, pairWriteStream, 1, 90, 1), false)
	f.Add(both([]byte{0, 0}, 3, 0, pairReadAll, 0, // pings ahead of large writes
		3, pairWritePing, 0, 0, pairWriteMessage, 0, 250, pairWriteMessage, 0, 1,
		0, 0), false)
	f.Add(both([]byte{9, 0}, 0, 2, pairReadAll, 1, pairReadPart, 0, pairReadError, 3,
		3, pairWriteError, 0, 0, pairWriteSleep, 3, 0, pairWriteMessage, 0, 60,
		3, pairWriteStream, 3, 99, pairWritePing, 0, 0, pairWriteMessage, 0, 9, 1), false)
	f.Add(both([]byte{0, 0}, 0, 0, pairReadError, 0, // read callbacks fail
		2, pairWriteMessage, 0, 9, pairWriteMessage, 0, 9, 0, 0), false)
	f.Add(slices.Concat([]byte{0, 0}, // a second ping while a pong waits for a large write
		[]byte{0, 0, pairReadAll, 0, 1, pairWriteMessage, 0, 250, 0, 0},
		[]byte{3, 0, pairReadAll, 0, 3, pairWriteStream, 1, 0, pairWritePing, 0, 0, pairWritePing, 0, 0, 0, 0}), false)
	f.Add(both([]byte{0, 0}, 0, 0, pairReadAll, 0, // a small write overflows the buffer
		1, pairWriteStream, 0, 18, 0, 0), false)
	f.Add(both([]byte{0, 0, 0}, 0, 0, pairReadAll, 0,
		2, pairWriteMessage, 0, 9, pairWritePartialError, 0, 200,
		1, pairWriteMessage, 0, 50, 0), true)
	f.Add(both([]byte{0, 0, 0}, 0, 0, pairReadStop, 0,
		2, pairWriteMessage, 0, 9, pairWriteMessage, 0, 200,
		1, pairWriteShutdown, 0, 0, 1), true)
	f.Add(both([]byte{0, 0, 0}, 0, 0, pairReadAbort, 3,
		2, pairWriteMessage, 0, 9, pairWriteClose, 1, 0,
		1, pairWriteBadText, 0, 3, 2), true)
	for opts := range byte(4) {
		// Only the client writes, so only the server's read options can end its
		// read. The first two networks die within a frame and between
		// fragments. In the others, the client receives nothing, and the
		// server sends it a close.
		oneWay := func(network []byte, server []byte, client ...byte) {
			client = append([]byte{0, 0, pairReadAll, 0, 1}, client...)
			f.Add(slices.Concat(network, client, []byte{0, opts}, server, []byte{0, 0, opts}), true)
		}
		reads, aborts := []byte{0, 0, pairReadAll, 0}, []byte{0, 0, pairReadAbort, 0}
		oneWay([]byte{0, 1, 9, 9, 0}, reads, pairWriteMessage, 0, 60)
		oneWay([]byte{0, 1, 40, 40, 0}, reads, pairWriteStream, 2, 99)
		oneWay([]byte{0, 3, 0, 0, 0}, reads, pairWriteBadText, 0, 0)
		oneWay([]byte{0, 3, 0, 0, 0}, aborts, pairWriteMessage, 0, 0)
	}

	f.Fuzz(func(t *testing.T, input []byte, faults bool) {
		synctest.Test(t, func(t *testing.T) {
			plan := &planReader{input}
			capacity := plan.next() * 64
			a, b := newSimHalf(capacity, !faults), newSimHalf(capacity, !faults)
			dies := false
			var connOpts ConnOptions
			if faults {
				mode := plan.next()
				if dies = mode&1 != 0; dies {
					a.remaining, b.remaining = plan.next()*4, plan.next()*4
					if mode&2 != 0 {
						// Only the client stops receiving, until the writers finish.
						b.remaining = -1
					}
				}
				connOpts.ShutdownTimeout = time.Second
				if mode&4 != 0 {
					connOpts.ControlReplyTimeout = time.Second
				}
			}
			connOpts.WriteBufferSize = 64 + plan.next()

			ends := [2]*pairEnd{newPairEnd(plan, faults), newPairEnd(plan, faults)}
			ends[0].conn = newConn(simConn{a, b}, nil, false, connOpts)
			ends[1].conn = newConn(simConn{b, a}, nil, true, connOpts)
			closeAll := func() {
				for _, e := range ends {
					e.conn.Close()
				}
			}
			var readers, writers sync.WaitGroup
			// Closing must release every goroutine; the bubble checks that
			// none is left.
			defer func() {
				closeAll()
				readers.Wait()
				writers.Wait()
			}()
			for _, e := range ends {
				readers.Go(func() { e.read(t) })
				for i := range e.writers {
					writers.Go(func() { e.write(t, i, faults) })
				}
			}
			if !finishes(t, &writers, "writes") {
				return
			}
			switch {
			case dies:
				// Cut the network completely; the read timeouts must notice.
				for _, h := range []*simHalf{a, b} {
					h.update(func() { h.remaining = 0 })
				}
			case faults:
				closeAll()
			default:
				for _, e := range ends {
					if err := e.conn.Shutdown(CloseNormalClosure, "done"); err != nil {
						t.Errorf("Shutdown = %v", err)
					}
				}
			}
			if !finishes(t, &readers, "reads") {
				return
			}

			for i, e := range ends {
				peer := ends[1-i]
				if errors.Is(e.readErr, ErrProtocol) && !peer.badText {
					t.Errorf("end %d: %v", i, e.readErr)
				}
				if faults {
					continue
				}
				if fmt.Sprint(e.received) != fmt.Sprint(peer.sent) {
					t.Errorf("end %d received %v, peer sent %v", i, e.received, peer.sent)
				}
				wantCloseError(t, e.readErr, CloseNormalClosure)
			}
		})
	})
}
