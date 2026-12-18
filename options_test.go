package websocket

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"
)

func TestReadOptionsValidate(t *testing.T) {
	cases := []struct {
		name    string
		o       *ReadOptions
		wantErr bool
	}{
		{"nil", nil, false},
		{"empty", &ReadOptions{}, false},
		{"interval and timeout", &ReadOptions{KeepaliveInterval: time.Second, KeepaliveTimeout: time.Second}, false},
		{"soft keepalive (interval, no timeout)", &ReadOptions{KeepaliveInterval: time.Second}, false},
		{"deadline only", &ReadOptions{MessageTimeout: time.Second}, false},
		{"timeout without interval", &ReadOptions{KeepaliveTimeout: time.Second}, true},
		{"negative idle timeout", &ReadOptions{IdleTimeout: -1}, true},
		{"negative keepalive interval", &ReadOptions{KeepaliveInterval: -1}, true},
		{"negative keepalive timeout", &ReadOptions{KeepaliveTimeout: -1}, true},
		{"negative message timeout", &ReadOptions{MessageTimeout: -1}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.o.validate(); (err != nil) != tc.wantErr {
				t.Errorf("validate() = %v, wantErr = %v", err, tc.wantErr)
			}
		})
	}
}

func TestWriteOptionsValidate(t *testing.T) {
	cases := []struct {
		name    string
		o       *WriteOptions
		wantErr bool
	}{
		{"nil", nil, false},
		{"empty", &WriteOptions{}, false},
		{"deadline only", &WriteOptions{MessageTimeout: time.Second}, false},
		{"negative message timeout", &WriteOptions{MessageTimeout: -1}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.o.validate(); (err != nil) != tc.wantErr {
				t.Errorf("validate() = %v, wantErr = %v", err, tc.wantErr)
			}
		})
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
	data, mt, err := c.ReadMessage(nil)
	if err != nil {
		t.Fatalf("ReadMessage after releasing the reader: %v", err)
	}
	if mt != MessageText || string(data) != "ok" {
		t.Errorf("mt=%v data=%q, want Text/ok", mt, data)
	}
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
		data, mt, err := c.ReadMessage(opts)
		if err != nil {
			t.Fatalf("ReadMessage: %v", err)
		}
		if mt != MessageText || string(data) != "ok" {
			t.Errorf("mt=%v data=%q, want Text/ok", mt, data)
		}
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
		writeDone := make(chan error, 1)
		go func() {
			writeDone <- c.WriteMessage(context.Background(), MessageText, nil, []byte("blocked"))
		}()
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

		data, mt, err := c.ReadMessage(opts)
		if err != nil {
			t.Fatalf("ReadMessage: %v (a soft-keepalive send timeout must not be fatal)", err)
		}
		if mt != MessageText || string(data) != "ok" {
			t.Errorf("mt=%v data=%q, want Text/ok", mt, data)
		}
		if err := <-writeDone; err != nil {
			t.Errorf("WriteMessage: %v", err)
		}
	})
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

func TestSetReadDeadlineStopsAtBodyEnd(t *testing.T) {
	// Like MessageTimeout, a deadline set once the whole body has arrived,
	// whether or not the application has read it, does not bound the
	// callback's own work.
	for _, tc := range []struct {
		name    string
		consume bool
	}{{"consumed", true}, {"buffered unread", false}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				payload := []byte("complete")
				var hdr [maxHeaderLen]byte
				n := buildHeader(hdr[:], true, opText, true, len(payload), [4]byte{})
				wire := append(hdr[:n:n], payload...)
				c := newTestConn(t, &sinkRWC{r: bytes.NewReader(wire)})

				err := c.Read(nil, func(r *Reader) error {
					if tc.consume {
						if _, err := io.ReadAll(r); err != nil {
							return err
						}
					}
					if err := r.SetReadDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
						return err
					}
					synctest.Sleep(100 * time.Millisecond)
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

func TestMessageTimeoutStopsAtBodyEnd(t *testing.T) {
	cases := []struct {
		name    string
		payload []byte
	}{
		{"empty", nil},
		{"consumed", []byte("complete")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, peer := connPair(t)
				defer peer.Close()
				go func() {
					_ = writePeerFrame(peer, true, opText, tc.payload)
				}()

				err := c.Read(&ReadOptions{MessageTimeout: 50 * time.Millisecond}, func(r *Reader) error {
					if _, err := io.ReadAll(r); err != nil {
						return err
					}
					// MessageTimeout bounds body I/O, not application work after
					// the complete body has been consumed.
					synctest.Sleep(100 * time.Millisecond)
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

	t.Run("buffered unread", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			payload := []byte("complete")
			var hdr [maxHeaderLen]byte
			n := buildHeader(hdr[:], true, opText, true, len(payload), [4]byte{})
			wire := append(hdr[:n:n], payload...)
			c := newTestConn(t, &sinkRWC{r: bytes.NewReader(wire)})

			err := c.Read(&ReadOptions{MessageTimeout: 50 * time.Millisecond}, func(*Reader) error {
				if got := c.br.Buffered(); got < len(payload) {
					t.Fatalf("buffered payload = %d bytes, want at least %d", got, len(payload))
				}
				// The payload is already buffered from the transport but remains
				// unread by the application.
				synctest.Sleep(100 * time.Millisecond)
				return nil
			})
			if err != nil {
				t.Fatalf("Read: %v", err)
			}
			if err := c.loadTerminalErr(); err != nil {
				t.Fatalf("terminal error after buffered body = %v", err)
			}
		})
	})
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
