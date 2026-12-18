package websocket

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"testing"
)

func TestUpgradeAndExchange(t *testing.T) {
	// End-to-end round trip: in-memory HTTP server, Dial handshakes, then
	// each side reads what the other writes through the framing layer
	// (server unmasked outbound, client masked outbound).
	serverDone := make(chan error, 1)
	srv, transport := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := Upgrade(w, r, &UpgradeOptions{
			SelectSubprotocol: SupportedSubprotocols("chat.v1", "chat.v2"),
		})
		if err != nil {
			serverDone <- err
			return
		}
		defer c.Close()
		data, mt, err := c.ReadMessage(nil)
		if err != nil {
			serverDone <- err
			return
		}
		if mt != MessageText || string(data) != "ping from client" {
			serverDone <- fmt.Errorf("server got (%v, %q), want (Text, ping from client)", mt, data)
			return
		}
		if err := c.WriteMessage(context.Background(), MessageText, nil, []byte("pong from server")); err != nil {
			serverDone <- err
			return
		}
		serverDone <- nil
	}))

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	c, _, err := Dial(context.Background(), wsURL, &DialOptions{
		Transport:    transport,
		Subprotocols: []string{"chat.v2"},
	}, nil)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer c.Close()
	if got := c.Subprotocol(); got != "chat.v2" {
		t.Errorf("client Subprotocol() = %q, want chat.v2", got)
	}
	if err := c.WriteMessage(context.Background(), MessageText, nil, []byte("ping from client")); err != nil {
		t.Fatalf("client WriteMessage: %v", err)
	}
	data, mt, err := c.ReadMessage(nil)
	if err != nil {
		t.Fatalf("client ReadMessage: %v", err)
	}
	if mt != MessageText || string(data) != "pong from server" {
		t.Errorf("client ReadMessage = (%v, %q), want (Text, pong from server)", mt, data)
	}
	if err := <-serverDone; err != nil {
		t.Errorf("server side: %v", err)
	}
}

func TestConnAddrs(t *testing.T) {
	// Each side's local address is the other's remote address, over plain TCP
	// and TLS, and a trace on Dial's context still runs.
	for _, scheme := range []string{"ws", "wss"} {
		t.Run(scheme, func(t *testing.T) {
			type addrs struct{ local, remote string }
			server := make(chan addrs, 1)
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				c, err := Upgrade(w, r, nil)
				if err != nil {
					t.Errorf("Upgrade: %v", err)
					return
				}
				defer c.Close()
				server <- addrs{c.LocalAddr().String(), c.RemoteAddr().String()}
			}))
			if scheme == "wss" {
				srv.StartTLS()
			} else {
				srv.Start()
			}
			defer srv.Close()
			transport := &http.Transport{DisableKeepAlives: true}
			if scheme == "wss" {
				transport.TLSClientConfig = &tls.Config{RootCAs: srv.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs}
			}

			traced := false
			ctx := httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{
				GotConn: func(httptrace.GotConnInfo) { traced = true },
			})
			c, _, err := Dial(ctx, scheme+"://"+srv.Listener.Addr().String(), &DialOptions{Transport: transport}, nil)
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer c.Close()
			got := addrs{c.LocalAddr().String(), c.RemoteAddr().String()}
			if s := <-server; got.local != s.remote || got.remote != s.local {
				t.Errorf("client addresses %+v do not mirror the server's %+v", got, s)
			}
			if !traced {
				t.Error("Dial did not run the trace on the caller's context")
			}
		})
	}
}

func TestDialUntracedTransportAddrs(t *testing.T) {
	// dialResponseRT does not report a connection, so the addresses are nil.
	rt := &dialResponseRT{status: 101, upgrade: "websocket", connection: "Upgrade", echoAccept: true, writableBody: true}
	c, _, err := Dial(context.Background(), "ws://example.com/", &DialOptions{Transport: rt}, nil)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer c.Close()
	if c.LocalAddr() != nil || c.RemoteAddr() != nil {
		t.Errorf("LocalAddr, RemoteAddr = %v, %v; want nil", c.LocalAddr(), c.RemoteAddr())
	}
}
