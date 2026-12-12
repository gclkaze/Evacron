package services

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/magiconair/properties"
)

const testToken = "0123456789abcdef0123456789abcdef0123456789abcdef"

func newTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	s := NewWSServer(properties.NewProperties(), false, nil, nil, testToken)
	srv := httptest.NewServer(http.HandlerFunc(s.handleWS)) // 127.0.0.1
	t.Cleanup(srv.Close)
	return srv
}

func dial(t *testing.T, srv *httptest.Server, h http.Header) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), &websocket.DialOptions{HTTPHeader: h})
	if err == nil {
		_ = c.Close(websocket.StatusNormalClosure, "")
	}
	return err
}

func TestWSRefusesMissingOrWrongToken(t *testing.T) {
	srv := newTestServer(t)
	if err := dial(t, srv, nil); err == nil {
		t.Fatal("missing token accepted")
	}
	h := http.Header{"Authorization": {"Bearer wrong"}}
	if err := dial(t, srv, h); err == nil {
		t.Fatal("wrong token accepted")
	}
}

func TestWSAcceptsRightTokenWithoutOrigin(t *testing.T) {
	srv := newTestServer(t)
	h := http.Header{"Authorization": {"Bearer " + testToken}}
	if err := dial(t, srv, h); err != nil {
		t.Fatalf("right token refused: %v", err)
	}
}

func TestWSRefusesAnyOrigin(t *testing.T) {
	srv := newTestServer(t)
	for _, o := range []string{"http://evil.example", "http://127.0.0.1", srv.URL, "null"} {
		h := http.Header{"Authorization": {"Bearer " + testToken}, "Origin": {o}}
		if err := dial(t, srv, h); err == nil {
			t.Fatalf("origin %q accepted even with the right token", o)
		}
	}
}

func TestWSRefusesNonLoopbackHost(t *testing.T) {
	s := NewWSServer(properties.NewProperties(), false, nil, nil, testToken)
	r := httptest.NewRequest("GET", "/ws", nil)
	r.Host = "evil.example:8123"
	r.Header.Set("Authorization", "Bearer "+testToken)
	if code, _ := s.authorize(r); code != http.StatusForbidden {
		t.Fatalf("code=%d", code)
	}
}

func TestBindIsLoopbackOnly(t *testing.T) {
	mk := func(host string) *WSServer {
		p := properties.NewProperties()
		_, _, _ = p.Set("ws_server_host", host)
		_, _, _ = p.Set("ws_server_port", "8123")
		return NewWSServer(p, false, nil, nil, testToken)
	}
	for _, h := range []string{"0.0.0.0", "192.168.1.5", "::", "example.com"} {
		if _, err := mk(h).getWSServerAddr(); err == nil {
			t.Fatalf("host %q accepted", h)
		}
	}
	for _, h := range []string{"127.0.0.1", "localhost", ""} {
		a, err := mk(h).getWSServerAddr()
		if err != nil || a != "127.0.0.1:8123" {
			t.Fatalf("host %q -> %q, %v", h, a, err)
		}
	}
}

func TestStartRefusesEmptyToken(t *testing.T) {
	p := properties.NewProperties()
	_, _, _ = p.Set("ws_server_port", "8123")
	s := NewWSServer(p, false, nil, nil, "")
	if err := s.Start(context.Background()); err == nil {
		t.Fatal("started without a token")
	}
}
