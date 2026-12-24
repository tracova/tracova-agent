package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestAwaitDocker(t *testing.T) {
	code := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(code) }))
	defer srv.Close()
	host := strings.Replace(srv.URL, "http://", "tcp://", 1)
	if err := awaitDocker(context.Background(), host, time.Second); err != nil {
		t.Error(err)
	}
	if code = http.StatusForbidden; awaitDocker(context.Background(), host, 10*time.Millisecond) == nil {
		t.Error("a proxy that refuses is not Docker")
	}
	for _, bad := range []string{"tcp://127.0.0.1:1", "unix:///nowhere.sock", "ssh://server"} {
		if awaitDocker(context.Background(), bad, 10*time.Millisecond) == nil {
			t.Errorf("%s answers", bad)
		}
	}
}

// A proxy that starts after the agent is waited for.
func TestAwaitDockerThatIsLate(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := l.Addr().String()
	_ = l.Close()
	go func() {
		time.Sleep(300 * time.Millisecond)
		if l, err := net.Listen("tcp", address); err == nil {
			_ = http.Serve(l, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		}
	}()
	if err := awaitDocker(context.Background(), "tcp://"+address, 10*time.Second); err != nil {
		t.Error(err)
	}
}
