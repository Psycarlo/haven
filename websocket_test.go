package main

import (
	"bufio"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

// stallingPair is a connection written by the relay, and the client's side of it.
func stallingPair(t *testing.T, patience time.Duration) (stallingConn, net.Conn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	client, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return stallingConn{Conn: conn, patience: patience}, client
}

func TestClientsThatStopReadingAreGivenUp(t *testing.T) {
	conn, _ := stallingPair(t, 200*time.Millisecond)
	start := time.Now()
	// More than what the system keeps for a client.
	_, err := conn.Write(make([]byte, 64<<20))
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Errorf("writing ended with %v", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("writing took %v", elapsed)
	}
}

func TestSlowClientsGetEverything(t *testing.T) {
	const patience = 300 * time.Millisecond
	conn, client := stallingPair(t, patience)
	const size = 32 << 20
	start := time.Now()
	written := make(chan error, 1)
	go func() {
		_, err := conn.Write(make([]byte, size))
		written <- err
	}()
	received := 0
	for received < size {
		n, err := io.CopyN(io.Discard, client, 1<<20)
		if err != nil {
			t.Fatalf("got %d bytes: %v", received, err)
		}
		received += int(n)
		time.Sleep(patience / 10)
	}
	if err := <-written; err != nil {
		t.Error(err)
	}
	if elapsed := time.Since(start); elapsed < patience {
		t.Fatalf("took %v, too fast to prove anything", elapsed)
	}
}

type hijackable struct {
	http.ResponseWriter
	conn net.Conn
}

func (h hijackable) Hijack() (net.Conn, *bufio.ReadWriter, error) { return h.conn, nil, nil }

func TestRelaysGetConnectionsThatDoNotStall(t *testing.T) {
	conn, _ := stallingPair(t, time.Second)
	got, _, err := websocketWriter{hijackable{httptest.NewRecorder(), conn.Conn}}.Hijack()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := got.(stallingConn); !ok {
		t.Errorf("a websocket gets a %T", got)
	}
}
