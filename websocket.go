package main

import (
	"bufio"
	"net"
	"net/http"
	"time"
)

// websocketWriter makes the websocket a request turns into give up on clients
// that stop reading.
type websocketWriter struct {
	http.ResponseWriter
}

func (w websocketWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, buffer, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	return stallingConn{Conn: conn, patience: 10 * time.Second}, buffer, nil
}

// stallingConn fails a write when the other side takes nothing for too long. khatru
// sends a new event to its subscribers one after the other, before it answers who
// published it, so one that stopped reading would hold everyone up.
type stallingConn struct {
	net.Conn
	patience time.Duration
}

func (c stallingConn) Write(data []byte) (int, error) {
	// In small pieces, a slow client that keeps reading always has enough time.
	const piece = 16 << 10
	written := 0
	for {
		if err := c.SetWriteDeadline(time.Now().Add(c.patience)); err != nil {
			return written, err
		}
		n, err := c.Conn.Write(data[written:min(written+piece, len(data))])
		written += n
		if err != nil || written == len(data) {
			return written, err
		}
	}
}
