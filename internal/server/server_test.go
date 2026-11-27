package server

import (
	"bufio"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/devrishh/tinyredis/internal/resp"
	"github.com/devrishh/tinyredis/internal/store"
)

func start(t *testing.T) (net.Conn, *bufio.Reader) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := New(store.New(), nil)
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Shutdown() })
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	c.SetDeadline(time.Now().Add(5 * time.Second))
	return c, bufio.NewReader(c)
}

func send(c net.Conn, args ...string) {
	bs := make([][]byte, len(args))
	for i, a := range args {
		bs[i] = []byte(a)
	}
	c.Write(resp.EncodeCommand(bs...))
}

func line(t *testing.T, r *bufio.Reader) string {
	t.Helper()
	s, err := r.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimRight(s, "\r\n")
}

func TestRoundTrip(t *testing.T) {
	c, r := start(t)
	send(c, "SET", "greeting", "hello world")
	if got := line(t, r); got != "+OK" {
		t.Fatal(got)
	}
	send(c, "GET", "greeting")
	if line(t, r) != "$11" || line(t, r) != "hello world" {
		t.Fatal("bad bulk reply")
	}
	send(c, "GET", "missing")
	if line(t, r) != "$-1" {
		t.Fatal("expected null")
	}
	send(c, "NOPE")
	if !strings.HasPrefix(line(t, r), "-ERR unknown command") {
		t.Fatal("expected error")
	}
}

func TestInlineCommandsLikeTelnet(t *testing.T) {
	c, r := start(t)
	c.Write([]byte("PING\r\nSET  a   1\r\nGET a\r\n"))
	if line(t, r) != "+PONG" || line(t, r) != "+OK" || line(t, r) != "$1" || line(t, r) != "1" {
		t.Fatal("inline protocol broken")
	}
}

func TestPipelining(t *testing.T) {
	c, r := start(t)
	var batch []byte
	for i := 0; i < 1000; i++ {
		batch = append(batch, resp.EncodeCommand([]byte("INCR"), []byte("n"))...)
	}
	c.Write(batch) // 1000 commands in one write, no waiting for replies
	for i := 1; i <= 1000; i++ {
		if got := line(t, r); got != ":"+itoa(i) {
			t.Fatalf("reply %d = %s", i, got)
		}
	}
}

func TestProtocolErrorClosesConnection(t *testing.T) {
	c, r := start(t)
	c.Write([]byte("*1\r\n#oops\r\n"))
	if !strings.HasPrefix(line(t, r), "-ERR protocol error") {
		t.Fatal("expected protocol error")
	}
	if _, err := r.ReadString('\n'); err == nil {
		t.Fatal("connection should be closed")
	}
}

func itoa(i int) string {
	var b [20]byte
	n := len(b)
	for i > 0 {
		n--
		b[n] = byte('0' + i%10)
		i /= 10
	}
	return string(b[n:])
}
