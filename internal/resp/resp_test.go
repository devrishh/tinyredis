package resp

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func read(s string) ([][]byte, error) { return ReadCommand(bufio.NewReader(strings.NewReader(s))) }

func TestRoundTripBinarySafe(t *testing.T) {
	in := [][]byte{[]byte("SET"), []byte("k"), []byte("line1\r\nline2\x00\xff")}
	got, err := ReadCommand(bufio.NewReader(bytes.NewReader(EncodeCommand(in...))))
	if err != nil || len(got) != 3 || !bytes.Equal(got[2], in[2]) {
		t.Fatalf("got %q err %v", got, err)
	}
}

func TestInline(t *testing.T) {
	got, _ := read("SET  a\tb\r\n")
	if len(got) != 3 || string(got[2]) != "b" {
		t.Fatalf("%q", got)
	}
}

func TestMalformed(t *testing.T) {
	for _, s := range []string{"*x\r\n", "*1\r\n:5\r\n", "*1\r\n$-5\r\n", "*1\r\n$3\r\nabcde\r\n", "*99999999\r\n"} {
		if _, err := read(s); !errors.Is(err, ErrProtocol) {
			t.Errorf("%q: expected protocol error, got %v", s, err)
		}
	}
	if _, err := read("*2\r\n$3\r\nGET\r\n"); !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("truncated input should be EOF, got %v", err)
	}
}

func TestWriterValues(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	w.Value([]any{"OK", int64(3), nil, []byte("hi"), errors.New("ERR x")})
	w.Flush()
	want := "*5\r\n+OK\r\n:3\r\n$-1\r\n$2\r\nhi\r\n-ERR x\r\n"
	if buf.String() != want {
		t.Fatalf("%q", buf.String())
	}
}

// go test -fuzz=FuzzReadCommand ./internal/resp   (runs as a normal test on the seed corpus otherwise)
// Whatever bytes a client sends, the parser must return an error or a command - never panic or hang.
func FuzzReadCommand(f *testing.F) {
	for _, s := range []string{"*1\r\n$4\r\nPING\r\n", "PING\r\n", "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n", "*-1\r\n", "$5\r\n"} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		r := bufio.NewReader(bytes.NewReader(data))
		for i := 0; i < 100; i++ {
			if _, err := ReadCommand(r); err != nil {
				return
			}
		}
	})
}
