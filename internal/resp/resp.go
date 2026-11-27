// Package resp implements the Redis Serialization Protocol (RESP2) used by redis-cli and every Redis client.
//
// Requests are arrays of bulk strings:   *2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n
// We also accept "inline" commands (plain text lines like `PING`), which is what telnet / nc send.
package resp

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
)

const (
	maxBulkLen  = 512 * 1024 * 1024 // same limit as Redis: 512 MB per string
	maxArrayLen = 1024 * 1024
)

var ErrProtocol = errors.New("protocol error")

// ReadCommand reads one client request and returns its arguments.
func ReadCommand(r *bufio.Reader) ([][]byte, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 {
		return nil, nil // empty inline command: ignore
	}
	if line[0] != '*' {
		return splitInline(line), nil
	}
	n, err := strconv.Atoi(string(line[1:]))
	if err != nil || n < 0 || n > maxArrayLen {
		return nil, fmt.Errorf("%w: invalid multibulk length", ErrProtocol)
	}
	args := make([][]byte, 0, n)
	for i := 0; i < n; i++ {
		hdr, err := readLine(r)
		if err != nil {
			return nil, err
		}
		if len(hdr) == 0 || hdr[0] != '$' {
			return nil, fmt.Errorf("%w: expected '$', got %q", ErrProtocol, hdr)
		}
		size, err := strconv.Atoi(string(hdr[1:]))
		if err != nil || size < 0 || size > maxBulkLen {
			return nil, fmt.Errorf("%w: invalid bulk length", ErrProtocol)
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		if buf[size] != '\r' || buf[size+1] != '\n' {
			return nil, fmt.Errorf("%w: bulk string not terminated by CRLF", ErrProtocol)
		}
		args = append(args, buf[:size])
	}
	return args, nil
}

func readLine(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadSlice('\n')
	if err == bufio.ErrBufferFull {
		return nil, fmt.Errorf("%w: line too long", ErrProtocol)
	}
	if err != nil {
		return nil, err
	}
	line = line[:len(line)-1]
	if len(line) > 0 && line[len(line)-1] == '\r' {
		line = line[:len(line)-1]
	}
	out := make([]byte, len(line)) // ReadSlice's buffer is reused by the next read: copy
	copy(out, line)
	return out, nil
}

func splitInline(line []byte) [][]byte {
	var args [][]byte
	start := -1
	for i, c := range line {
		if c == ' ' || c == '\t' {
			if start >= 0 {
				args = append(args, line[start:i])
				start = -1
			}
		} else if start < 0 {
			start = i
		}
	}
	if start >= 0 {
		args = append(args, line[start:])
	}
	return args
}

// ---------------------------------------------------------------- replies

type Writer struct{ *bufio.Writer }

func NewWriter(w io.Writer) *Writer { return &Writer{bufio.NewWriterSize(w, 64*1024)} }

func (w *Writer) Simple(s string)   { w.WriteString("+" + s + "\r\n") }
func (w *Writer) Error(s string)    { w.WriteString("-" + s + "\r\n") }
func (w *Writer) Int(n int64)       { w.WriteString(":" + strconv.FormatInt(n, 10) + "\r\n") }
func (w *Writer) Null()             { w.WriteString("$-1\r\n") }
func (w *Writer) NullArray()        { w.WriteString("*-1\r\n") }
func (w *Writer) ArrayHeader(n int) { w.WriteString("*" + strconv.Itoa(n) + "\r\n") }

func (w *Writer) Bulk(b []byte) {
	w.WriteString("$" + strconv.Itoa(len(b)) + "\r\n")
	w.Write(b)
	w.WriteString("\r\n")
}

// Value writes any reply value produced by the command layer.
func (w *Writer) Value(v any) {
	switch x := v.(type) {
	case nil:
		w.Null()
	case string:
		w.Simple(x)
	case []byte:
		w.Bulk(x)
	case int64:
		w.Int(x)
	case int:
		w.Int(int64(x))
	case error:
		w.Error(x.Error())
	case [][]byte:
		w.ArrayHeader(len(x))
		for _, b := range x {
			if b == nil {
				w.Null()
			} else {
				w.Bulk(b)
			}
		}
	case []any:
		w.ArrayHeader(len(x))
		for _, e := range x {
			w.Value(e)
		}
	default:
		w.Error(fmt.Sprintf("ERR internal: cannot encode %T", v))
	}
}

// EncodeCommand serialises args as a RESP array (used for the append-only file and by tests).
func EncodeCommand(args ...[]byte) []byte { return AppendCommand(nil, args...) }

// AppendCommand appends the RESP encoding of args to buf.
func AppendCommand(buf []byte, args ...[]byte) []byte {
	buf = append(buf, '*')
	buf = strconv.AppendInt(buf, int64(len(args)), 10)
	buf = append(buf, '\r', '\n')
	for _, a := range args {
		buf = append(buf, '$')
		buf = strconv.AppendInt(buf, int64(len(a)), 10)
		buf = append(buf, '\r', '\n')
		buf = append(buf, a...)
		buf = append(buf, '\r', '\n')
	}
	return buf
}
