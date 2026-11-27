// Package aof is the append-only file: every write command is appended in RESP format, and on startup
// the file is replayed to rebuild the keyspace.
//
// fsync policies (same trade-off Redis offers):
//
//	always   - fsync after every write. Lose nothing on power loss. Slowest.
//	everysec - write() immediately, fsync once a second. Lose at most ~1s on power loss,
//	           nothing if only the process crashes. The default.
//	no       - let the OS decide when to flush. Fastest, least safe.
package aof

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/devrishh/tinyredis/internal/resp"
)

type Policy string

const (
	Always   Policy = "always"
	EverySec Policy = "everysec"
	No       Policy = "no"
)

type AOF struct {
	mu     sync.Mutex
	path   string
	f      *os.File
	policy Policy
	buf    []byte // commands appended since the last Flush (group commit)
	dirty  bool   // written to the OS but not yet fsynced
	stop   chan struct{}
	done   chan struct{}
	Size   int64
}

func Open(path string, policy Policy) (*AOF, error) {
	switch policy {
	case Always, EverySec, No:
	default:
		return nil, fmt.Errorf("unknown fsync policy %q", policy)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	st, _ := f.Stat()
	a := &AOF{path: path, f: f, policy: policy, stop: make(chan struct{}), done: make(chan struct{}), Size: st.Size()}
	go a.syncLoop()
	return a, nil
}

func (a *AOF) syncLoop() {
	defer close(a.done)
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-a.stop:
			return
		case <-t.C:
			// background writes (active expiry) have no client to trigger a Flush, so flush here too
			a.mu.Lock()
			_ = a.flushLocked()
			if a.policy == EverySec && a.dirty {
				_ = a.f.Sync()
				a.dirty = false
			}
			a.mu.Unlock()
		}
	}
}

// Append implements store.Logger. It only buffers: no syscall. It runs while the caller holds shard
// locks, so it must be cheap.
func (a *AOF) Append(args ...[]byte) error {
	a.mu.Lock()
	a.buf = resp.AppendCommand(a.buf, args...)
	a.mu.Unlock()
	return nil
}

// Flush writes everything buffered with one write() call (and fsyncs under "always").
// The server calls it right before sending replies, so a client never gets "OK" for a write that
// isn't in the OS yet - the same guarantee as one write per command, at a fraction of the syscalls.
func (a *AOF) Flush() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.flushLocked()
}

func (a *AOF) flushLocked() error {
	if len(a.buf) == 0 {
		return nil
	}
	n, err := a.f.Write(a.buf)
	a.Size += int64(n)
	a.buf = a.buf[:0]
	if err != nil {
		return err
	}
	if a.policy == Always {
		return a.f.Sync()
	}
	a.dirty = true
	return nil
}

func (a *AOF) Close() error {
	close(a.stop)
	<-a.done
	a.mu.Lock()
	defer a.mu.Unlock()
	err := a.flushLocked()
	_ = a.f.Sync()
	if cerr := a.f.Close(); err == nil {
		err = cerr
	}
	return err
}

// Load replays path through exec. If the last command was cut off by a crash mid-write, the
// partial tail is truncated away (Redis's aof-load-truncated) and loading succeeds.
// Returns the number of commands replayed and whether a truncated tail was repaired.
func Load(path string, exec func(args [][]byte) error) (n int, repaired bool, err error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	defer f.Close()
	cr := &countingReader{r: f}
	r := bufio.NewReaderSize(cr, 64*1024)
	var good int64
	for {
		args, rerr := resp.ReadCommand(r)
		consumed := cr.n - int64(r.Buffered())
		if rerr == io.EOF && consumed == good {
			return n, false, nil // clean end: stopped exactly after the last whole command
		}
		if rerr != nil {
			// EOF *after* consuming part of a command (e.g. cut right after a "$3\r\n" header) is a torn
			// write, not a clean end. Treating it as clean would leave the fragment in place and the next
			// append would glue onto it, corrupting the file. Found by TestTruncatedTailIsRepaired.
			if errors.Is(rerr, io.EOF) || errors.Is(rerr, io.ErrUnexpectedEOF) {
				if terr := f.Truncate(good); terr != nil {
					return n, false, terr
				}
				return n, true, nil
			}
			return n, false, fmt.Errorf("aof corrupt at byte %d: %w", good, rerr)
		}
		if len(args) == 0 {
			continue
		}
		if e := exec(args); e != nil {
			return n, false, fmt.Errorf("replaying command %d (%s): %w", n+1, args[0], e)
		}
		n++
		good = cr.n - int64(r.Buffered())
	}
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// Rewrite compacts the log: writes a fresh file containing only the commands needed to rebuild the
// current state (via snapshot), fsyncs it, and atomically renames it over the old file.
//
// LOCK ORDER: the caller must already hold every store shard lock (store.Locked), and Rewrite takes
// the AOF lock second - the same order writers use (shard lock, then Append). Taking the AOF lock
// first deadlocks against concurrent writers; TestRewriteUnderConcurrentWritesDoesNotDeadlock.
func (a *AOF) Rewrite(snapshot func(emit func(args ...[]byte) error) error) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.buf = a.buf[:0] // already-applied commands: the snapshot below includes their effects
	tmp := filepath.Join(filepath.Dir(a.path), "temp-rewrite.aof")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(f, 256*1024)
	var size int64
	err = snapshot(func(args ...[]byte) error {
		b := resp.EncodeCommand(args...)
		size += int64(len(b))
		_, err := w.Write(b)
		return err
	})
	if err == nil {
		err = w.Flush()
	}
	if err == nil {
		err = f.Sync()
	}
	f.Close()
	if err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, a.path); err != nil { // atomic on POSIX: readers see old or new, never half
		return err
	}
	_ = a.f.Close()
	a.f, err = os.OpenFile(a.path, os.O_WRONLY|os.O_APPEND, 0o644)
	a.Size = size
	return err
}
