package aof

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/devrishh/tinyredis/internal/store"
)

func b(ss ...string) [][]byte {
	out := make([][]byte, len(ss))
	for i, s := range ss {
		out[i] = []byte(s)
	}
	return out
}

// dump renders a store's full state (values + absolute expiry) for comparison.
func dump(s *store.Store) string {
	var lines []string
	cur := ""
	_ = s.Snapshot(func(args ...[]byte) error {
		parts := make([]string, len(args))
		for i, a := range args {
			parts[i] = string(a)
		}
		line := strings.Join(parts, " ")
		if parts[0] == "PEXPIREAT" {
			cur += " | " + line
			lines[len(lines)-1] = cur
			return nil
		}
		cur = line
		lines = append(lines, cur)
		return nil
	})
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

func replayInto(t *testing.T, path string, now func() int64) *store.Store {
	t.Helper()
	s := store.New()
	s.Now = now
	s.SetLoading(true)
	_, _, err := Load(path, func(args [][]byte) error {
		if r, ok := s.Exec(args); !ok {
			return fmt.Errorf("unknown %s", args[0])
		} else if e, isErr := r.(error); isErr {
			return e
		}
		return nil
	})
	s.SetLoading(false)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// The core persistence property: replaying the AOF reproduces exactly the live state, even when the
// workload mixes relative TTLs, INCRs, lists and keys that expire *while the server is running*,
// and the replay happens much later (when every TTL-ed key would look expired by wall clock).
func TestReplayReproducesStateExactly(t *testing.T) {
	for seed := int64(0); seed < 20; seed++ {
		dir := t.TempDir()
		path := filepath.Join(dir, "a.aof")
		a, err := Open(path, No)
		if err != nil {
			t.Fatal(err)
		}
		clock := int64(1_000_000)
		live := store.New()
		live.Now = func() int64 { return clock }
		live.SetLogger(a)

		r := rand.New(rand.NewSource(seed))
		key := func() string { return fmt.Sprint("k", r.Intn(30)) }
		for i := 0; i < 2000; i++ {
			clock += int64(r.Intn(50))
			var cmd [][]byte
			switch r.Intn(11) {
			case 0:
				cmd = b("SET", key(), fmt.Sprint(r.Intn(100)))
			case 1:
				cmd = b("SET", key(), "v", "PX", fmt.Sprint(1+r.Intn(500)))
			case 2:
				cmd = b("INCR", key())
			case 3:
				cmd = b("DEL", key(), key())
			case 4:
				cmd = b("PEXPIRE", key(), fmt.Sprint(r.Intn(400)-50))
			case 5:
				cmd = b("RPUSH", key(), "x", "y")
			case 6:
				cmd = b("LPOP", key())
			case 7:
				cmd = b("GET", key()) // reads can trigger lazy expiry, which must be logged as DEL
			case 8:
				cmd = b("APPEND", key(), "z")
			case 9:
				cmd = b("PERSIST", key())
			case 10:
				live.ActiveExpire(1e9)
				continue
			}
			live.Exec(cmd)
		}
		a.Close()

		// replay "much later": wall clock is irrelevant while loading
		replayed := replayInto(t, path, func() int64 { return clock })
		if got, want := dump(replayed), dump(live); got != want {
			t.Fatalf("seed %d: replay diverged\nwant:\n%s\n\ngot:\n%s", seed, want, got)
		}
	}
}

func TestTruncatedTailIsRepaired(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.aof")
	a, _ := Open(path, Always)
	a.Append(b("SET", "a", "1")...)
	a.Append(b("SET", "b", "2")...)
	a.Close()
	full, _ := os.ReadFile(path)
	for cut := 1; cut < 20; cut++ { // chop the file at every byte inside the last command
		os.WriteFile(path, full[:len(full)-cut], 0o644)
		n, repaired, err := Load(path, func([][]byte) error { return nil })
		if err != nil || !repaired || n != 1 {
			t.Fatalf("cut %d: n=%d repaired=%v err=%v", cut, n, repaired, err)
		}
		if st, _ := os.Stat(path); st.Size() != int64(len(full)/2) {
			t.Fatalf("cut %d: file should be truncated to the last whole command", cut)
		}
	}
}

func TestCorruptionInTheMiddleIsAnError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.aof")
	os.WriteFile(path, []byte("*1\r\n$4\r\nPING\r\nGARBAGE\r\n*1\r\n$4\r\nPING\r\n"), 0o644)
	if _, _, err := Load(path, func(args [][]byte) error {
		if string(args[0]) != "PING" {
			return fmt.Errorf("bad command %q", args[0])
		}
		return nil
	}); err == nil {
		t.Fatal("garbage in the middle must not be silently skipped")
	}
}

func TestRewriteCompactsAndPreservesState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.aof")
	a, _ := Open(path, No)
	s := store.New()
	s.SetLogger(a)
	for i := 0; i < 1000; i++ {
		s.Exec(b("INCR", "counter"))
	}
	s.Exec(b("SET", "t", "v", "EX", "100"))
	s.Exec(b("RPUSH", "l", "a", "b"))
	a.Flush()
	before := a.Size
	if err := Rewrite(a, s); err != nil {
		t.Fatal(err)
	}
	s.Exec(b("INCR", "counter")) // writes after the rewrite go to the new file
	a.Close()
	if a.Size >= before/10 {
		t.Fatalf("rewrite should shrink 1000 INCRs: %d -> %d bytes", before, a.Size)
	}
	if got, want := dump(replayInto(t, path, s.Now)), dump(s); got != want {
		t.Fatalf("after rewrite\nwant %s\ngot  %s", want, got)
	}
}

// Writers take shard locks then the AOF lock (store.Exec logs while holding shard locks).
// A rewrite must take them in the SAME order or the two can deadlock. Found while reviewing lock order.
func TestRewriteUnderConcurrentWritesDoesNotDeadlock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.aof")
	a, _ := Open(path, No)
	s := store.New()
	s.SetLogger(a)
	stop := make(chan struct{})
	done := make(chan struct{})
	for g := 0; g < 8; g++ {
		go func(g int) {
			for i := 0; ; i++ {
				select {
				case <-stop:
					done <- struct{}{}
					return
				default:
					s.Exec(b("INCR", fmt.Sprint("k", (g*7+i)%100)))
				}
			}
		}(g)
	}
	finished := make(chan error)
	go func() {
		for i := 0; i < 50; i++ {
			if err := Rewrite(a, s); err != nil {
				finished <- err
				return
			}
		}
		finished <- nil
	}()
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("deadlock: rewrite and writers are waiting on each other")
	}
	close(stop)
	for g := 0; g < 8; g++ {
		<-done
	}
	a.Close()
	if got, want := dump(replayInto(t, path, s.Now)), dump(s); got != want {
		t.Fatal("state diverged after concurrent rewrites")
	}
}
