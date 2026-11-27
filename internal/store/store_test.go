package store

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
)

func b(ss ...string) [][]byte {
	out := make([][]byte, len(ss))
	for i, s := range ss {
		out[i] = []byte(s)
	}
	return out
}

type clock struct{ ms int64 }

func newTestStore() (*Store, *clock) {
	s := New()
	c := &clock{ms: 1_000_000}
	s.Now = func() int64 { return c.ms }
	return s, c
}

func run(t *testing.T, s *Store, args ...string) any {
	t.Helper()
	r, ok := s.Exec(b(args...))
	if !ok {
		t.Fatalf("unknown command %v", args)
	}
	return r
}

func str(v any) string {
	switch x := v.(type) {
	case []byte:
		return string(x)
	case nil:
		return "(nil)"
	case error:
		return "ERR:" + x.Error()
	default:
		return fmt.Sprint(x)
	}
}

func TestStringsBasics(t *testing.T) {
	s, _ := newTestStore()
	cases := [][2]any{
		{[]string{"GET", "k"}, "(nil)"},
		{[]string{"SET", "k", "v"}, "OK"},
		{[]string{"GET", "k"}, "v"},
		{[]string{"SET", "k", "w", "NX"}, "(nil)"},
		{[]string{"SET", "k2", "w", "XX"}, "(nil)"},
		{[]string{"APPEND", "k", "123"}, "4"},
		{[]string{"STRLEN", "k"}, "4"},
		{[]string{"INCR", "n"}, "1"},
		{[]string{"INCRBY", "n", "41"}, "42"},
		{[]string{"DECRBY", "n", "2"}, "40"},
		{[]string{"INCR", "k"}, "ERR:ERR value is not an integer or out of range"},
		{[]string{"MSET", "a", "1", "b", "2"}, "OK"},
		{[]string{"EXISTS", "a", "b", "zz"}, "2"},
		{[]string{"DEL", "a", "b", "zz"}, "2"},
		{[]string{"TYPE", "k"}, "string"},
		{[]string{"TYPE", "zz"}, "none"},
		{[]string{"SET", "k"}, "ERR:ERR wrong number of arguments for 'set' command"},
		{[]string{"SET", "k", "v", "EX", "0"}, "ERR:ERR invalid expire time in 'set' command"},
		{[]string{"SET", "k", "v", "BOGUS"}, "ERR:ERR syntax error"},
	}
	for _, c := range cases {
		if got := str(run(t, s, c[0].([]string)...)); got != c[1] {
			t.Errorf("%v: got %q want %q", c[0], got, c[1])
		}
	}
}

func TestIncrOverflow(t *testing.T) {
	s, _ := newTestStore()
	run(t, s, "SET", "n", "9223372036854775807")
	if _, ok := run(t, s, "INCR", "n").(error); !ok {
		t.Fatal("expected overflow error")
	}
}

func TestExpiryLazyAndTTL(t *testing.T) {
	s, c := newTestStore()
	run(t, s, "SET", "k", "v", "PX", "1500")
	if got := run(t, s, "PTTL", "k"); got != int64(1500) {
		t.Fatalf("pttl %v", got)
	}
	if got := run(t, s, "TTL", "k"); got != int64(2) { // rounds like Redis
		t.Fatalf("ttl %v", got)
	}
	c.ms += 1499
	if str(run(t, s, "GET", "k")) != "v" {
		t.Fatal("expired too early")
	}
	c.ms += 1
	if run(t, s, "GET", "k") != nil {
		t.Fatal("should be expired at exactly the deadline")
	}
	if run(t, s, "TTL", "k") != int64(-2) || s.ExpiredKeys.Load() != 1 {
		t.Fatal("expired key should be gone and counted")
	}
}

func TestExpireCommands(t *testing.T) {
	s, c := newTestStore()
	run(t, s, "SET", "k", "v")
	if run(t, s, "TTL", "k") != int64(-1) {
		t.Fatal("no ttl expected")
	}
	run(t, s, "EXPIRE", "k", "10")
	run(t, s, "PERSIST", "k")
	c.ms += 20_000
	if str(run(t, s, "GET", "k")) != "v" {
		t.Fatal("PERSIST should remove the ttl")
	}
	run(t, s, "SET", "k", "v", "EX", "5")
	run(t, s, "SET", "k", "v2", "KEEPTTL")
	if run(t, s, "TTL", "k") != int64(5) {
		t.Fatal("KEEPTTL should keep ttl")
	}
	run(t, s, "SET", "k", "v3")
	if run(t, s, "TTL", "k") != int64(-1) {
		t.Fatal("plain SET clears ttl")
	}
	if run(t, s, "EXPIRE", "k", "-1") != int64(1) || run(t, s, "EXISTS", "k") != int64(0) {
		t.Fatal("negative EXPIRE deletes the key")
	}
}

func TestActiveExpiryFreesUnreadKeys(t *testing.T) {
	s, c := newTestStore()
	for i := 0; i < 5000; i++ {
		run(t, s, "SET", fmt.Sprint("tmp:", i), "x", "PX", "100")
	}
	for i := 0; i < 100; i++ {
		run(t, s, "SET", fmt.Sprint("keep:", i), "x")
	}
	c.ms += 200
	for i := 0; i < 50 && s.Len() > 100; i++ {
		s.ActiveExpire(1e9)
	}
	if s.Len() != 100 {
		t.Fatalf("active expiry should reclaim keys nobody reads; %d keys left", s.Len())
	}
}

func TestLists(t *testing.T) {
	s, _ := newTestStore()
	run(t, s, "RPUSH", "q", "a", "b", "c")
	run(t, s, "LPUSH", "q", "y", "z") // LPUSH pushes one at a time: z ends up first
	if got := run(t, s, "LRANGE", "q", "0", "-1").([][]byte); fmt.Sprintf("%s", got) != "[z y a b c]" {
		t.Fatalf("lrange %s", got)
	}
	if str(run(t, s, "LINDEX", "q", "-1")) != "c" || run(t, s, "LLEN", "q") != int64(5) {
		t.Fatal("lindex/llen")
	}
	if str(run(t, s, "RPOP", "q")) != "c" || str(run(t, s, "LPOP", "q")) != "z" {
		t.Fatal("pop")
	}
	if got := run(t, s, "LPOP", "q", "10").([][]byte); len(got) != 3 {
		t.Fatalf("lpop count %s", got)
	}
	if run(t, s, "EXISTS", "q") != int64(0) {
		t.Fatal("empty list should be deleted")
	}
	run(t, s, "SET", "s", "x")
	if run(t, s, "LPUSH", "s", "a") != ErrWrongType || run(t, s, "GET", "q") != nil {
		t.Fatal("type checks")
	}
}

func TestDequeGrowsAndWraps(t *testing.T) {
	d := &Deque{}
	var ref []string
	r := rand.New(rand.NewSource(1))
	for i := 0; i < 10_000; i++ {
		v := fmt.Sprint(i)
		switch r.Intn(4) {
		case 0:
			d.PushFront([]byte(v))
			ref = append([]string{v}, ref...)
		case 1:
			d.PushBack([]byte(v))
			ref = append(ref, v)
		case 2:
			got, ok := d.PopFront()
			if ok != (len(ref) > 0) || (ok && string(got) != ref[0]) {
				t.Fatal("popfront mismatch")
			}
			if ok {
				ref = ref[1:]
			}
		case 3:
			got, ok := d.PopBack()
			if ok != (len(ref) > 0) || (ok && string(got) != ref[len(ref)-1]) {
				t.Fatal("popback mismatch")
			}
			if ok {
				ref = ref[:len(ref)-1]
			}
		}
	}
	if d.Len() != len(ref) {
		t.Fatal("length mismatch")
	}
}

func TestGlob(t *testing.T) {
	cases := []struct {
		pat, s string
		ok     bool
	}{
		{"*", "anything", true}, {"user:*", "user:42", true}, {"user:*", "order:1", false},
		{"h?llo", "hello", true}, {"h?llo", "hllo", false}, {"h[ae]llo", "hallo", true},
		{"h[^e]llo", "hello", false}, {"h[a-c]llo", "hbllo", true}, {"a\\*b", "a*b", true},
		{"a\\*b", "axb", false}, {"*:*:*", "a:b:c", true}, {"", "", true},
	}
	for _, c := range cases {
		if Glob([]byte(c.pat), []byte(c.s)) != c.ok {
			t.Errorf("Glob(%q, %q) != %v", c.pat, c.s, c.ok)
		}
	}
}

// Run with -race. 50 goroutines x 1000 INCRs on one key must give exactly 50,000: proves the shard
// lock makes read-modify-write atomic. Multi-key commands on random shards must never deadlock.
func TestConcurrentIncrAndMultiKey(t *testing.T) {
	s := New()
	var wg sync.WaitGroup
	for g := 0; g < 50; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(g)))
			for i := 0; i < 1000; i++ {
				s.Exec(b("INCR", "counter"))
				a, c := fmt.Sprint("k", r.Intn(200)), fmt.Sprint("k", r.Intn(200))
				s.Exec(b("MSET", a, "1", c, "2"))
				s.Exec(b("DEL", c, a))
			}
		}(g)
	}
	wg.Wait()
	if got, _ := s.Exec(b("GET", "counter")); str(got) != "50000" {
		t.Fatalf("lost updates: counter=%s", str(got))
	}
}
