// Package store is the in-memory keyspace: a sharded hash map with per-key expiry.
//
// Concurrency model: real Redis is single-threaded. Here each client gets its own goroutine and the
// keyspace is split into 64 shards, each with its own mutex, so commands on different keys run in
// parallel. Multi-key commands lock every shard they touch in ascending order (no deadlocks).
//
// Expiry is the same two-part scheme Redis uses:
//   - lazy:   every read checks the key's deadline and deletes it if it has passed
//   - active: a background loop samples keys that have a TTL and deletes expired ones, so keys nobody
//     reads again still get freed
package store

import (
	"hash/fnv"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const NumShards = 64

type Kind uint8

const (
	KindString Kind = iota
	KindList
)

type entry struct {
	kind     Kind
	str      []byte
	list     *Deque
	expireAt int64 // unix milliseconds; 0 = no expiry
}

type shard struct {
	mu      sync.Mutex
	data    map[string]*entry
	expires map[string]struct{} // keys that have a TTL: what active expiry samples from
}

// Logger receives every successful write, already rewritten into a deterministic form
// (relative TTLs become absolute PEXPIREAT, INCR becomes SET). It is called while the
// affected shards are still locked, so the log order always matches the apply order.
type Logger interface {
	Append(args ...[]byte) error
}

type Store struct {
	shards  [NumShards]shard
	Now     func() int64 // ms; swappable for tests
	logger  Logger
	loading atomic.Bool // true while replaying the AOF: expiry is not evaluated, nothing is logged

	ExpiredKeys atomic.Int64
	Commands    atomic.Int64
}

func New() *Store {
	s := &Store{Now: func() int64 { return time.Now().UnixMilli() }}
	for i := range s.shards {
		s.shards[i].data = make(map[string]*entry)
		s.shards[i].expires = make(map[string]struct{})
	}
	return s
}

func (s *Store) SetLogger(l Logger) { s.logger = l }
func (s *Store) SetLoading(b bool)  { s.loading.Store(b) }

func shardOf(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() % NumShards)
}

// lockKeys locks the shards owning keys in ascending order and returns the unlock function.
func (s *Store) lockKeys(keys []string) func() {
	idx := make([]int, 0, len(keys))
	seen := map[int]bool{}
	for _, k := range keys {
		i := shardOf(k)
		if !seen[i] {
			seen[i] = true
			idx = append(idx, i)
		}
	}
	sort.Ints(idx)
	for _, i := range idx {
		s.shards[i].mu.Lock()
	}
	return func() {
		for j := len(idx) - 1; j >= 0; j-- {
			s.shards[idx[j]].mu.Unlock()
		}
	}
}

func (s *Store) lockAll() func() {
	for i := range s.shards {
		s.shards[i].mu.Lock()
	}
	return func() {
		for i := NumShards - 1; i >= 0; i-- {
			s.shards[i].mu.Unlock()
		}
	}
}

// tx is the view a command gets of the keyspace. Callers must hold the relevant shard locks.
type tx struct {
	s    *Store
	logs [][][]byte
}

func (t *tx) log(args ...[]byte) { t.logs = append(t.logs, args) }

func (t *tx) expired(e *entry) bool {
	return e.expireAt != 0 && !t.s.loading.Load() && e.expireAt <= t.s.Now()
}

func (t *tx) lookup(key string) *entry {
	sh := &t.s.shards[shardOf(key)]
	e, ok := sh.data[key]
	if !ok {
		return nil
	}
	if t.expired(e) {
		t.remove(key)
		t.s.ExpiredKeys.Add(1)
		t.log([]byte("DEL"), []byte(key)) // so the AOF never depends on wall-clock time during replay
		return nil
	}
	return e
}

func (t *tx) put(key string, e *entry) {
	sh := &t.s.shards[shardOf(key)]
	sh.data[key] = e
	if e.expireAt != 0 {
		sh.expires[key] = struct{}{}
	} else {
		delete(sh.expires, key)
	}
}

func (t *tx) setExpire(key string, e *entry, at int64) {
	e.expireAt = at
	sh := &t.s.shards[shardOf(key)]
	if at != 0 {
		sh.expires[key] = struct{}{}
	} else {
		delete(sh.expires, key)
	}
}

func (t *tx) remove(key string) bool {
	sh := &t.s.shards[shardOf(key)]
	if _, ok := sh.data[key]; !ok {
		return false
	}
	delete(sh.data, key)
	delete(sh.expires, key)
	return true
}

// ActiveExpire runs Redis's adaptive sampling loop on every shard once:
// sample up to 20 keys with a TTL, delete the expired ones, and repeat while more than 25% of the
// sample was expired (lots of garbage) - but stop after `budget` so clients aren't starved.
func (s *Store) ActiveExpire(budget time.Duration) int {
	deadline := time.Now().Add(budget)
	total := 0
	for i := range s.shards {
		sh := &s.shards[i]
		for {
			sh.mu.Lock()
			t := &tx{s: s}
			sampled, expired := 0, 0
			for k := range sh.expires { // Go map iteration order is randomised: a cheap random sample
				if sampled == 20 {
					break
				}
				sampled++
				if t.lookup(k) == nil {
					expired++
				}
			}
			t.flushLogs()
			sh.mu.Unlock()
			total += expired
			if sampled == 0 || expired*4 <= sampled || time.Now().After(deadline) {
				break
			}
		}
	}
	return total
}

// StartActiveExpiry runs ActiveExpire every interval until stop is closed.
func (s *Store) StartActiveExpiry(interval time.Duration, stop <-chan struct{}) {
	go func() {
		tick := time.NewTicker(interval)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				s.ActiveExpire(interval / 4)
			}
		}
	}()
}

func (t *tx) flushLogs() {
	if t.s.logger == nil || t.s.loading.Load() {
		return
	}
	for _, args := range t.logs {
		_ = t.s.logger.Append(args...)
	}
}

// Locked runs fn while holding every shard lock (stop-the-world).
func (s *Store) Locked(fn func()) {
	unlock := s.lockAll()
	defer unlock()
	fn()
}

// Snapshot calls emit with commands that recreate the current keyspace, consistently.
func (s *Store) Snapshot(emit func(args ...[]byte) error) (err error) {
	s.Locked(func() { err = s.SnapshotLocked(emit) })
	return err
}

// SnapshotLocked is Snapshot for callers that already hold every shard lock (see Locked).
func (s *Store) SnapshotLocked(emit func(args ...[]byte) error) error {
	now := s.Now()
	for i := range s.shards {
		for k, e := range s.shards[i].data {
			if e.expireAt != 0 && e.expireAt <= now {
				continue
			}
			var err error
			switch e.kind {
			case KindString:
				err = emit([]byte("SET"), []byte(k), e.str)
			case KindList:
				args := [][]byte{[]byte("RPUSH"), []byte(k)}
				args = append(args, e.list.Slice()...)
				err = emit(args...)
			}
			if err == nil && e.expireAt != 0 {
				err = emit([]byte("PEXPIREAT"), []byte(k), itob(e.expireAt))
			}
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Store) Len() int {
	unlock := s.lockAll()
	defer unlock()
	n := 0
	for i := range s.shards {
		n += len(s.shards[i].data)
	}
	return n
}
