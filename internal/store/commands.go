package store

import (
	"bytes"
	"errors"
	"math"
	"strconv"
	"strings"
)

var (
	ErrWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	ErrNotInt    = errors.New("ERR value is not an integer or out of range")
	ErrSyntax    = errors.New("ERR syntax error")
)

type cmdFn func(t *tx, a [][]byte) any

// command mirrors Redis's command table: arity > 0 means exact, < 0 means "at least |arity|".
// first/last/step say which arguments are keys, so the dispatcher can lock the right shards.
type command struct {
	arity             int
	first, last, step int
	all               bool // needs the whole keyspace (KEYS, FLUSHALL)
	fn                cmdFn
}

var table map[string]command

func init() {
	table = map[string]command{
		"PING":      {-1, 0, 0, 0, false, cmdPing},
		"ECHO":      {2, 0, 0, 0, false, func(t *tx, a [][]byte) any { return a[1] }},
		"SET":       {-3, 1, 1, 1, false, cmdSet},
		"GET":       {2, 1, 1, 1, false, cmdGet},
		"DEL":       {-2, 1, -1, 1, false, cmdDel},
		"EXISTS":    {-2, 1, -1, 1, false, cmdExists},
		"INCR":      {2, 1, 1, 1, false, func(t *tx, a [][]byte) any { return incrBy(t, a[1], 1) }},
		"DECR":      {2, 1, 1, 1, false, func(t *tx, a [][]byte) any { return incrBy(t, a[1], -1) }},
		"INCRBY":    {3, 1, 1, 1, false, cmdIncrBy(1)},
		"DECRBY":    {3, 1, 1, 1, false, cmdIncrBy(-1)},
		"APPEND":    {3, 1, 1, 1, false, cmdAppend},
		"STRLEN":    {2, 1, 1, 1, false, cmdStrlen},
		"MGET":      {-2, 1, -1, 1, false, cmdMget},
		"MSET":      {-3, 1, -1, 2, false, cmdMset},
		"EXPIRE":    {3, 1, 1, 1, false, cmdExpire(1000, false)},
		"PEXPIRE":   {3, 1, 1, 1, false, cmdExpire(1, false)},
		"EXPIREAT":  {3, 1, 1, 1, false, cmdExpire(1000, true)},
		"PEXPIREAT": {3, 1, 1, 1, false, cmdExpire(1, true)},
		"TTL":       {2, 1, 1, 1, false, cmdTTL(1000)},
		"PTTL":      {2, 1, 1, 1, false, cmdTTL(1)},
		"PERSIST":   {2, 1, 1, 1, false, cmdPersist},
		"TYPE":      {2, 1, 1, 1, false, cmdType},
		"KEYS":      {2, 0, 0, 0, true, cmdKeys},
		"DBSIZE":    {1, 0, 0, 0, true, cmdDBSize},
		"FLUSHALL":  {-1, 0, 0, 0, true, cmdFlushAll},
		"LPUSH":     {-3, 1, 1, 1, false, cmdPush(true)},
		"RPUSH":     {-3, 1, 1, 1, false, cmdPush(false)},
		"LPOP":      {-2, 1, 1, 1, false, cmdPop(true)},
		"RPOP":      {-2, 1, 1, 1, false, cmdPop(false)},
		"LLEN":      {2, 1, 1, 1, false, cmdLLen},
		"LRANGE":    {4, 1, 1, 1, false, cmdLRange},
		"LINDEX":    {3, 1, 1, 1, false, cmdLIndex},
	}
}

// Exec runs one command. ok=false means the command name is unknown to the store
// (the server layer handles connection-level commands like INFO and QUIT).
func (s *Store) Exec(args [][]byte) (reply any, ok bool) {
	name := strings.ToUpper(string(args[0]))
	c, found := table[name]
	if !found {
		return nil, false
	}
	s.Commands.Add(1)
	if (c.arity > 0 && len(args) != c.arity) || (c.arity < 0 && len(args) < -c.arity) {
		return errors.New("ERR wrong number of arguments for '" + strings.ToLower(name) + "' command"), true
	}
	var unlock func()
	switch {
	case c.all:
		unlock = s.lockAll()
	case c.first > 0:
		last := c.last
		if last < 0 {
			last = len(args) + last
		}
		keys := make([]string, 0, 4)
		for i := c.first; i <= last && i < len(args); i += c.step {
			keys = append(keys, string(args[i]))
		}
		unlock = s.lockKeys(keys)
	default:
		unlock = func() {}
	}
	t := &tx{s: s}
	reply = c.fn(t, args)
	t.flushLogs() // still under the shard locks: AOF order == apply order
	unlock()
	return reply, true
}

// ---------------------------------------------------------------- helpers

func itob(n int64) []byte { return strconv.AppendInt(nil, n, 10) }

func atoi(b []byte) (int64, error) {
	n, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		return 0, ErrNotInt
	}
	return n, nil
}

func upper(b []byte) string { return strings.ToUpper(string(b)) }

// ---------------------------------------------------------------- strings

func cmdPing(t *tx, a [][]byte) any {
	if len(a) > 1 {
		return a[1]
	}
	return "PONG"
}

func cmdSet(t *tx, a [][]byte) any {
	key, val := string(a[1]), a[2]
	var at int64
	var nx, xx, keep bool
	for i := 3; i < len(a); i++ {
		switch opt := upper(a[i]); opt {
		case "NX":
			nx = true
		case "XX":
			xx = true
		case "KEEPTTL":
			keep = true
		case "EX", "PX", "EXAT", "PXAT":
			if i+1 >= len(a) || at != 0 {
				return ErrSyntax
			}
			i++
			n, err := atoi(a[i])
			if err != nil {
				return err
			}
			if n <= 0 {
				return errors.New("ERR invalid expire time in 'set' command")
			}
			switch opt {
			case "EX":
				at = t.s.Now() + n*1000
			case "PX":
				at = t.s.Now() + n
			case "EXAT":
				at = n * 1000
			case "PXAT":
				at = n
			}
		default:
			return ErrSyntax
		}
	}
	if (nx && xx) || (keep && at != 0) {
		return ErrSyntax
	}
	old := t.lookup(key)
	if (nx && old != nil) || (xx && old == nil) {
		return nil
	}
	e := &entry{kind: KindString, str: val}
	if keep && old != nil {
		e.expireAt = old.expireAt
	}
	if at != 0 {
		e.expireAt = at
	}
	t.put(key, e)
	if keep {
		t.log([]byte("SET"), a[1], val, []byte("KEEPTTL"))
	} else {
		t.log([]byte("SET"), a[1], val)
	}
	if at != 0 {
		t.log([]byte("PEXPIREAT"), a[1], itob(at)) // absolute: replay later must expire at the same instant
	}
	return "OK"
}

func cmdGet(t *tx, a [][]byte) any {
	e := t.lookup(string(a[1]))
	if e == nil {
		return nil
	}
	if e.kind != KindString {
		return ErrWrongType
	}
	return e.str
}

func cmdDel(t *tx, a [][]byte) any {
	var n int64
	logged := [][]byte{[]byte("DEL")}
	for _, k := range a[1:] {
		if t.lookup(string(k)) != nil && t.remove(string(k)) {
			n++
			logged = append(logged, k)
		}
	}
	if n > 0 {
		t.log(logged...)
	}
	return n
}

func cmdExists(t *tx, a [][]byte) any {
	var n int64
	for _, k := range a[1:] {
		if t.lookup(string(k)) != nil {
			n++
		}
	}
	return n
}

func incrBy(t *tx, keyb []byte, delta int64) any {
	key := string(keyb)
	e := t.lookup(key)
	var cur int64
	if e != nil {
		if e.kind != KindString {
			return ErrWrongType
		}
		n, err := atoi(e.str)
		if err != nil {
			return err
		}
		cur = n
	}
	if (delta > 0 && cur > math.MaxInt64-delta) || (delta < 0 && cur < math.MinInt64-delta) {
		return errors.New("ERR increment or decrement would overflow")
	}
	cur += delta
	v := itob(cur)
	if e == nil {
		t.put(key, &entry{kind: KindString, str: v})
	} else {
		e.str = v
	}
	t.log([]byte("SET"), keyb, v, []byte("KEEPTTL")) // INCR is logged as its result: replay can't drift
	return cur
}

func cmdIncrBy(sign int64) cmdFn {
	return func(t *tx, a [][]byte) any {
		d, err := atoi(a[2])
		if err != nil {
			return err
		}
		if sign < 0 && d == math.MinInt64 {
			return errors.New("ERR decrement would overflow")
		}
		return incrBy(t, a[1], sign*d)
	}
}

func cmdAppend(t *tx, a [][]byte) any {
	key := string(a[1])
	e := t.lookup(key)
	if e == nil {
		t.put(key, &entry{kind: KindString, str: append([]byte(nil), a[2]...)})
		t.log(a...)
		return int64(len(a[2]))
	}
	if e.kind != KindString {
		return ErrWrongType
	}
	e.str = append(e.str, a[2]...)
	t.log(a...)
	return int64(len(e.str))
}

func cmdStrlen(t *tx, a [][]byte) any {
	e := t.lookup(string(a[1]))
	if e == nil {
		return int64(0)
	}
	if e.kind != KindString {
		return ErrWrongType
	}
	return int64(len(e.str))
}

func cmdMget(t *tx, a [][]byte) any {
	out := make([][]byte, 0, len(a)-1)
	for _, k := range a[1:] {
		e := t.lookup(string(k))
		if e == nil || e.kind != KindString {
			out = append(out, nil)
		} else {
			out = append(out, e.str)
		}
	}
	return out
}

func cmdMset(t *tx, a [][]byte) any {
	if len(a)%2 != 1 {
		return errors.New("ERR wrong number of arguments for 'mset' command")
	}
	for i := 1; i < len(a); i += 2 {
		t.put(string(a[i]), &entry{kind: KindString, str: a[i+1]})
	}
	t.log(a...)
	return "OK"
}

// ---------------------------------------------------------------- expiry

func cmdExpire(unitMs int64, absolute bool) cmdFn {
	return func(t *tx, a [][]byte) any {
		n, err := atoi(a[2])
		if err != nil {
			return err
		}
		key := string(a[1])
		e := t.lookup(key)
		if e == nil {
			return int64(0)
		}
		at := n * unitMs
		if !absolute {
			at += t.s.Now()
		}
		if at <= t.s.Now() && !t.s.loading.Load() {
			t.remove(key)
			t.log([]byte("DEL"), a[1])
			return int64(1)
		}
		t.setExpire(key, e, at)
		t.log([]byte("PEXPIREAT"), a[1], itob(at))
		return int64(1)
	}
}

func cmdTTL(unitMs int64) cmdFn {
	return func(t *tx, a [][]byte) any {
		e := t.lookup(string(a[1]))
		if e == nil {
			return int64(-2)
		}
		if e.expireAt == 0 {
			return int64(-1)
		}
		ms := e.expireAt - t.s.Now()
		if unitMs == 1 {
			return ms
		}
		return (ms + 500) / 1000 // Redis rounds to the nearest second
	}
}

func cmdPersist(t *tx, a [][]byte) any {
	e := t.lookup(string(a[1]))
	if e == nil || e.expireAt == 0 {
		return int64(0)
	}
	t.setExpire(string(a[1]), e, 0)
	t.log(a...)
	return int64(1)
}

func cmdType(t *tx, a [][]byte) any {
	e := t.lookup(string(a[1]))
	switch {
	case e == nil:
		return "none"
	case e.kind == KindList:
		return "list"
	default:
		return "string"
	}
}

// ---------------------------------------------------------------- keyspace

func cmdKeys(t *tx, a [][]byte) any {
	var out [][]byte
	for i := range t.s.shards {
		for k := range t.s.shards[i].data {
			if Glob(a[1], []byte(k)) && t.lookup(k) != nil {
				out = append(out, []byte(k))
			}
		}
	}
	if out == nil {
		out = [][]byte{}
	}
	return out
}

func cmdDBSize(t *tx, a [][]byte) any {
	var n int64
	for i := range t.s.shards {
		n += int64(len(t.s.shards[i].data))
	}
	return n
}

func cmdFlushAll(t *tx, a [][]byte) any {
	for i := range t.s.shards {
		t.s.shards[i].data = make(map[string]*entry)
		t.s.shards[i].expires = make(map[string]struct{})
	}
	t.log([]byte("FLUSHALL"))
	return "OK"
}

// Glob implements Redis-style pattern matching: * ? [abc] [a-z] [^a] and \ escapes.
func Glob(pat, s []byte) bool {
	for len(pat) > 0 {
		switch pat[0] {
		case '*':
			for len(pat) > 1 && pat[1] == '*' {
				pat = pat[1:]
			}
			if len(pat) == 1 {
				return true
			}
			for i := 0; i <= len(s); i++ {
				if Glob(pat[1:], s[i:]) {
					return true
				}
			}
			return false
		case '?':
			if len(s) == 0 {
				return false
			}
		case '[':
			if len(s) == 0 {
				return false
			}
			end := bytes.IndexByte(pat[1:], ']')
			if end < 0 {
				return false
			}
			class := pat[1 : end+1]
			neg := len(class) > 0 && class[0] == '^'
			if neg {
				class = class[1:]
			}
			match := false
			for i := 0; i < len(class); i++ {
				if i+2 < len(class) && class[i+1] == '-' {
					if s[0] >= class[i] && s[0] <= class[i+2] {
						match = true
					}
					i += 2
				} else if class[i] == s[0] {
					match = true
				}
			}
			if match == neg {
				return false
			}
			pat = pat[end+1:]
		case '\\':
			if len(pat) > 1 {
				pat = pat[1:]
			}
			fallthrough
		default:
			if len(s) == 0 || s[0] != pat[0] {
				return false
			}
		}
		pat, s = pat[1:], s[1:]
	}
	return len(s) == 0
}

// ---------------------------------------------------------------- lists

func cmdPush(front bool) cmdFn {
	return func(t *tx, a [][]byte) any {
		key := string(a[1])
		e := t.lookup(key)
		if e == nil {
			e = &entry{kind: KindList, list: &Deque{}}
			t.put(key, e)
		} else if e.kind != KindList {
			return ErrWrongType
		}
		for _, v := range a[2:] {
			if front {
				e.list.PushFront(v)
			} else {
				e.list.PushBack(v)
			}
		}
		t.log(a...)
		return int64(e.list.Len())
	}
}

func cmdPop(front bool) cmdFn {
	return func(t *tx, a [][]byte) any {
		if len(a) > 3 {
			return ErrSyntax
		}
		key := string(a[1])
		count, withCount := int64(1), len(a) == 3
		if withCount {
			n, err := atoi(a[2])
			if err != nil || n < 0 {
				return errors.New("ERR value is out of range, must be positive")
			}
			count = n
		}
		e := t.lookup(key)
		if e == nil {
			if withCount {
				return nil // Redis returns a null array; nil is encoded the same for our clients
			}
			return nil
		}
		if e.kind != KindList {
			return ErrWrongType
		}
		var out [][]byte
		for i := int64(0); i < count; i++ {
			var v []byte
			var ok bool
			if front {
				v, ok = e.list.PopFront()
			} else {
				v, ok = e.list.PopBack()
			}
			if !ok {
				break
			}
			out = append(out, v)
		}
		if e.list.Len() == 0 {
			t.remove(key) // Redis deletes empty lists
		}
		if len(out) > 0 {
			t.log(a...)
		}
		if withCount {
			if out == nil {
				out = [][]byte{}
			}
			return out
		}
		if len(out) == 0 {
			return nil
		}
		return out[0]
	}
}

func listOf(t *tx, key []byte) (*Deque, error) {
	e := t.lookup(string(key))
	if e == nil {
		return nil, nil
	}
	if e.kind != KindList {
		return nil, ErrWrongType
	}
	return e.list, nil
}

func cmdLLen(t *tx, a [][]byte) any {
	l, err := listOf(t, a[1])
	if err != nil {
		return err
	}
	if l == nil {
		return int64(0)
	}
	return int64(l.Len())
}

func cmdLRange(t *tx, a [][]byte) any {
	start, err1 := atoi(a[2])
	stop, err2 := atoi(a[3])
	if err1 != nil || err2 != nil {
		return ErrNotInt
	}
	l, err := listOf(t, a[1])
	if err != nil {
		return err
	}
	if l == nil {
		return [][]byte{}
	}
	n := int64(l.Len())
	if start < 0 {
		start += n
	}
	if stop < 0 {
		stop += n
	}
	if start < 0 {
		start = 0
	}
	if stop >= n {
		stop = n - 1
	}
	out := [][]byte{}
	for i := start; i <= stop; i++ {
		out = append(out, l.At(int(i)))
	}
	return out
}

func cmdLIndex(t *tx, a [][]byte) any {
	i, err := atoi(a[2])
	if err != nil {
		return err
	}
	l, err := listOf(t, a[1])
	if err != nil {
		return err
	}
	if l == nil {
		return nil
	}
	if i < 0 {
		i += int64(l.Len())
	}
	if i < 0 || i >= int64(l.Len()) {
		return nil
	}
	return l.At(int(i))
}
