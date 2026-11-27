# Design notes & interview prep

## Request path
TCP → `bufio.Reader` → `resp.ReadCommand` → `store.Exec` (look up command, check arity, lock the key's shard,
run, buffer AOF entries, unlock) → `resp.Writer` buffer → when the client's input is drained: `AOF.Flush()` then
flush replies to the socket.

## Decisions

**Goroutine per connection + sharded locks, not a single-threaded event loop like Redis.** Idiomatic Go, simple
code, and uses multiple cores. Cost: a mutex per command and scheduler overhead, which is most of the gap in the
benchmark. 64 shards keep contention low; a single global lock would serialise everything.

**Multi-key commands lock shards in ascending index order.** Two clients doing `MSET a b` and `MSET b a` would
otherwise each hold one lock and wait for the other (deadlock). A global lock order makes a cycle impossible.

**Lazy + active expiry.** Lazy alone leaks memory for keys nobody reads again. Scanning every key is O(n) and stalls
the server. Redis's compromise: sample 20 keys that have a TTL, delete the expired ones, repeat only if more than
25% were expired, with a time budget. Go map iteration is randomised, so ranging over the `expires` map gives a
cheap random sample.

**Why log `PEXPIREAT` (absolute) instead of `EXPIRE 60` (relative)?** If the server restarts an hour later and replays
`EXPIRE k 60`, the key would live another 60 s instead of having expired. Absolute timestamps replay correctly.

**Why log `INCR` as `SET k <result> KEEPTTL`?** The result is what matters, and it makes replay trivially deterministic.

**Why disable expiry during replay and log expirations as `DEL`?** Replay happens later than the original commands.
If replay evaluated TTLs against the current clock, a key that was alive when `INCR` ran originally might look
expired during replay, so replay would compute 1 instead of 6. So while loading, TTLs are ignored, and whenever the
live server expires a key it writes an explicit `DEL`. The log then describes *what happened*, independent of time.
`TestReplayReproducesStateExactly` checks this on 20 random workloads.

**Group commit.** At first each write command did its own `write()` syscall. Now `Append` only adds to a buffer, and
the server writes the whole buffer once, right before sending replies. Guarantee unchanged: no client receives
`OK` for a write that hasn't reached the OS. With pipelining, 16 commands become 1 syscall: +38–69% write throughput.
Same as Redis's `aof_buf`, and the same idea as database group commit.

**fsync policies.** `write()` puts data in the OS page cache: it survives our process crashing, but not power loss.
`fsync()` forces it to disk (milliseconds). `everysec` bounds power-loss data loss to about 1 s; `always` loses nothing
but is limited by disk latency.

**Torn writes.** A crash during `write()` can leave half a command at the end of the file. On load, an EOF in the
middle of a command means torn tail: truncate to the last complete command and continue. Garbage in the *middle*
is real corruption and is refused rather than skipped, because skipping silently loses data.

**Rewrite = snapshot + atomic rename.** Write the minimal command set to a temp file, fsync, `rename()` over the
old file. `rename` is atomic on POSIX, so a crash leaves either the old or the new file, never a mix.

## Bugs the tests found (good interview stories)
1. **Torn write after a header looked like a clean EOF.** If the file ended right after `$1\r\n`, `io.ReadFull` read
   0 bytes and returned plain `io.EOF`, which the loader treated as the normal end of the file. The fragment stayed,
   and the next append would have glued onto it and corrupted the log. Fix: a clean EOF only counts if no bytes
   were consumed since the last complete command. Found by cutting the file at every byte offset.
2. **Deadlock between compaction and writers.** Writers take shard lock → AOF lock (they log while holding the shard
   lock, so log order equals apply order). Rewrite took AOF lock → shard locks. Opposite orders lead to deadlock under load.
   I wrote `TestRewriteUnderConcurrentWritesDoesNotDeadlock` first, watched it hang, then fixed the order.
3. (In the agent project, the same lesson: test at the exact crash boundaries, not just the happy path.)

## Why log while holding the shard lock?
If two clients `SET k 1` and `SET k 2` concurrently, the apply order and the log order must match, or replay ends with
the other value. Logging (buffering) inside the shard lock guarantees it. That's why `Append` must be cheap, and why
the actual syscall happens outside the lock in `Flush`.

## Limitations / what I'd do next
- Rewrite is stop-the-world (holds all locks). Redis forks a child and buffers concurrent writes. Next step: copy-on-write
  snapshot or a rewrite buffer.
- No hashes, sets, sorted sets, pub/sub, transactions (`MULTI`), or replication.
- `KEYS` is O(n) and blocks all shards, the same warning Redis gives; `SCAN` would be the fix.
- Memory: Go's GC and per-entry pointers use more RAM than Redis's compact encodings.

## Questions to expect
1. What happens on `kill -9` with `everysec`? With power loss? *(process crash: nothing lost after write(); power loss: up to ~1 s)*
2. How does expiry work, and why both lazy and active?
3. Why do you need absolute timestamps in the log?
4. How do you avoid deadlocks with multiple locks? *(global lock order)*
5. Why is real Redis faster? *(no locks, single thread, event loop with epoll, jemalloc, compact encodings)*
6. What is pipelining, and why does it help so much? *(round-trip latency dominates; batching amortises syscalls)*
