# tinyredis

A Redis-compatible server in Go, written from scratch with **zero dependencies**: RESP protocol, strings, lists,
key expiry, append-only-file persistence, crash recovery, and log compaction. It works with the real
`redis-cli`, `redis-benchmark`, and any Redis client library, and is benchmarked against Redis 7 on the same machine.

```
$ ./bin/tinyredis &
$ redis-cli -p 6380 set session:42 rishi EX 60
OK
$ sleep 2; kill -9 %1 && ./bin/tinyredis &          # hard crash, restart
loaded 2 commands from ./appendonly.aof in 0s; 1 keys   # SET + PEXPIREAT (absolute deadline)
$ redis-cli -p 6380 ttl session:42
(integer) 57
```

## Features
- **RESP2** parser/encoder, binary-safe, plus inline commands (`telnet`/`nc` work); fuzz-tested
- **Commands**: `GET SET(EX PX EXAT PXAT NX XX KEEPTTL) DEL EXISTS INCR DECR INCRBY DECRBY APPEND STRLEN MGET MSET`
  `EXPIRE PEXPIRE EXPIREAT PEXPIREAT TTL PTTL PERSIST TYPE KEYS DBSIZE FLUSHALL`
  `LPUSH RPUSH LPOP RPOP LLEN LRANGE LINDEX`, `PING ECHO INFO SELECT QUIT BGREWRITEAOF`
- **Concurrency**: goroutine per client, keyspace in 64 lock-striped shards; multi-key commands lock shards in sorted order
- **Expiry**: lazy (on access) + active (Redis's adaptive sampling: 20 keys, repeat while >25% expired, time-budgeted)
- **Persistence**: AOF with `always | everysec | no` fsync; **group commit** (one `write()` per batch, before replies are sent)
- **Crash safety**: torn final command is detected and truncated on load; corruption mid-file is refused, not skipped
- **Deterministic replay**: relative TTLs logged as absolute `PEXPIREAT`, `INCR` logged as its result, expirations logged as `DEL`
- **Compaction**: `BGREWRITEAOF` writes a snapshot to a temp file, fsyncs, atomic `rename`
- **Pipelining**: replies are flushed only when the client's input buffer is drained
- Graceful shutdown on SIGTERM (flush + fsync)

## Benchmarks vs Redis 7.0.15

`bench/run.sh`: `redis-benchmark -n 200000 -c 50`, median of 3 runs, same 2-vCPU VM for both servers
(the benchmark client shares those 2 cores, so expect about ±10% noise). Full table: [bench/results.md](bench/results.md).

| workload | Redis 7 | tinyredis | ratio |
|---|---|---|---|
| GET, no pipelining | 102k req/s | 90k req/s | 0.88x |
| SET, no pipelining, AOF on | 102k | 77k | 0.75x |
| GET, pipeline 16 | 897k | 631k | 0.70x |
| SET, pipeline 16, AOF on | 683k | 445k | 0.65x |

**Group commit, before → after** (pipeline 16, AOF everysec): SET 296k → 445k (+51%), LPUSH 298k → 505k (+69%),
LPOP 334k → 518k (+55%), INCR 354k → 490k (+38%). Before: [bench/results_before_group_commit.md](bench/results_before_group_commit.md).

Where the remaining gap comes from: Redis is a single-threaded event loop with no locks and its own memory allocator
(jemalloc); tinyredis pays for goroutine scheduling, a mutex per command, and Go's garbage collector. That's the
expected trade-off; the goal was to understand Redis, not beat it.

## Testing
```bash
go test -race ./...                                      # unit + integration, race detector on
go test -run=^$ -fuzz=FuzzReadCommand -fuzztime=30s ./internal/resp
```
- **Replay equivalence**: 20 random 2,000-command workloads (TTLs, INCR, lists, expirations happening mid-run, active
  expiry); replaying the AOF must reproduce the live state *exactly*, even when replayed "later" when every TTL looks expired.
- **Torn writes**: the AOF is cut at every byte position inside the last command; load must repair all 19 cases.
- **Concurrency**: 50 goroutines × 1,000 `INCR` must equal 50,000 (no lost updates) while random multi-key `MSET`/`DEL` run
  across shards (no deadlocks).
- **Rewrite under load**: 50 compactions while 8 writers hammer the server.

Three real bugs were found by these tests and are documented in [DESIGN.md](DESIGN.md).

## Run
```bash
go build -o bin/tinyredis ./cmd/tinyredis
./bin/tinyredis -addr 127.0.0.1:6380 -dir ./data -appendfsync everysec
redis-cli -p 6380
bench/run.sh            # needs redis-server and redis-benchmark installed
```

## Layout
```
cmd/tinyredis/        main: flags, AOF load, signals
internal/resp/        protocol parser/encoder (+ fuzz test)
internal/store/       sharded keyspace, commands, expiry, ring-buffer deque
internal/aof/         append-only file: group commit, fsync policies, load/repair, rewrite
internal/server/      TCP server, pipelining, INFO, BGREWRITEAOF
bench/                benchmark script and results
```
