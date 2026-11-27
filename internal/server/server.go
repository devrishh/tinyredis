// Package server accepts TCP connections and speaks RESP, so redis-cli, redis-benchmark and any
// Redis client library work against it unchanged.
package server

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/devrishh/tinyredis/internal/aof"
	"github.com/devrishh/tinyredis/internal/resp"
	"github.com/devrishh/tinyredis/internal/store"
)

type Server struct {
	Store   *store.Store
	AOF     *aof.AOF // nil = persistence off
	started time.Time

	ln       net.Listener
	wg       sync.WaitGroup
	mu       sync.Mutex
	conns    map[net.Conn]struct{}
	closing  atomic.Bool
	clients  atomic.Int64
	accepted atomic.Int64
}

func New(s *store.Store, a *aof.AOF) *Server {
	return &Server{Store: s, AOF: a, conns: map[net.Conn]struct{}{}, started: time.Now()}
}

func (s *Server) Serve(ln net.Listener) error {
	s.ln = ln
	for {
		c, err := ln.Accept()
		if err != nil {
			if s.closing.Load() {
				return nil
			}
			return err
		}
		s.accepted.Add(1)
		s.mu.Lock()
		s.conns[c] = struct{}{}
		s.mu.Unlock()
		s.wg.Add(1)
		go s.handle(c)
	}
}

// Shutdown stops accepting, closes clients, waits for handlers, then fsyncs and closes the AOF.
func (s *Server) Shutdown() error {
	s.closing.Store(true)
	if s.ln != nil {
		s.ln.Close()
	}
	s.mu.Lock()
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
	if s.AOF != nil {
		return s.AOF.Close()
	}
	return nil
}

func (s *Server) handle(c net.Conn) {
	defer s.wg.Done()
	s.clients.Add(1)
	defer func() {
		s.clients.Add(-1)
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		c.Close()
	}()
	r := bufio.NewReaderSize(c, 64*1024)
	w := resp.NewWriter(c)
	for {
		args, err := resp.ReadCommand(r)
		if err != nil {
			if errors.Is(err, resp.ErrProtocol) {
				w.Error("ERR " + err.Error())
				w.Flush()
			} else if !errors.Is(err, io.EOF) && !s.closing.Load() {
				log.Printf("client %s: %v", c.RemoteAddr(), err)
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		quit := s.dispatch(args, w)
		// Pipelining: only flush when the client has nothing more queued. A client that sends 16
		// commands in one packet gets 16 replies in one write instead of 16 syscalls.
		if r.Buffered() == 0 || quit {
			if s.AOF != nil {
				if err := s.AOF.Flush(); err != nil { // writes reach the OS before the client hears "OK"
					log.Printf("AOF write failed: %v", err)
				}
			}
			if err := w.Flush(); err != nil || quit {
				return
			}
		}
	}
}

func (s *Server) dispatch(args [][]byte, w *resp.Writer) (quit bool) {
	if reply, ok := s.Store.Exec(args); ok {
		w.Value(reply)
		return false
	}
	switch name := strings.ToUpper(string(args[0])); name {
	case "QUIT":
		w.Simple("OK")
		return true
	case "SELECT":
		if len(args) == 2 && string(args[1]) == "0" {
			w.Simple("OK")
		} else {
			w.Error("ERR only database 0 is supported")
		}
	case "COMMAND", "CLIENT":
		// redis-cli sends COMMAND DOCS on connect; an empty reply makes it fall back gracefully
		if name == "CLIENT" {
			w.Simple("OK")
		} else {
			w.ArrayHeader(0)
		}
	case "CONFIG":
		// redis-benchmark asks for "save" and "appendonly" before it starts
		w.ArrayHeader(0)
	case "BGREWRITEAOF", "REWRITEAOF":
		if s.AOF == nil {
			w.Error("ERR persistence is disabled")
			return false
		}
		start := time.Now()
		var err error
		s.Store.Locked(func() { err = s.AOF.Rewrite(s.Store.SnapshotLocked) }) // lock order: shards, then AOF
		if err != nil {
			w.Error("ERR rewrite failed: " + err.Error())
		} else {
			w.Simple(fmt.Sprintf("Rewrote AOF to %d bytes in %s", s.AOF.Size, time.Since(start).Round(time.Microsecond)))
		}
	case "INFO":
		w.Bulk([]byte(s.info()))
	default:
		w.Error(fmt.Sprintf("ERR unknown command '%s'", strings.ToLower(name)))
	}
	return false
}

func (s *Server) info() string {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	aofSize := int64(-1)
	if s.AOF != nil {
		aofSize = s.AOF.Size
	}
	return fmt.Sprintf("# Server\r\nredis_version:7.0.0-tinyredis\r\nuptime_in_seconds:%d\r\n"+
		"# Clients\r\nconnected_clients:%d\r\ntotal_connections_received:%d\r\n"+
		"# Memory\r\nused_memory:%d\r\n# Stats\r\ntotal_commands_processed:%d\r\nexpired_keys:%d\r\n"+
		"# Keyspace\r\ndb0:keys=%d\r\n# Persistence\r\naof_enabled:%d\r\naof_current_size:%d\r\n",
		int(time.Since(s.started).Seconds()), s.clients.Load(), s.accepted.Load(), m.HeapAlloc,
		s.Store.Commands.Load(), s.Store.ExpiredKeys.Load(), s.Store.Len(), boolInt(s.AOF != nil), aofSize)
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
