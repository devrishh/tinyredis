package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/devrishh/tinyredis/internal/aof"
	"github.com/devrishh/tinyredis/internal/server"
	"github.com/devrishh/tinyredis/internal/store"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6380", "listen address")
	dir := flag.String("dir", ".", "directory for the append-only file")
	appendonly := flag.Bool("appendonly", true, "enable AOF persistence")
	fsync := flag.String("appendfsync", "everysec", "always | everysec | no")
	flag.Parse()

	st := store.New()
	var a *aof.AOF
	if *appendonly {
		path := filepath.Join(*dir, "appendonly.aof")
		start := time.Now()
		st.SetLoading(true)
		n, repaired, err := aof.Load(path, func(args [][]byte) error {
			if reply, ok := st.Exec(args); !ok {
				return fmt.Errorf("unknown command")
			} else if e, isErr := reply.(error); isErr {
				return e
			}
			return nil
		})
		st.SetLoading(false)
		if err != nil {
			log.Fatalf("loading %s: %v", path, err)
		}
		if repaired {
			log.Printf("AOF had a truncated last command (crash during write?); repaired by truncating it")
		}
		log.Printf("loaded %d commands from %s in %s; %d keys", n, path, time.Since(start).Round(time.Millisecond), st.Len())
		if a, err = aof.Open(path, aof.Policy(*fsync)); err != nil {
			log.Fatal(err)
		}
		st.SetLogger(a)
	}

	stop := make(chan struct{})
	st.StartActiveExpiry(100*time.Millisecond, stop)

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	srv := server.New(st, a)
	log.Printf("tinyredis listening on %s (appendonly=%v appendfsync=%s)", *addr, *appendonly, *fsync)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		log.Printf("shutting down: closing clients, fsyncing AOF")
		close(stop)
		if err := srv.Shutdown(); err != nil {
			log.Printf("shutdown: %v", err)
		}
	}()
	if err := srv.Serve(ln); err != nil {
		log.Fatal(err)
	}
	log.Printf("bye")
}
