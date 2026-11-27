package aof

import "github.com/devrishh/tinyredis/internal/store"

// Rewrite compacts a's file from s using the correct lock order (all shards, then the AOF).
func Rewrite(a *AOF, s *store.Store) (err error) {
	s.Locked(func() { err = a.Rewrite(s.SnapshotLocked) })
	return err
}
