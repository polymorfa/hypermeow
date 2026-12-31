//go:build cgo

// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package sqlstore

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"go.mau.fi/util/dbutil"

	"github.com/polymorfa/hypermeow/types"
)

func TestCachedLIDLookupDuringSlowQuery(t *testing.T) {
	eachDialect(t, func(t *testing.T, c *Container) {
		ctx := t.Context()
		if err := c.Upgrade(ctx); err != nil {
			t.Fatal(err)
		}
		device := saveAccount(t, c, "15551000001")
		if err := device.LIDs.PutLIDMapping(ctx, testLID(1), testPN(1)); err != nil {
			t.Fatal(err)
		}
		c.db.RawDB.SetMaxOpenConns(1)
		for name, slow := range map[string]func() error{
			"write": func() error { return device.LIDs.PutLIDMapping(ctx, testLID(2), testPN(2)) },
			"read": func() error {
				_, err := device.LIDs.GetLIDForPN(ctx, testPN(3))
				return err
			},
		} {
			t.Run(name, func(t *testing.T) {
				// The slow call waits for the only connection.
				conn, err := c.db.RawDB.Conn(ctx)
				if err != nil {
					t.Fatal(err)
				}
				var wg sync.WaitGroup
				defer wg.Wait()
				defer conn.Close()
				waiting := c.db.RawDB.Stats().WaitCount
				wg.Go(func() {
					if err := slow(); err != nil {
						t.Error(err)
					}
				})
				for c.db.RawDB.Stats().WaitCount == waiting {
					time.Sleep(time.Millisecond)
				}
				done := make(chan struct{})
				wg.Go(func() {
					defer close(done)
					if lid, err := device.LIDs.GetLIDForPN(ctx, testPN(1)); err != nil || lid != testLID(1) {
						t.Errorf("cached LID = %s (%v)", lid, err)
					}
					if pn, err := device.LIDs.GetPNForLID(ctx, testLID(1)); err != nil || pn != testPN(1) {
						t.Errorf("cached number = %s (%v)", pn, err)
					}
					if err := device.LIDs.PutLIDMapping(ctx, testLID(1), testPN(1)); err != nil {
						t.Error(err)
					}
				})
				select {
				case <-done:
				case <-time.After(2 * time.Second):
					t.Error("cached mapping waited for the database")
				}
			})
		}
	})
}

type pausedQueryKey struct{}

// pauseLogger stops the marked call after its first query, before it reads the result.
type pauseLogger struct {
	dbutil.DatabaseLogger
	once           sync.Once
	paused, resume chan struct{}
}

func (l *pauseLogger) QueryTiming(ctx context.Context, _, _ string, _ []any, _ int, _ time.Duration, _ error) {
	if ctx.Value(pausedQueryKey{}) != nil {
		l.once.Do(func() {
			close(l.paused)
			<-l.resume
		})
	}
}

func TestOlderLIDLookupIsNotCached(t *testing.T) {
	c := migrationDB(t, dbutil.Postgres) // needs two connections to one database
	ctx := t.Context()
	if err := c.Upgrade(ctx); err != nil {
		t.Fatal(err)
	}
	device := saveAccount(t, c, "15551000001")
	log := c.db.Log
	for _, test := range []struct {
		name            string
		dir             int
		before          bool // LID 1 has number 1 before the lookup, otherwise nothing
		lookup          types.JID
		newLID, newPN   int
		currentLIDOfPN1 types.JID
	}{
		{"pair by number", pnToLID, true, testPN(1), 1, 2, types.EmptyJID},
		{"pair by LID", lidToPN, true, testLID(1), 2, 1, testLID(2)},
		{"miss by number", pnToLID, false, testPN(1), 1, 1, testLID(1)},
		{"miss by LID", lidToPN, false, testLID(1), 1, 1, testLID(1)},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := c.db.Exec(ctx, "DELETE FROM whatsmeow_account_lid_map"); err != nil {
				t.Fatal(err)
			}
			if test.before {
				if err := NewCachedLIDMap(c.db, *device.ID).PutLIDMapping(ctx, testLID(1), testPN(1)); err != nil {
					t.Fatal(err)
				}
			}
			lids := NewCachedLIDMap(c.db, *device.ID)
			pause := &pauseLogger{DatabaseLogger: log, paused: make(chan struct{}), resume: make(chan struct{})}
			c.db.Log = pause
			defer func() { c.db.Log = log }()

			var wg sync.WaitGroup
			wg.Go(func() {
				if _, err := lids.getMany(context.WithValue(ctx, pausedQueryKey{}, true), []types.JID{test.lookup}, test.dir); err != nil {
					t.Error(err)
				}
			})
			<-pause.paused
			wrote := make(chan struct{})
			wg.Go(func() {
				defer close(wrote)
				if err := lids.PutLIDMapping(ctx, testLID(test.newLID), testPN(test.newPN)); err != nil {
					t.Error(err)
				}
			})
			select {
			case <-wrote:
				if !test.before {
					// The bounded cache may drop the new pair before the lookup ends.
					lids.lidCacheLock.Lock()
					for i := 0; lids.cache[pnToLID][testPN(1).User] != ""; i++ {
						lids.cache.putMiss(pnToLID, fmt.Sprint("other", i))
					}
					lids.lidCacheLock.Unlock()
				}
			case <-time.After(2 * time.Second):
				t.Error("write waited for the lookup")
			}
			close(pause.resume)
			wg.Wait()

			if target, cached := lids.cache[test.dir][test.lookup.User]; !test.before && cached && target == "" {
				t.Error("older miss was cached")
			}
			assertLIDCacheConsistent(t, lids)
			if got, err := lids.GetLIDForPN(ctx, testPN(1)); err != nil || got != test.currentLIDOfPN1 {
				t.Errorf("LID of number 1 = %s, want %s (%v)", got, test.currentLIDOfPN1, err)
			}
			if got, err := lids.GetPNForLID(ctx, testLID(test.newLID)); err != nil || got != testPN(test.newPN) {
				t.Errorf("number of the written LID = %s, want %s (%v)", got, testPN(test.newPN), err)
			}
			if test.name == "pair by LID" {
				if got, err := lids.GetPNForLID(ctx, testLID(1)); err != nil || !got.IsEmpty() {
					t.Errorf("number of the replaced LID = %s, want none (%v)", got, err)
				}
			}
		})
	}
}

func TestSecondLIDWriterWaitsForTheFirstRead(t *testing.T) {
	c := migrationDB(t, dbutil.Postgres) // needs two connections to one database
	ctx := t.Context()
	if err := c.Upgrade(ctx); err != nil {
		t.Fatal(err)
	}
	device := saveAccount(t, c, "15551000001")
	if err := device.LIDs.PutLIDMapping(ctx, testLID(1), testPN(1)); err != nil {
		t.Fatal(err)
	}
	lids := NewCachedLIDMap(c.db, *device.ID)
	pause := &pauseLogger{DatabaseLogger: c.db.Log, paused: make(chan struct{}), resume: make(chan struct{})}
	c.db.Log = pause
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := lids.PutLIDMapping(context.WithValue(ctx, pausedQueryKey{}, true), testLID(1), testPN(1)); err != nil {
			t.Error(err)
		}
	})
	<-pause.paused
	second := make(chan struct{})
	wg.Go(func() {
		defer close(second)
		if err := lids.PutLIDMapping(ctx, testLID(1), testPN(2)); err != nil {
			t.Error(err)
		}
	})
	select {
	case <-second:
		t.Error("second writer did not wait")
	case <-time.After(200 * time.Millisecond):
	}
	close(pause.resume)
	wg.Wait()
	for _, l := range []*CachedLIDMap{lids, NewCachedLIDMap(c.db, *device.ID)} {
		if got, err := l.GetPNForLID(ctx, testLID(1)); err != nil || got != testPN(2) {
			t.Errorf("number = %s, want %s (%v)", got, testPN(2), err)
		}
	}
}

func TestConcurrentLIDWritersKeepCacheAndDatabaseEqual(t *testing.T) {
	eachDialect(t, func(t *testing.T, c *Container) {
		ctx := t.Context()
		if err := c.Upgrade(ctx); err != nil {
			t.Fatal(err)
		}
		device := saveAccount(t, c, "15551000001")
		const users = 5
		for round := range 20 {
			lids := NewCachedLIDMap(c.db, *device.ID)
			var wg sync.WaitGroup
			for i := range users {
				for shift := range 2 {
					wg.Go(func() {
						if err := lids.PutLIDMapping(ctx, testLID((i+round+shift)%users), testPN(i)); err != nil {
							t.Error(err)
						}
					})
				}
				wg.Go(func() {
					if _, err := lids.GetManyLIDsForPNs(ctx, []types.JID{testPN(i), testPN((i + 1) % users)}); err != nil {
						t.Error(err)
					}
				})
				wg.Go(func() {
					if _, err := lids.GetPNForLID(ctx, testLID(i)); err != nil {
						t.Error(err)
					}
				})
			}
			wg.Wait()
			assertLIDCacheConsistent(t, lids)
			fresh := NewCachedLIDMap(c.db, *device.ID)
			for i := range users {
				want, err := fresh.GetLIDForPN(ctx, testPN(i))
				if err != nil {
					t.Fatal(err)
				}
				if got, err := lids.GetLIDForPN(ctx, testPN(i)); err != nil || got != want {
					t.Fatalf("cached LID of %s = %s, database has %s (%v)", testPN(i), got, want, err)
				}
			}
		}
	})
}
