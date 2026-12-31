// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package sqlstore

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

type emptyLIDMapDB struct {
	queries   int
	maxArgs   int
	commitErr error
}

type emptyLIDMapConnector struct{ state *emptyLIDMapDB }

func (connector *emptyLIDMapConnector) Connect(context.Context) (driver.Conn, error) {
	return &emptyLIDMapConn{state: connector.state}, nil
}

func (*emptyLIDMapConnector) Driver() driver.Driver { return pnMigrationTestDriver{} }

type emptyLIDMapConn struct{ state *emptyLIDMapDB }

func (*emptyLIDMapConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepare")
}

func (*emptyLIDMapConn) Close() error { return nil }
func (conn *emptyLIDMapConn) Begin() (driver.Tx, error) {
	if conn.state.commitErr == nil {
		return nil, errors.New("unexpected transaction")
	}
	return &failCommitTx{err: conn.state.commitErr}, nil
}
func (conn *emptyLIDMapConn) ExecContext(_ context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(1), nil
}
func (conn *emptyLIDMapConn) QueryContext(_ context.Context, _ string, args []driver.NamedValue) (driver.Rows, error) {
	conn.state.queries++
	conn.state.maxArgs = max(conn.state.maxArgs, len(args))
	return emptyLIDMapRows{}, nil
}

type failCommitTx struct{ err error }

func (tx *failCommitTx) Commit() error { return tx.err }
func (*failCommitTx) Rollback() error  { return nil }

type emptyLIDMapRows struct{}

func (emptyLIDMapRows) Columns() []string         { return []string{"lid", "pn"} }
func (emptyLIDMapRows) Close() error              { return nil }
func (emptyLIDMapRows) Next([]driver.Value) error { return io.EOF }

func assertLIDCacheConsistent(t *testing.T, cache *CachedLIDMap) {
	t.Helper()
	for dir := range 2 {
		fwd, rev := cache.cache.by[dir], cache.cache.by[1-dir]
		if len(fwd) > maxLIDCacheEntries {
			t.Fatalf("cache direction %d grew to %d entries", dir, len(fwd))
		}
		for src, dst := range fwd {
			if dst != "" && rev[dst] != src {
				t.Fatalf("inconsistent cache mapping dir %d: %s -> %s (reverse=%q)", dir, src, dst, rev[dst])
			}
		}
	}
}

func TestLIDCacheIsBounded(t *testing.T) {
	cache := NewCachedLIDMap(nil, types.EmptyJID)
	for i := 0; i <= maxLIDCacheEntries; i++ {
		cache.cache.put(fmt.Sprintf("lid-%d", i), fmt.Sprintf("pn-%d", i))
	}
	assertLIDCacheConsistent(t, cache)
	if got, _ := cache.cache.get(pnToLID, fmt.Sprintf("pn-%d", maxLIDCacheEntries)); got != fmt.Sprintf("lid-%d", maxLIDCacheEntries) {
		t.Fatal("new mapping was not cached")
	}

	// Evicting via misses in either direction never leaves a half-removed pair.
	for i := range 32 {
		cache.cache.putMiss(pnToLID, fmt.Sprintf("missing-pn-%d", i))
		assertLIDCacheConsistent(t, cache)
		cache.cache.putMiss(lidToPN, fmt.Sprintf("missing-lid-%d", i))
		assertLIDCacheConsistent(t, cache)
	}

	// Filling with misses and then inserting pairs stays bounded and consistent.
	missCache := NewCachedLIDMap(nil, types.EmptyJID)
	for i := range maxLIDCacheEntries {
		missCache.cache.putMiss(pnToLID, fmt.Sprintf("miss-pn-%d", i))
		missCache.cache.putMiss(lidToPN, fmt.Sprintf("miss-lid-%d", i))
	}
	missCache.cache.put("lid-new", "pn-new")
	assertLIDCacheConsistent(t, missCache)
}

func TestGetManyUsesCacheInBothDirections(t *testing.T) {
	cache := NewCachedLIDMap(nil, types.EmptyJID)
	cache.cache.put("100000000000001", "15550000001")
	cache.cache.put("100000000000002", "15550000002")

	lids := []types.JID{
		types.NewJID("100000000000001", types.HiddenUserServer),
		types.NewADJID("100000000000002", types.LIDDomain, 4),
		types.NewJID("15550000001", types.DefaultUserServer), // wrong server ignored
	}
	gotPNs, err := cache.GetManyPNsForLIDs(context.Background(), lids)
	if err != nil {
		t.Fatal(err)
	}
	if len(gotPNs) != 2 ||
		gotPNs[lids[0]].String() != "15550000001@s.whatsapp.net" ||
		gotPNs[lids[1]] != types.NewADJID("15550000002", types.WhatsAppDomain, 4) {
		t.Fatalf("GetManyPNsForLIDs = %#v", gotPNs)
	}

	pns := []types.JID{
		types.NewJID("15550000001", types.DefaultUserServer),
		types.NewADJID("15550000002", types.WhatsAppDomain, 4),
		types.NewJID("100000000000001", types.HiddenUserServer), // wrong server ignored
	}
	gotLIDs, err := cache.GetManyLIDsForPNs(context.Background(), pns)
	if err != nil {
		t.Fatal(err)
	}
	if len(gotLIDs) != 2 ||
		gotLIDs[pns[0]].String() != "100000000000001@lid" ||
		gotLIDs[pns[1]] != types.NewADJID("100000000000002", types.LIDDomain, 4) {
		t.Fatalf("GetManyLIDsForPNs = %#v", gotLIDs)
	}
}

func TestGetManyCachesMissingMappingsInBothDirections(t *testing.T) {
	state := &emptyLIDMapDB{}
	db := sql.OpenDB(&emptyLIDMapConnector{state: state})
	t.Cleanup(func() { _ = db.Close() })
	cache := NewCachedLIDMap(NewWithDB(db, "sqlite3", nil).db, types.NewADJID("15550000009", types.WhatsAppDomain, 1))
	lid := types.NewJID("100000000000001", types.HiddenUserServer)
	pn := types.NewJID("15550000001", types.DefaultUserServer)

	for range 2 {
		got, err := cache.GetManyPNsForLIDs(context.Background(), []types.JID{lid})
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 0 {
			t.Fatalf("missing LID mapping returned %#v", got)
		}
	}
	if state.queries != 1 {
		t.Fatalf("missing LID mapping queried %d times, want 1", state.queries)
	}

	for range 2 {
		got, err := cache.GetManyLIDsForPNs(context.Background(), []types.JID{pn})
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 0 {
			t.Fatalf("missing PN mapping returned %#v", got)
		}
	}
	if state.queries != 2 {
		t.Fatalf("missing PN mapping queried %d times total, want 2", state.queries)
	}
}

func TestFailedCommitLeavesLIDCacheUnchanged(t *testing.T) {
	commitErr := errors.New("commit failed")
	state := &emptyLIDMapDB{commitErr: commitErr}
	db := sql.OpenDB(&emptyLIDMapConnector{state: state})
	t.Cleanup(func() { _ = db.Close() })
	cache := NewCachedLIDMap(NewWithDB(db, "sqlite3", nil).db, types.NewADJID("15550000009", types.WhatsAppDomain, 1))

	lid1 := types.NewJID("100000000000001", types.HiddenUserServer)
	pn1 := types.NewJID("15550000001", types.DefaultUserServer)
	lid2 := types.NewJID("100000000000002", types.HiddenUserServer)
	pn2 := types.NewJID("15550000002", types.DefaultUserServer)
	pn3 := types.NewJID("15550000003", types.DefaultUserServer)
	cache.cache.put(lid1.User, pn1.User)

	err := cache.PutManyLIDMappings(context.Background(), []store.LIDMapping{
		{LID: lid1, PN: pn2},
		{LID: lid2, PN: pn3},
	})
	if !errors.Is(err, commitErr) {
		t.Fatalf("PutManyLIDMappings err = %v, want %v", err, commitErr)
	}
	assertLIDCacheConsistent(t, cache)

	gotPN, err := cache.GetPNForLID(context.Background(), lid1)
	if err != nil || gotPN != pn1 {
		t.Fatalf("cached PN for %s = %s (%v), want %s", lid1, gotPN, err, pn1)
	}
	gotLID, err := cache.GetLIDForPN(context.Background(), pn1)
	if err != nil || gotLID != lid1 {
		t.Fatalf("cached LID for %s = %s (%v), want %s", pn1, gotLID, err, lid1)
	}
	if _, ok := cache.cache.get(lidToPN, lid2.User); ok {
		t.Fatalf("uncommitted LID %s leaked into cache", lid2)
	}
	if _, ok := cache.cache.get(pnToLID, pn2.User); ok {
		t.Fatalf("uncommitted PN %s leaked into cache", pn2)
	}
	if _, ok := cache.cache.get(pnToLID, pn3.User); ok {
		t.Fatalf("uncommitted PN %s leaked into cache", pn3)
	}
}

func TestGetManyPNsForLIDsChunksFallbackQueries(t *testing.T) {
	state := &emptyLIDMapDB{}
	db := sql.OpenDB(&emptyLIDMapConnector{state: state})
	t.Cleanup(func() { _ = db.Close() })
	cache := NewCachedLIDMap(NewWithDB(db, "sqlite3", nil).db, types.NewADJID("15550000009", types.WhatsAppDomain, 1))
	lids := make([]types.JID, lidQueryBatchSize*2+1)
	for i := range lids {
		lids[i] = types.NewJID(fmt.Sprintf("%d", 100000000000000+i), types.HiddenUserServer)
	}

	if _, err := cache.GetManyPNsForLIDs(context.Background(), lids); err != nil {
		t.Fatal(err)
	}
	if state.queries != 3 {
		t.Fatalf("fallback issued %d queries, want 3", state.queries)
	}
	if state.maxArgs > lidQueryBatchSize+1 {
		t.Fatalf("fallback query used %d arguments, limit %d", state.maxArgs, lidQueryBatchSize+1)
	}
}
