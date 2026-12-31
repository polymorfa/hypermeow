//go:build cgo

// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package sqlstore

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/lib/pq"
	"go.mau.fi/util/dbutil"

	"github.com/polymorfa/hypermeow/proto/waAdv"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/store/sqlstore/upgrades"
	"github.com/polymorfa/hypermeow/types"
)

func testPN(n int) types.JID {
	return types.NewJID(fmt.Sprint(15550000000+n), types.DefaultUserServer)
}

func testLID(n int) types.JID {
	return types.NewJID(fmt.Sprint(100000000000000+n), types.HiddenUserServer)
}

func saveAccount(t *testing.T, c *Container, phone string) *store.Device {
	t.Helper()
	jid := types.NewADJID(phone, types.WhatsAppDomain, 1)
	device := c.NewDevice()
	device.ID = &jid
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64), AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err := device.Save(t.Context()); err != nil {
		t.Fatal(err)
	}
	return device
}

// reload returns the account as a new process reads it.
func reload(t *testing.T, c *Container, device *store.Device) *store.Device {
	t.Helper()
	fresh, err := NewWithDB(c.db.RawDB, c.db.Dialect.String(), nil).GetDevice(t.Context(), *device.ID)
	if err != nil || fresh == nil {
		t.Fatalf("reload device: %v, %v", fresh, err)
	}
	return fresh
}

func checkPair(t *testing.T, device *store.Device, lid, pn types.JID) {
	t.Helper()
	gotLID, err := device.LIDs.GetLIDForPN(t.Context(), pn)
	if err != nil || gotLID != lid {
		t.Fatalf("LID of %s = %s, want %s (%v)", pn, gotLID, lid, err)
	}
	gotPN, err := device.LIDs.GetPNForLID(t.Context(), lid)
	if err != nil || gotPN != pn {
		t.Fatalf("number of %s = %s, want %s (%v)", lid, gotPN, pn, err)
	}
}

func checkNoPair(t *testing.T, device *store.Device, lid, pn types.JID) {
	t.Helper()
	if got, err := device.LIDs.GetLIDForPN(t.Context(), pn); err != nil || !got.IsEmpty() {
		t.Fatalf("LID of %s = %s, want none (%v)", pn, got, err)
	}
	if got, err := device.LIDs.GetPNForLID(t.Context(), lid); err != nil || !got.IsEmpty() {
		t.Fatalf("number of %s = %s, want none (%v)", lid, got, err)
	}
}

func eachDialect(t *testing.T, run func(*testing.T, *Container)) {
	for _, dialect := range []dbutil.Dialect{dbutil.SQLite, dbutil.Postgres} {
		t.Run(dialect.String(), func(t *testing.T) { run(t, migrationDB(t, dialect)) })
	}
}

func TestLIDMappingsBelongToOneAccount(t *testing.T) {
	eachDialect(t, func(t *testing.T, c *Container) {
		ctx := t.Context()
		if err := c.Upgrade(ctx); err != nil {
			t.Fatal(err)
		}
		a, b := saveAccount(t, c, "15551000001"), saveAccount(t, c, "15551000002")
		if err := b.LIDs.PutLIDMapping(ctx, testLID(1), testPN(1)); err != nil {
			t.Fatal(err)
		}
		// The same number with another LID, then the same LID with another number.
		for _, pair := range [][2]int{{2, 1}, {1, 2}} {
			if err := a.LIDs.PutLIDMapping(ctx, testLID(pair[0]), testPN(pair[1])); err != nil {
				t.Fatal(err)
			}
			checkPair(t, reload(t, c, a), testLID(pair[0]), testPN(pair[1]))
			checkPair(t, b, testLID(1), testPN(1))
			checkPair(t, reload(t, c, b), testLID(1), testPN(1))
		}
		if err := a.Delete(ctx); err != nil {
			t.Fatal(err)
		}
		var rows int
		if err := c.db.QueryRow(ctx, "SELECT count(*) FROM whatsmeow_account_lid_map").Scan(&rows); err != nil || rows != 1 {
			t.Fatalf("%d rows after deleting one account, want 1 (%v)", rows, err)
		}
		checkPair(t, reload(t, c, b), testLID(1), testPN(1))
	})
}

func TestPutManyLIDMappingsKeepsTheLastReport(t *testing.T) {
	eachDialect(t, func(t *testing.T, c *Container) {
		ctx := t.Context()
		if err := c.Upgrade(ctx); err != nil {
			t.Fatal(err)
		}
		a := saveAccount(t, c, "15551000001")
		n := 2*lidQueryBatchSize + 1
		var pairs []store.LIDMapping
		for i := range n {
			pairs = append(pairs, store.LIDMapping{LID: testLID(i), PN: testPN(i)})
		}
		if err := a.LIDs.PutManyLIDMappings(ctx, pairs); err != nil {
			t.Fatal(err)
		}
		// Every LID moves to the next number, across batches. Cached or not.
		for _, writer := range []*store.Device{a, reload(t, c, a)} {
			for i := range pairs {
				pairs[i].PN = testPN((i + 1) % n)
			}
			given := slices.Clone(pairs)
			given = append(given, store.LIDMapping{LID: testPN(1), PN: testLID(1)})
			if err := writer.LIDs.PutManyLIDMappings(ctx, given); err != nil {
				t.Fatal(err)
			}
			fresh := reload(t, c, a)
			for i := range pairs {
				checkPair(t, writer, testLID(i), testPN((i+1)%n))
				checkPair(t, fresh, testLID(i), testPN((i+1)%n))
			}
			for i := range pairs {
				pairs[i].PN = testPN(i)
			}
			if err := writer.LIDs.PutManyLIDMappings(ctx, pairs); err != nil {
				t.Fatal(err)
			}
			for i := range pairs {
				checkPair(t, writer, testLID(i), testPN(i))
			}
		}
		// One number and one LID named twice.
		if err := a.LIDs.PutManyLIDMappings(ctx, []store.LIDMapping{
			{LID: testLID(9001), PN: testPN(9001)}, {LID: testLID(9002), PN: testPN(9001)}, {LID: testLID(9002), PN: testPN(9003)},
		}); err != nil {
			t.Fatal(err)
		}
		fresh := reload(t, c, a)
		checkPair(t, fresh, testLID(9002), testPN(9003))
		checkNoPair(t, fresh, testLID(9001), testPN(9001))

		device := testLID(9002)
		device.Device = 7
		many, err := fresh.LIDs.(store.LIDBatchReverseStore).GetManyPNsForLIDs(ctx, []types.JID{device, testLID(9002), testLID(9001), testPN(9003)})
		want := testPN(9003)
		want.Device = 7
		if err != nil || len(many) != 2 || many[device] != want || many[testLID(9002)] != testPN(9003) {
			t.Fatalf("many PNs = %v (%v)", many, err)
		}
		pnDevice := testPN(9003)
		pnDevice.Device = 7
		manyLIDs, err := fresh.LIDs.GetManyLIDsForPNs(ctx, []types.JID{pnDevice, testPN(9003), testPN(9001), testLID(9002)})
		if err != nil || len(manyLIDs) != 2 || manyLIDs[pnDevice] != device || manyLIDs[testPN(9003)] != testLID(9002) {
			t.Fatalf("many LIDs = %v (%v)", manyLIDs, err)
		}
	})
}

func TestUnchangedLIDMappingWritesNothing(t *testing.T) {
	eachDialect(t, func(t *testing.T, c *Container) {
		ctx := t.Context()
		if err := c.Upgrade(ctx); err != nil {
			t.Fatal(err)
		}
		a := saveAccount(t, c, "15551000001")
		pairs := []store.LIDMapping{{LID: testLID(1), PN: testPN(1)}, {LID: testLID(2), PN: testPN(2)}}
		if err := a.LIDs.PutManyLIDMappings(ctx, pairs); err != nil {
			t.Fatal(err)
		}
		// On PostgreSQL even a row lock changes xmax.
		query := "SELECT string_agg(concat_ws(' ', ctid, xmin, xmax), ',' ORDER BY lid) FROM whatsmeow_account_lid_map"
		if c.db.Dialect == dbutil.SQLite {
			query = "SELECT total_changes()"
		}
		state := func() (value string) {
			if err := c.db.QueryRow(ctx, query).Scan(&value); err != nil {
				t.Fatal(err)
			}
			return
		}
		before := state()
		for _, writer := range []*store.Device{a, reload(t, c, a)} {
			if err := writer.LIDs.PutManyLIDMappings(ctx, pairs); err != nil {
				t.Fatal(err)
			}
			if err := writer.LIDs.PutLIDMapping(ctx, pairs[0].LID, pairs[0].PN); err != nil {
				t.Fatal(err)
			}
		}
		if after := state(); after != before {
			t.Fatalf("unchanged pairs were written: %s, then %s", before, after)
		}
	})
}

func TestStoredRowsUseTheAccountsOwnLIDMappings(t *testing.T) {
	eachDialect(t, func(t *testing.T, c *Container) {
		ctx := t.Context()
		if err := c.Upgrade(ctx); err != nil {
			t.Fatal(err)
		}
		a, b := saveAccount(t, c, "15551000001"), saveAccount(t, c, "15551000002")
		for _, device := range []*store.Device{a, b} {
			if err := device.MsgSecrets.PutMessageSecret(ctx, testLID(1), testLID(1), "MSG", []byte{7}); err != nil {
				t.Fatal(err)
			}
			if err := device.PrivacyTokens.PutPrivacyTokens(ctx, store.PrivacyToken{User: testLID(1), Token: []byte{8}, Timestamp: time.Unix(1700000000, 0)}); err != nil {
				t.Fatal(err)
			}
		}
		if err := a.LIDs.PutLIDMapping(ctx, testLID(1), testPN(1)); err != nil {
			t.Fatal(err)
		}
		for device, found := range map[*store.Device]bool{a: true, b: false} {
			secret, _, err := device.MsgSecrets.GetMessageSecret(ctx, testPN(1), testPN(1), "MSG")
			if err != nil || bytes.Equal(secret, []byte{7}) != found {
				t.Fatalf("%s: secret %v, want found %t (%v)", device.ID, secret, found, err)
			}
			token, err := device.PrivacyTokens.GetPrivacyToken(ctx, testPN(1))
			if err != nil || (token != nil) != found {
				t.Fatalf("%s: token %v, want found %t (%v)", device.ID, token, found, err)
			}
		}
	})
}

// An older version keeps using whatsmeow_lid_map while and after the schema is upgraded.
func TestAccountLIDMapUpgradeWithAnOlderVersionRunning(t *testing.T) {
	eachDialect(t, func(t *testing.T, c *Container) {
		ctx := t.Context()
		older := c.db.Child(c.db.VersionTable, upgrades.Table[:22], nil)
		if err := older.Upgrade(ctx); err != nil {
			t.Fatal(err)
		}
		a, b := saveAccount(t, c, "15551000001"), saveAccount(t, c, "15551000002")
		exec := func(query string, args ...any) {
			t.Helper()
			if _, err := c.db.Exec(ctx, query, args...); err != nil {
				t.Fatal(err)
			}
		}
		oldPut := func(n int) {
			exec("INSERT INTO whatsmeow_lid_map (lid, pn) VALUES ($1, $2)", testLID(n).User, testPN(n).User)
		}
		for n := 1; n <= 5; n++ {
			oldPut(n)
		}
		identity := func(device *store.Device, jid types.JID) {
			t.Helper()
			if err := device.Identities.PutIdentity(ctx, jid.SignalAddress().String(), [32]byte{1}); err != nil {
				t.Fatal(err)
			}
		}
		token := func(device *store.Device, jid types.JID) {
			t.Helper()
			if err := device.PrivacyTokens.PutPrivacyTokens(ctx, store.PrivacyToken{User: jid, Token: []byte{1}, Timestamp: time.Unix(1700000000, 0)}); err != nil {
				t.Fatal(err)
			}
		}
		identity(a, testLID(1))
		identity(a, testPN(1))
		identity(a, testPN(2))
		token(a, testLID(3))
		token(b, testPN(4))
		// Tokens of a deleted account have no device.
		exec("INSERT INTO whatsmeow_privacy_tokens (our_jid, their_jid, token, timestamp) VALUES ('gone', $1, $2, 1)", testLID(5), []byte{1})

		if err := c.Upgrade(ctx); err != nil {
			t.Fatal(err)
		}
		a, b = reload(t, c, a), reload(t, c, b)
		for n := 1; n <= 5; n++ {
			for device, has := range map[*store.Device]bool{a: n <= 3, b: n == 4} {
				if has {
					checkPair(t, device, testLID(n), testPN(n))
				} else {
					checkNoPair(t, device, testLID(n), testPN(n))
				}
			}
		}

		if err := older.Upgrade(ctx); err != nil {
			t.Fatalf("older version no longer starts: %v", err)
		}
		oldPut(6)
		checkNoPair(t, a, testLID(6), testPN(6))
		if err := a.LIDs.PutLIDMapping(ctx, testLID(1), testPN(6)); err != nil {
			t.Fatal(err)
		}
		var rows int
		if err := c.db.QueryRow(ctx, "SELECT count(*) FROM whatsmeow_lid_map WHERE lid=$1 AND pn=$2", testLID(1).User, testPN(1).User).Scan(&rows); err != nil || rows != 1 {
			t.Fatalf("the older version's pair changed: %d rows (%v)", rows, err)
		}
	})
}

func TestLIDAndNumberChangingHands(t *testing.T) {
	eachDialect(t, func(t *testing.T, c *Container) {
		ctx := t.Context()
		if err := c.Upgrade(ctx); err != nil {
			t.Fatal(err)
		}
		a := saveAccount(t, c, "15551000001")

		// Cache misses in both directions, then populate the mapping.
		checkNoPair(t, a, testLID(1), testPN(1))
		if err := a.LIDs.PutLIDMapping(ctx, testLID(1), testPN(1)); err != nil {
			t.Fatal(err)
		}
		checkPair(t, a, testLID(1), testPN(1))
		checkPair(t, reload(t, c, a), testLID(1), testPN(1))

		// Phone number changes hands: lid1 loses pn1 in both cache and DB.
		if err := a.LIDs.PutLIDMapping(ctx, testLID(2), testPN(1)); err != nil {
			t.Fatal(err)
		}
		for _, dev := range []*store.Device{a, reload(t, c, a)} {
			checkPair(t, dev, testLID(2), testPN(1))
			if got, err := dev.LIDs.GetPNForLID(ctx, testLID(1)); err != nil || !got.IsEmpty() {
				t.Fatalf("displaced LID %s still mapped to %s (%v)", testLID(1), got, err)
			}
		}

		// LID changes hands: pn1 loses lid2 in both cache and DB.
		if err := a.LIDs.PutLIDMapping(ctx, testLID(2), testPN(2)); err != nil {
			t.Fatal(err)
		}
		for _, dev := range []*store.Device{a, reload(t, c, a)} {
			checkPair(t, dev, testLID(2), testPN(2))
			if got, err := dev.LIDs.GetLIDForPN(ctx, testPN(1)); err != nil || !got.IsEmpty() {
				t.Fatalf("displaced PN %s still mapped to %s (%v)", testPN(1), got, err)
			}
		}
	})
}

func TestFailedLIDMappingIsNotCached(t *testing.T) {
	eachDialect(t, func(t *testing.T, c *Container) {
		ctx := t.Context()
		if err := c.Upgrade(ctx); err != nil {
			t.Fatal(err)
		}
		a := saveAccount(t, c, "15551000001")
		if err := a.LIDs.PutLIDMapping(ctx, testLID(1), testPN(1)); err != nil {
			t.Fatal(err)
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if err := a.LIDs.PutManyLIDMappings(cancelled, []store.LIDMapping{
			{LID: testLID(1), PN: testPN(2)},
			{LID: testLID(2), PN: testPN(3)},
		}); err == nil {
			t.Fatal("write succeeded with a cancelled context")
		}
		checkPair(t, a, testLID(1), testPN(1))
		checkNoPair(t, a, testLID(2), testPN(2))
		checkNoPair(t, a, testLID(2), testPN(3))
	})
}

func TestBatchLookupAndDeleteQueries(t *testing.T) {
	eachDialect(t, func(t *testing.T, c *Container) {
		if c.db.Dialect == dbutil.Postgres {
			prev := PostgresArrayWrapper
			PostgresArrayWrapper = pq.Array
			t.Cleanup(func() { PostgresArrayWrapper = prev })
		}
		ctx := t.Context()
		if err := c.Upgrade(ctx); err != nil {
			t.Fatal(err)
		}
		a := saveAccount(t, c, "15551000001")
		sqlStore := NewSQLStore(c, *a.ID)

		if err := a.LIDs.PutManyLIDMappings(ctx, []store.LIDMapping{
			{LID: testLID(1), PN: testPN(1)},
			{LID: testLID(2), PN: testPN(2)},
		}); err != nil {
			t.Fatal(err)
		}
		reloaded := reload(t, c, a)
		checkPair(t, reloaded, testLID(1), testPN(1))
		checkPair(t, reloaded, testLID(2), testPN(2))

		var k1, k2 [32]byte
		k1[0], k2[0] = 1, 2
		if err := sqlStore.PutIdentity(ctx, "peer1:1", k1); err != nil {
			t.Fatal(err)
		}
		if err := sqlStore.PutIdentity(ctx, "peer2:1", k2); err != nil {
			t.Fatal(err)
		}
		fresh := NewSQLStore(c, *a.ID)
		ids, _, err := fresh.GetManyIdentities(ctx, []string{"peer1:1", "peer2:1", "missing:1"})
		if err != nil || len(ids) != 2 || ids["peer1:1"] != k1 || ids["peer2:1"] != k2 {
			t.Fatalf("GetManyIdentities = %v (%v)", ids, err)
		}

		if err := sqlStore.PutManySessions(ctx, map[string][]byte{"peer1:1": {1, 2}, "peer2:1": {3, 4}}); err != nil {
			t.Fatal(err)
		}
		sess, err := fresh.GetManySessions(ctx, []string{"peer1:1", "peer2:1", "missing:1"})
		if err != nil || !bytes.Equal(sess["peer1:1"], []byte{1, 2}) || !bytes.Equal(sess["peer2:1"], []byte{3, 4}) || sess["missing:1"] != nil {
			t.Fatalf("GetManySessions = %v (%v)", sess, err)
		}

		if err := sqlStore.PutAppStateVersion(ctx, "regular", 1, [128]byte{1}); err != nil {
			t.Fatal(err)
		}
		mac1, mac2, mac3 := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32), bytes.Repeat([]byte{3}, 32)
		val1, val2, val3 := bytes.Repeat([]byte{10}, 32), bytes.Repeat([]byte{20}, 32), bytes.Repeat([]byte{30}, 32)
		if err := sqlStore.PutAppStateMutationMACs(ctx, "regular", 1, []store.AppStateMutationMAC{
			{IndexMAC: mac1, ValueMAC: val1},
			{IndexMAC: mac2, ValueMAC: val2},
			{IndexMAC: mac3, ValueMAC: val3},
		}); err != nil {
			t.Fatal(err)
		}
		if err := sqlStore.DeleteAppStateMutationMACs(ctx, "regular", [][]byte{mac1, mac2}); err != nil {
			t.Fatal(err)
		}
		if got, err := sqlStore.GetAppStateMutationMAC(ctx, "regular", mac1); err != nil || got != nil {
			t.Fatalf("deleted mac1 = %v (%v)", got, err)
		}
		if got, err := sqlStore.GetAppStateMutationMAC(ctx, "regular", mac2); err != nil || got != nil {
			t.Fatalf("deleted mac2 = %v (%v)", got, err)
		}
		if got, err := sqlStore.GetAppStateMutationMAC(ctx, "regular", mac3); err != nil || !bytes.Equal(got, val3) {
			t.Fatalf("retained mac3 = %v (%v)", got, err)
		}
	})
}

func BenchmarkPutManyLIDMappings5000(b *testing.B) {
	ctx := b.Context()
	db, err := sql.Open("sqlite3", ":memory:?_foreign_keys=on")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	c := NewWithDB(db, "sqlite3", nil)
	if err := c.Upgrade(ctx); err != nil {
		b.Fatal(err)
	}
	jid := types.NewADJID("15551000001", types.WhatsAppDomain, 1)
	device := c.NewDevice()
	device.ID = &jid
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64), AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err := device.Save(ctx); err != nil {
		b.Fatal(err)
	}
	pairs := make([]store.LIDMapping, 5000)
	for i := range pairs {
		pairs[i] = store.LIDMapping{LID: testLID(i + 1), PN: testPN(i + 1)}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		if _, err := c.db.Exec(ctx, "DELETE FROM whatsmeow_account_lid_map"); err != nil {
			b.Fatal(err)
		}
		lids := NewCachedLIDMap(c.db, *device.ID)
		b.StartTimer()
		if err := lids.PutManyLIDMappings(ctx, pairs); err != nil {
			b.Fatal(err)
		}
	}
}
