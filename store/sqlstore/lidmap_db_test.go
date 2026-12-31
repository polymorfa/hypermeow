//go:build cgo

// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package sqlstore

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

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
				checkPair(t, fresh, testLID(i), testPN((i+1)%n))
			}
			for i := range pairs {
				pairs[i].PN = testPN(i)
			}
			if err := writer.LIDs.PutManyLIDMappings(ctx, pairs); err != nil {
				t.Fatal(err)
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
			t.Fatalf("many = %v (%v)", many, err)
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

func TestFailedLIDMappingIsNotCached(t *testing.T) {
	c := migrationDB(t, dbutil.SQLite)
	if err := c.Upgrade(t.Context()); err != nil {
		t.Fatal(err)
	}
	a := saveAccount(t, c, "15551000001")
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := a.LIDs.PutLIDMapping(cancelled, testLID(1), testPN(1)); err == nil {
		t.Fatal("write succeeded with a cancelled context")
	}
	checkNoPair(t, a, testLID(1), testPN(1))
}
