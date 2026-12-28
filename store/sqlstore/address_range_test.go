//go:build cgo

// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package sqlstore

import (
	"slices"
	"testing"

	"go.mau.fi/util/dbutil"

	"github.com/polymorfa/hypermeow/types"
)

// On Postgres this only fails without the fix if the database has a collation such as en_US.
func TestAddressRanges(t *testing.T) {
	for _, dialect := range []dbutil.Dialect{dbutil.SQLite, dbutil.Postgres} {
		t.Run(dialect.String(), func(t *testing.T) {
			t.Run("migrate", func(t *testing.T) {
				s := addressRangeStore(t, dialect)
				pn, lid := types.NewJID("222", types.DefaultUserServer), types.NewJID("9222", types.HiddenUserServer)
				if err := s.MigratePNToLID(t.Context(), pn, lid); err != nil {
					t.Fatal(err)
				}
				want := []string{"2220:1", "222_128:7", "22:7", "9222_1:0", "9222_1:7", "9222_1:7_status"}
				for table, column := range addressColumns {
					expectAddresses(t, s, table, column, want)
				}
			})
			t.Run("delete", func(t *testing.T) {
				s := addressRangeStore(t, dialect)
				if err := s.DeleteAllSessions(t.Context(), "222"); err != nil {
					t.Fatal(err)
				}
				if err := s.DeleteAllIdentities(t.Context(), "222"); err != nil {
					t.Fatal(err)
				}
				want := []string{"2220:1", "222_128:7", "22:7"}
				expectAddresses(t, s, "whatsmeow_sessions", "their_id", want)
				expectAddresses(t, s, "whatsmeow_identity_keys", "their_id", want)
			})
		})
	}
}

var addressColumns = map[string]string{
	"whatsmeow_sessions":      "their_id",
	"whatsmeow_identity_keys": "their_id",
	"whatsmeow_sender_keys":   "sender_id",
}

func addressRangeStore(t *testing.T, dialect dbutil.Dialect) *SQLStore {
	t.Helper()
	c := migrationDB(t, dialect)
	ctx := t.Context()
	if err := c.Upgrade(ctx); err != nil {
		t.Fatal(err)
	}
	own := types.NewJID("111", types.DefaultUserServer)
	_, err := c.db.Exec(ctx, `INSERT INTO whatsmeow_device (
		jid, registration_id, noise_key, identity_key, signed_pre_key, signed_pre_key_id,
		signed_pre_key_sig, adv_key, adv_details, adv_account_sig, adv_account_sig_key, adv_device_sig
	) VALUES ($1, 1, $2, $2, $2, 1, $3, $2, $2, $3, $2, $3)`, own.String(), make([]byte, 32), make([]byte, 64))
	if err != nil {
		t.Fatal(err)
	}
	s := NewSQLStore(c, own)
	for _, address := range []string{"222:0", "222:7", "222:7_status", "222_128:7", "2220:1", "22:7"} {
		if err = s.PutSession(ctx, address, []byte{1}); err != nil {
			t.Fatal(err)
		}
		if err = s.PutIdentity(ctx, address, [32]byte{1}); err != nil {
			t.Fatal(err)
		}
		if err = s.PutSenderKey(ctx, "group", address, []byte{1}); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func expectAddresses(t *testing.T, s *SQLStore, table, column string, want []string) {
	t.Helper()
	rows, err := s.db.Query(t.Context(), "SELECT "+column+" FROM "+table+" WHERE our_jid=$1", s.JID)
	got, err := dbutil.NewRowIterWithError(rows, dbutil.ScanSingleColumn[string], err).AsList()
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("%s has %q, want %q", table, got, want)
	}
}
