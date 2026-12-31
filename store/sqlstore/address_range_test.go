//go:build cgo

// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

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

func TestMigrationKeepsLIDRows(t *testing.T) {
	const old, current = 1, 2
	for _, dialect := range []dbutil.Dialect{dbutil.SQLite, dbutil.Postgres} {
		t.Run(dialect.String(), func(t *testing.T) {
			s := addressRangeStore(t, dialect)
			ctx := t.Context()
			// device 0 has the same identity under both, device 7 another one
			for address, identity := range map[string]byte{"9222_1:0": old, "9222_1:7": current} {
				if err := s.PutSession(ctx, address, []byte{current}); err != nil {
					t.Fatal(err)
				}
				if err := s.PutIdentity(ctx, address, [32]byte{identity}); err != nil {
					t.Fatal(err)
				}
				if err := s.PutSenderKey(ctx, "group", address, []byte{current}); err != nil {
					t.Fatal(err)
				}
			}
			for _, address := range []string{"222:0_status", "222:7_pq"} {
				if err := s.PutSession(ctx, address, []byte{old}); err != nil {
					t.Fatal(err)
				}
			}
			pn, lid := types.NewJID("222", types.DefaultUserServer), types.NewJID("9222", types.HiddenUserServer)
			if err := s.MigratePNToLID(ctx, pn, lid); err != nil {
				t.Fatal(err)
			}
			for address, want := range map[string][]byte{
				"9222_1:0": {current}, "9222_1:7": {current},
				"9222_1:0_status": {old}, "9222_1:7_status": nil, "9222_1:7_pq": nil,
			} {
				if got, err := s.GetSession(ctx, address); err != nil || !slices.Equal(got, want) {
					t.Errorf("session %s = %v, %v, want %v", address, got, err, want)
				}
			}
			if trusted, err := s.IsTrustedIdentity(ctx, "9222_1:7", [32]byte{current}); err != nil || !trusted {
				t.Errorf("the identity under the LID was replaced: %v", err)
			}
			if key, err := s.GetSenderKey(ctx, "group", "9222_1:7"); err != nil || !slices.Equal(key, []byte{current}) {
				t.Errorf("sender key = %v, %v", key, err)
			}
			want := []string{"2220:1", "222_128:7", "22:7", "9222_1:0", "9222_1:0_status", "9222_1:7"}
			expectAddresses(t, s, "whatsmeow_sessions", "their_id", want)
		})
	}
}

func TestMigrationKeepsSessionsWithTheirIdentity(t *testing.T) {
	type rows map[string]byte
	const old, current = 1, 2
	for _, dialect := range []dbutil.Dialect{dbutil.SQLite, dbutil.Postgres} {
		for name, test := range map[string]struct{ sessions, identities, wantSessions, wantIdentities rows }{
			"LID session without identity": {
				sessions:     rows{"9555_1:0": current, "555:0": old, "555:0_pq": old},
				identities:   rows{"555:0": old},
				wantSessions: rows{"9555_1:0": current},
			},
			"LID session without identity, only an identity of the phone number": {
				sessions:     rows{"9555_1:0": current},
				identities:   rows{"555:0": old},
				wantSessions: rows{"9555_1:0": current},
			},
			"only a post-quantum LID session without identity": {
				sessions:     rows{"9555_1:0_pq": current, "555:0": old},
				identities:   rows{"555:0": old},
				wantSessions: rows{"9555_1:0_pq": current},
			},
			"LID identity, session of the phone number without one": {
				sessions:       rows{"555:0": old},
				identities:     rows{"9555_1:0": current},
				wantIdentities: rows{"9555_1:0": current},
			},
			"another LID identity without session": {
				sessions:       rows{"555:0": old},
				identities:     rows{"9555_1:0": current, "555:0": old},
				wantIdentities: rows{"9555_1:0": current},
			},
			"no identities": {
				sessions:     rows{"9555_1:0": current, "555:0": old, "555:3": old},
				wantSessions: rows{"9555_1:0": current, "9555_1:3": old},
			},
			"empty LID session": {
				sessions:       rows{"9555_1:0": 0, "555:0": old},
				identities:     rows{"555:0": old},
				wantSessions:   rows{"9555_1:0": old},
				wantIdentities: rows{"9555_1:0": old},
			},
			"empty LID session, session of the phone number with another identity": {
				sessions:       rows{"9555_1:0": 0, "9555_1:0_pq": 0, "555:0": old},
				identities:     rows{"9555_1:0": current, "555:0": old},
				wantIdentities: rows{"9555_1:0": current},
			},
			"empty session of the phone number": {
				sessions:       rows{"555:0": 0, "555:3": old},
				identities:     rows{"555:0": old, "555:3": old},
				wantSessions:   rows{"9555_1:3": old},
				wantIdentities: rows{"9555_1:0": old, "9555_1:3": old},
			},
		} {
			t.Run(dialect.String()+"/"+name, func(t *testing.T) {
				s := addressRangeStore(t, dialect)
				ctx := t.Context()
				if err := s.DeleteAllSessions(ctx, "222"); err != nil {
					t.Fatal(err)
				}
				for address, value := range test.sessions {
					session := []byte{value}
					if value == 0 {
						session = nil
					}
					if err := s.PutSession(ctx, address, session); err != nil {
						t.Fatal(err)
					}
				}
				for address, value := range test.identities {
					if err := s.PutIdentity(ctx, address, [32]byte{value}); err != nil {
						t.Fatal(err)
					}
				}
				pn, lid := types.NewJID("555", types.DefaultUserServer), types.NewJID("9555", types.HiddenUserServer)
				if err := s.MigratePNToLID(ctx, pn, lid); err != nil {
					t.Fatal(err)
				}
				for table, want := range map[string]rows{
					"whatsmeow_sessions": test.wantSessions, "whatsmeow_identity_keys": test.wantIdentities,
				} {
					column := strings.TrimSuffix(strings.TrimPrefix(table, "whatsmeow_"), "s")
					column = strings.TrimSuffix(column, "_key")
					got := make(rows)
					result, err := s.db.Query(ctx, "SELECT their_id, "+column+" FROM "+table+" WHERE their_id LIKE '%555%'")
					if err != nil {
						t.Fatal(err)
					}
					for result.Next() {
						var address string
						var value []byte
						if err = result.Scan(&address, &value); err != nil {
							t.Fatal(err)
						}
						got[address] = append(value, 0)[0]
					}
					if err = result.Err(); err != nil {
						t.Fatal(err)
					}
					if !maps.Equal(got, want) {
						t.Errorf("%s has %v, want %v", table, got, want)
					}
				}
			})
		}
	}
}

// Sends write sessions in the order of their addresses. A move has to lock them in the same order, whatever the
// order of the rows in the table.
func TestMigrationLockOrder(t *testing.T) {
	const pnFirst, pnLast, lidFirst, lidLast = "555:0", "555:7", "9555_1:0", "9555_1:7"
	putSession := func(s *SQLStore, ctx context.Context, address string) error {
		return s.PutSession(ctx, address, []byte{2})
	}
	for name, test := range map[string]struct {
		put         func(s *SQLStore, ctx context.Context, address string) error
		first, last string
		emptyLast   bool
	}{
		"sessions under the LID":          {putSession, lidFirst, lidLast, false},
		"empty session under the LID":     {putSession, lidFirst, lidLast, true},
		"sessions under the phone number": {putSession, pnFirst, pnLast, false},
		"identities under the LID": {func(s *SQLStore, ctx context.Context, address string) error {
			_, err := s.db.Exec(ctx, putIdentityQuery, s.JID, address, make([]byte, 32))
			return err
		}, lidFirst, lidLast, false},
		"sender keys under the LID": {func(s *SQLStore, ctx context.Context, address string) error {
			return s.PutSenderKey(ctx, "group", address, []byte{2})
		}, lidFirst, lidLast, false},
	} {
		t.Run(name, func(t *testing.T) {
			s := addressRangeStore(t, dbutil.Postgres)
			ctx := t.Context()
			// Without indexes, rows come in the order in which they were written.
			s.db.RawDB.SetMaxOpenConns(2)
			s.db.RawDB.SetMaxIdleConns(2)
			var conns [2]*sql.Conn
			for i := range conns {
				conn, err := s.db.RawDB.Conn(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = conn.ExecContext(ctx, "SET enable_indexscan=off; SET enable_bitmapscan=off"); err != nil {
					t.Fatal(err)
				}
				conns[i] = conn
			}
			for _, conn := range conns {
				if err := conn.Close(); err != nil {
					t.Fatal(err)
				}
			}
			for _, address := range []string{pnLast, pnFirst} {
				if err := s.PutSession(ctx, address, []byte{1}); err != nil {
					t.Fatal(err)
				}
				if err := s.PutIdentity(ctx, address, [32]byte{1}); err != nil {
					t.Fatal(err)
				}
				if err := s.PutSenderKey(ctx, "group", address, []byte{1}); err != nil {
					t.Fatal(err)
				}
			}
			if test.emptyLast {
				if err := s.PutSession(ctx, lidLast, nil); err != nil {
					t.Fatal(err)
				}
			}
			moved := make(chan error, 1)
			err := s.db.DoTxn(ctx, nil, func(txn context.Context) error {
				if err := test.put(s, txn, test.first); err != nil {
					return err
				}
				go func() {
					pn, lid := types.NewJID("555", types.DefaultUserServer), types.NewJID("9555", types.HiddenUserServer)
					moved <- s.MigratePNToLID(ctx, pn, lid)
				}()
				for waiting := false; !waiting; time.Sleep(5 * time.Millisecond) {
					select {
					case err := <-moved:
						moved <- err
						return errors.New("the move didn't wait for the first row")
					default:
					}
					const query = `SELECT EXISTS(SELECT 1 FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))`
					if err := s.db.QueryRow(txn, query).Scan(&waiting); err != nil {
						return err
					}
				}
				return test.put(s, txn, test.last)
			})
			if err != nil {
				t.Error("write:", err)
			}
			if err = <-moved; err != nil {
				t.Error("move:", err)
			}
		})
	}
}

// Applications bring their own SQLite, and IS [NOT] DISTINCT FROM needs version 3.39.
func TestMigrationQueriesWorkOnOlderSQLite(t *testing.T) {
	for _, query := range []string{
		migratePNToLIDIdentityKeysQuery, migratePNToLIDSessionsQuery, migratePNToLIDSenderKeysQuery, deleteEmptySessionsQuery,
	} {
		if strings.Contains(query, "DISTINCT FROM") {
			t.Errorf("needs a newer SQLite: %s", query)
		}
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
