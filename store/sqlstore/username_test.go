//go:build cgo

// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package sqlstore_test

import (
	"context"
	"database/sql"
	"testing"

	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/store/sqlstore"
	"github.com/polymorfa/hypermeow/types"
)

var (
	usernameTestLID  = types.NewJID("100000011111111", types.HiddenUserServer)
	usernameTestLID2 = types.NewJID("100000022222222", types.HiddenUserServer)
)

func newUsernameTestStore(t *testing.T) (*sqlstore.SQLStore, func() *sqlstore.SQLStore, func() int) {
	t.Helper()
	container, device := newKyberTestDevice(t)
	reopen := func() *sqlstore.SQLStore { return sqlstore.NewSQLStore(container, *device.ID) }
	raw, err := sql.Open("sqlite3", "file:"+t.Name()+"?mode=memory&cache=shared&_foreign_keys=on")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	for _, query := range []string{
		"CREATE TABLE contact_writes (jid TEXT)",
		"CREATE TRIGGER contact_insert AFTER INSERT ON whatsmeow_contacts BEGIN INSERT INTO contact_writes VALUES (new.their_jid); END",
		"CREATE TRIGGER contact_update AFTER UPDATE ON whatsmeow_contacts BEGIN INSERT INTO contact_writes VALUES (new.their_jid); END",
	} {
		if _, err := raw.Exec(query); err != nil {
			t.Fatal(err)
		}
	}
	return reopen(), reopen, func() (count int) {
		t.Helper()
		if err := raw.QueryRow("SELECT COUNT(*) FROM contact_writes").Scan(&count); err != nil {
			t.Fatal(err)
		}
		return
	}
}

func requireUsername(t *testing.T, contacts *sqlstore.SQLStore, jid types.JID, username, deleted string) {
	t.Helper()
	contact, err := contacts.GetContact(context.Background(), jid)
	if err != nil {
		t.Fatal(err)
	}
	if contact.Username != username || contact.DeletedUsername != deleted {
		t.Fatalf("contact = %q (deleted %q), want %q (deleted %q)", contact.Username, contact.DeletedUsername, username, deleted)
	}
	all, err := contacts.GetAllContacts(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if all[jid].Username != username || all[jid].DeletedUsername != deleted {
		t.Fatalf("contact in list = %+v, want %q (deleted %q)", all[jid], username, deleted)
	}
}

func TestRemovedUsernameIsKeptUntilCleared(t *testing.T) {
	ctx := context.Background()
	contacts, reopen, writes := newUsernameTestStore(t)
	if err := contacts.PutContactUsername(ctx, usernameTestLID, "someone"); err != nil {
		t.Fatal(err)
	}
	if removed, err := contacts.RemoveContactUsername(ctx, usernameTestLID, true); err != nil || removed != "someone" {
		t.Fatalf("removed = %q, %v", removed, err)
	}
	requireUsername(t, contacts, usernameTestLID, "", "someone")
	contacts = reopen()
	requireUsername(t, contacts, usernameTestLID, "", "someone")

	before := writes()
	if removed, err := contacts.RemoveContactUsername(ctx, usernameTestLID, true); err != nil || removed != "" {
		t.Fatalf("second removal = %q, %v", removed, err)
	}
	if err := contacts.PutManyContactUsernames(ctx, []store.ContactUsernameEntry{{JID: usernameTestLID}}); err != nil {
		t.Fatal(err)
	}
	if err := contacts.ClearDeletedUsernames(ctx, []types.JID{usernameTestLID2}); err != nil {
		t.Fatal(err)
	}
	if after := writes(); after != before {
		t.Fatalf("%d writes without a change", after-before)
	}
	requireUsername(t, contacts, usernameTestLID, "", "someone")

	// A store that didn't do the removal itself must find it.
	contacts = reopen()
	if err := contacts.ClearDeletedUsernames(ctx, []types.JID{usernameTestLID, usernameTestLID2}); err != nil {
		t.Fatal(err)
	}
	requireUsername(t, contacts, usernameTestLID, "", "")
	requireUsername(t, reopen(), usernameTestLID, "", "")
}

func TestNewUsernameReplacesDeletedOne(t *testing.T) {
	ctx := context.Background()
	for name, put := range map[string]func(*sqlstore.SQLStore) error{
		"single": func(s *sqlstore.SQLStore) error { return s.PutContactUsername(ctx, usernameTestLID, "new") },
		"batch": func(s *sqlstore.SQLStore) error {
			return s.PutManyContactUsernames(ctx, []store.ContactUsernameEntry{{JID: usernameTestLID, Username: "new"}, {JID: usernameTestLID2, Username: "other"}})
		},
		"contact sync": func(s *sqlstore.SQLStore) error {
			return s.PutAllContactNames(ctx, []store.ContactEntry{{JID: usernameTestLID, Username: "new", UsernameSet: true}})
		},
	} {
		t.Run(name, func(t *testing.T) {
			contacts, reopen, _ := newUsernameTestStore(t)
			if err := contacts.PutContactUsername(ctx, usernameTestLID, "old"); err != nil {
				t.Fatal(err)
			}
			if _, err := contacts.RemoveContactUsername(ctx, usernameTestLID, true); err != nil {
				t.Fatal(err)
			}
			if err := put(contacts); err != nil {
				t.Fatal(err)
			}
			requireUsername(t, contacts, usernameTestLID, "new", "")
			// The old deleted username must not come back.
			contacts = reopen()
			if err := contacts.ClearDeletedUsernames(ctx, []types.JID{usernameTestLID}); err != nil {
				t.Fatal(err)
			}
			requireUsername(t, contacts, usernameTestLID, "new", "")
			if removed, err := contacts.RemoveContactUsername(ctx, usernameTestLID, false); err != nil || removed != "new" {
				t.Fatalf("removed = %q, %v", removed, err)
			}
			requireUsername(t, reopen(), usernameTestLID, "", "")
		})
	}
}

func TestContactSyncWithoutUsernameKeepsDeletedOne(t *testing.T) {
	ctx := context.Background()
	contacts, _, _ := newUsernameTestStore(t)
	if err := contacts.PutContactUsername(ctx, usernameTestLID, "old"); err != nil {
		t.Fatal(err)
	}
	if _, err := contacts.RemoveContactUsername(ctx, usernameTestLID, true); err != nil {
		t.Fatal(err)
	}
	if err := contacts.PutAllContactNames(ctx, []store.ContactEntry{{JID: usernameTestLID, FullName: "Name", UsernameSet: true}}); err != nil {
		t.Fatal(err)
	}
	requireUsername(t, contacts, usernameTestLID, "", "old")
}

func TestUnchangedUsernamesAreNotWritten(t *testing.T) {
	ctx := context.Background()
	contacts, reopen, writes := newUsernameTestStore(t)
	entries := func() []store.ContactUsernameEntry {
		return []store.ContactUsernameEntry{{JID: usernameTestLID, Username: "one"}, {JID: usernameTestLID2, Username: "two"}}
	}
	if err := contacts.PutManyContactUsernames(ctx, entries()); err != nil {
		t.Fatal(err)
	}
	before := writes()
	for _, s := range []*sqlstore.SQLStore{contacts, reopen()} {
		for _, batch := range [][]store.ContactUsernameEntry{entries(), entries()[:1]} {
			if err := s.PutManyContactUsernames(ctx, batch); err != nil {
				t.Fatal(err)
			}
		}
	}
	if after := writes(); after != before {
		t.Fatalf("%d writes for unchanged usernames", after-before)
	}
	changed := entries()
	changed[1].Username = "three"
	if err := reopen().PutManyContactUsernames(ctx, changed); err != nil {
		t.Fatal(err)
	}
	if after := writes(); after != before+1 {
		t.Fatalf("%d writes for one changed username", after-before)
	}
}
