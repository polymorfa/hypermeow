//go:build cgo

// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package upgrades

import (
	"database/sql"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	"go.mau.fi/util/dbutil"
)

func TestSQLiteUpgradeFromV22AddsDeletedUsername(t *testing.T) {
	ctx := t.Context()
	for name, prepare := range map[string]string{
		"column missing": "ALTER TABLE whatsmeow_contacts DROP COLUMN deleted_username",
		"column present": "",
	} {
		t.Run(name, func(t *testing.T) {
			rawDB, err := sql.Open("sqlite3", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			rawDB.SetMaxOpenConns(1)
			t.Cleanup(func() { _ = rawDB.Close() })
			db, err := dbutil.NewWithDB(rawDB, "sqlite3")
			if err != nil {
				t.Fatal(err)
			}
			db.VersionTable = "whatsmeow_version"
			db.UpgradeTable = Table
			if err = db.Upgrade(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err = db.Exec(ctx, prepare+"; UPDATE whatsmeow_version SET version=22"); err != nil {
				t.Fatal(err)
			}
			if err = db.Upgrade(ctx); err != nil {
				t.Fatal(err)
			}
			exists, err := db.ColumnExists(ctx, "whatsmeow_contacts", "deleted_username")
			if err != nil || !exists {
				t.Fatalf("deleted_username exists = %t, %v", exists, err)
			}
		})
	}
}
