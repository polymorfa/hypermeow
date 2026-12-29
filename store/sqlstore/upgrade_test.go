//go:build cgo

// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package sqlstore

import (
	"crypto/rand"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/lib/pq"
	_ "github.com/mattn/go-sqlite3"
	"go.mau.fi/util/dbutil"
	whatsmeow "go.mau.fi/whatsmeow/store/sqlstore/upgrades"
	"golang.org/x/sync/errgroup"

	"github.com/polymorfa/hypermeow/store/sqlstore/upgrades"
)

func migrationDB(t *testing.T, dialect dbutil.Dialect) *Container {
	t.Helper()
	if dialect == dbutil.SQLite {
		db, err := sql.Open("sqlite3", ":memory:?_foreign_keys=on")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		db.SetMaxOpenConns(1)
		return NewWithDB(db, "sqlite3", nil)
	}
	dsn := os.Getenv("HYPERMEOW_TEST_POSTGRES")
	if dsn == "" {
		t.Skip("set HYPERMEOW_TEST_POSTGRES to a test database")
	}
	cfg, err := pq.NewConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := "upgrade_" + strings.ToLower(rand.Text())
	cfg.Runtime["search_path"] = schema
	connector, err := pq.NewConnectorConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	t.Cleanup(func() { _ = db.Close() })
	if _, err = db.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := db.Exec("DROP SCHEMA " + schema + " CASCADE"); err != nil {
			t.Error(err)
		}
	})
	return NewWithDB(db, "postgres", nil)
}

func TestWhatsmeowUpgrade(t *testing.T) {
	for _, dialect := range []dbutil.Dialect{dbutil.SQLite, dbutil.Postgres} {
		for _, version := range []int{16, 18} {
			t.Run(fmt.Sprintf("%s/v%d", dialect, version), func(t *testing.T) {
				testWhatsmeowUpgrade(t, migrationDB(t, dialect), version)
			})
		}
	}
}

func testWhatsmeowUpgrade(t *testing.T, c *Container, version int) {
	ctx := t.Context()
	db := c.db
	upstream := db.Child(db.VersionTable, whatsmeow.Table, nil)
	if err := upstream.Upgrade(ctx); err != nil {
		t.Fatal(err)
	}
	if version == 18 {
		if err := db.Child(db.VersionTable, upgrades.Table[:18], nil).Upgrade(ctx); err != nil {
			t.Fatal(err)
		}
	}
	_, err := db.Exec(ctx, `INSERT INTO whatsmeow_device (
		jid, registration_id, noise_key, identity_key, signed_pre_key, signed_pre_key_id,
		signed_pre_key_sig, adv_key, adv_details, adv_account_sig, adv_account_sig_key, adv_device_sig
	) VALUES ('device', 1, $1, $1, $1, 1, $2, $1, $1, $2, $1, $2)`, make([]byte, 32), make([]byte, 64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(ctx, `INSERT INTO whatsmeow_chat_settings (our_jid, chat_jid, wasa_root_secret_id)
		VALUES ('device', 'chat', 'existing')`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = c.Upgrade(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err = upstream.Upgrade(ctx); err != nil {
		t.Fatal(err)
	}
	var v, compat int
	var secret string
	err = db.QueryRow(ctx, `SELECT version, compat, wasa_root_secret_id
		FROM whatsmeow_version CROSS JOIN whatsmeow_chat_settings WHERE our_jid='device' AND chat_jid='chat'`).Scan(&v, &compat, &secret)
	if err != nil || v != len(upgrades.Table) || compat != 8 || secret != "existing" {
		t.Fatalf("version %d/%d, secret %q, error %v", v, compat, secret, err)
	}
	checkSenderIndex(t, db, true)
}

func checkSenderIndex(t *testing.T, db *dbutil.Database, want bool) {
	t.Helper()
	query := "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type='index' AND name=$1)"
	if db.Dialect == dbutil.Postgres {
		query = "SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname=current_schema() AND indexname=$1)"
	}
	var exists bool
	if err := db.QueryRow(t.Context(), query, "whatsmeow_sender_keys_sender_idx").Scan(&exists); err != nil || exists != want {
		t.Fatalf("sender index exists = %t, want %t, error %v", exists, want, err)
	}
}

func TestUpgradeRollback(t *testing.T) {
	for _, dialect := range []dbutil.Dialect{dbutil.SQLite, dbutil.Postgres} {
		t.Run(dialect.String(), func(t *testing.T) {
			ctx := t.Context()
			c := migrationDB(t, dialect)
			db := c.db
			if err := db.Child(db.VersionTable, whatsmeow.Table, nil).Upgrade(ctx); err != nil {
				t.Fatal(err)
			}
			// Force the last statement of v22 to fail after the v19 repair.
			if _, err := db.Exec(ctx, "CREATE TABLE whatsmeow_kyber_state (id INTEGER)"); err != nil {
				t.Fatal(err)
			}
			if err := c.Upgrade(ctx); err == nil || !strings.Contains(err.Error(), "whatsmeow_kyber_state") {
				t.Fatalf("expected conflicting table, got %v", err)
			}
			var version int
			if err := db.QueryRow(ctx, "SELECT version FROM whatsmeow_version").Scan(&version); err != nil || version != 16 {
				t.Fatalf("after rollback: version %d, error %v", version, err)
			}
			checkSenderIndex(t, db, false)
			if _, err := db.Exec(ctx, "DROP TABLE whatsmeow_kyber_state"); err != nil {
				t.Fatal(err)
			}
			if err := c.Upgrade(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestConcurrentPostgresUpgrade(t *testing.T) {
	c := migrationDB(t, dbutil.Postgres)
	ctx := t.Context()
	if err := c.db.Child(c.db.VersionTable, whatsmeow.Table, nil).Upgrade(ctx); err != nil {
		t.Fatal(err)
	}
	var group errgroup.Group
	for range 2 {
		group.Go(func() error {
			return NewWithDB(c.db.RawDB, "postgres", nil).Upgrade(ctx)
		})
	}
	if err := group.Wait(); err != nil {
		t.Fatal(err)
	}
}
