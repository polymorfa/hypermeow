//go:build cgo

// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package upgrades

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	"go.mau.fi/util/dbutil"
)

type sqliteColumnInfo struct {
	Name      string
	Type      string
	NotNull   int
	DfltValue sql.NullString
	PK        int
}

func openTestSQLiteDB(t *testing.T) *dbutil.Database {
	t.Helper()
	rawDB, err := sql.Open("sqlite3", fmt.Sprintf("file:%s?mode=memory&cache=shared&_foreign_keys=on", t.Name()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rawDB.Close() })
	db, err := dbutil.NewWithDB(rawDB, "sqlite3")
	if err != nil {
		t.Fatal(err)
	}
	db.VersionTable = "whatsmeow_version"
	db.UpgradeTable = Table
	return db
}

func readSQLiteTableColumns(t *testing.T, ctx context.Context, db *dbutil.Database, table string) []sqliteColumnInfo {
	t.Helper()
	rows, err := db.Query(ctx, `SELECT name, type, "notnull", dflt_value, pk FROM pragma_table_info(?1) ORDER BY cid`, table)
	if err != nil {
		t.Fatalf("read columns for %s: %v", table, err)
	}
	defer func() { _ = rows.Close() }()
	var cols []sqliteColumnInfo
	for rows.Next() {
		var col sqliteColumnInfo
		if err = rows.Scan(&col.Name, &col.Type, &col.NotNull, &col.DfltValue, &col.PK); err != nil {
			t.Fatalf("scan column for %s: %v", table, err)
		}
		cols = append(cols, col)
	}
	if err = rows.Err(); err != nil {
		t.Fatalf("iterate columns for %s: %v", table, err)
	}
	return cols
}

func seedSQLiteV18Schema(t *testing.T, ctx context.Context, db *dbutil.Database, version int) {
	t.Helper()
	schema := `
CREATE TABLE whatsmeow_version (version INTEGER, compat INTEGER);
INSERT INTO whatsmeow_version (version, compat) VALUES (?1, 8);

CREATE TABLE whatsmeow_device (
	jid TEXT PRIMARY KEY,
	lid TEXT,
	facebook_uuid uuid,
	registration_id BIGINT NOT NULL CHECK ( registration_id >= 0 AND registration_id < 4294967296 ),
	noise_key    bytea NOT NULL CHECK ( length(noise_key) = 32 ),
	identity_key bytea NOT NULL CHECK ( length(identity_key) = 32 ),
	signed_pre_key     bytea   NOT NULL CHECK ( length(signed_pre_key) = 32 ),
	signed_pre_key_id  INTEGER NOT NULL CHECK ( signed_pre_key_id >= 0 AND signed_pre_key_id < 16777216 ),
	signed_pre_key_sig bytea   NOT NULL CHECK ( length(signed_pre_key_sig) = 64 ),
	adv_key             bytea NOT NULL,
	adv_details         bytea NOT NULL,
	adv_account_sig     bytea NOT NULL CHECK ( length(adv_account_sig) = 64 ),
	adv_account_sig_key bytea NOT NULL CHECK ( length(adv_account_sig_key) = 32 ),
	adv_device_sig      bytea NOT NULL CHECK ( length(adv_device_sig) = 64 ),
	platform      TEXT NOT NULL DEFAULT '',
	business_name TEXT NOT NULL DEFAULT '',
	push_name     TEXT NOT NULL DEFAULT '',
	lid_migration_ts BIGINT NOT NULL DEFAULT 0,
	companion_meta_nonce TEXT NOT NULL DEFAULT ''
);

CREATE TABLE whatsmeow_chat_settings (
	our_jid     TEXT,
	chat_jid    TEXT,
	muted_until BIGINT  NOT NULL DEFAULT 0,
	pinned      BOOLEAN NOT NULL DEFAULT false,
	archived    BOOLEAN NOT NULL DEFAULT false,
	PRIMARY KEY (our_jid, chat_jid),
	FOREIGN KEY (our_jid) REFERENCES whatsmeow_device(jid) ON DELETE CASCADE ON UPDATE CASCADE
);

CREATE TABLE whatsmeow_event_buffer (
	our_jid          TEXT   NOT NULL,
	ciphertext_hash  bytea  NOT NULL CHECK ( length(ciphertext_hash) = 32 ),
	plaintext        bytea,
	server_timestamp BIGINT NOT NULL,
	insert_timestamp BIGINT NOT NULL,
	PRIMARY KEY (our_jid, ciphertext_hash),
	FOREIGN KEY (our_jid) REFERENCES whatsmeow_device(jid) ON DELETE CASCADE ON UPDATE CASCADE
);
`
	if _, err := db.Exec(ctx, schema, version); err != nil {
		t.Fatalf("seed v%d schema: %v", version, err)
	}
}

func seedTestDeviceRow(t *testing.T, ctx context.Context, db *dbutil.Database, jid string) {
	t.Helper()
	b32 := make([]byte, 32)
	b64 := make([]byte, 64)
	_, err := db.Exec(ctx, `
INSERT INTO whatsmeow_device (
	jid, registration_id, noise_key, identity_key,
	signed_pre_key, signed_pre_key_id, signed_pre_key_sig,
	adv_key, adv_details, adv_account_sig, adv_account_sig_key, adv_device_sig
) VALUES (?1, 1, ?2, ?2, ?2, 1, ?3, ?2, ?2, ?3, ?2, ?3)
`, jid, b32, b64)
	if err != nil {
		t.Fatalf("insert test device: %v", err)
	}
}

func TestSQLiteUpgradeV18ToLatest(t *testing.T) {
	ctx := t.Context()

	fresh := openTestSQLiteDB(t)
	if err := fresh.Upgrade(ctx); err != nil {
		t.Fatalf("fresh upgrade failed: %v", err)
	}
	assertVersion := func(t *testing.T, db *dbutil.Database, wantVersion, wantCompat int) {
		t.Helper()
		var version, compat int
		if err := db.QueryRow(ctx, "SELECT version, compat FROM whatsmeow_version").Scan(&version, &compat); err != nil {
			t.Fatal(err)
		}
		if version != wantVersion || compat != wantCompat {
			t.Fatalf("version = %d/%d, want %d/%d", version, compat, wantVersion, wantCompat)
		}
	}
	assertMatchesFreshSchema := func(t *testing.T, db *dbutil.Database) {
		t.Helper()
		for _, table := range []string{
			"whatsmeow_chat_settings",
			"whatsmeow_device",
			"whatsmeow_event_buffer",
			"whatsmeow_kyber_pre_keys",
			"whatsmeow_kyber_state",
		} {
			got := readSQLiteTableColumns(t, ctx, db, table)
			want := readSQLiteTableColumns(t, ctx, fresh, table)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("schema mismatch for %s:\n got: %+v\nwant: %+v", table, got, want)
			}
		}
	}
	assertVersion(t, fresh, 22, 8)

	t.Run("column absent", func(t *testing.T) {
		db := openTestSQLiteDB(t)
		seedSQLiteV18Schema(t, ctx, db, 18)
		seedTestDeviceRow(t, ctx, db, "100000000001@s.whatsapp.net")
		if _, err := db.Exec(ctx, `INSERT INTO whatsmeow_chat_settings (our_jid, chat_jid) VALUES ('100000000001@s.whatsapp.net', 'chat@s.whatsapp.net')`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `INSERT INTO whatsmeow_event_buffer (our_jid, ciphertext_hash, server_timestamp, insert_timestamp) VALUES ('100000000001@s.whatsapp.net', ?1, 1, 2)`, make([]byte, 32)); err != nil {
			t.Fatal(err)
		}

		if err := db.Upgrade(ctx); err != nil {
			t.Fatalf("upgrade failed: %v", err)
		}
		assertVersion(t, db, 22, 8)

		var secretID string
		if err := db.QueryRow(ctx, "SELECT wasa_root_secret_id FROM whatsmeow_chat_settings WHERE chat_jid = 'chat@s.whatsapp.net'").Scan(&secretID); err != nil {
			t.Fatal(err)
		}
		if secretID != "" {
			t.Fatalf("wasa_root_secret_id = %q, want empty default", secretID)
		}

		var isHosted bool
		if err := db.QueryRow(ctx, "SELECT is_hosted FROM whatsmeow_device WHERE jid = '100000000001@s.whatsapp.net'").Scan(&isHosted); err != nil {
			t.Fatal(err)
		}
		if isHosted {
			t.Fatal("is_hosted = true, want false default")
		}

		var groupStatus sql.NullBool
		if err := db.QueryRow(ctx, "SELECT group_status FROM whatsmeow_event_buffer").Scan(&groupStatus); err != nil {
			t.Fatal(err)
		}
		if groupStatus.Valid {
			t.Fatalf("group_status = %+v, want NULL", groupStatus)
		}

		assertMatchesFreshSchema(t, db)
	})

	t.Run("v19 column already present", func(t *testing.T) {
		db := openTestSQLiteDB(t)
		seedSQLiteV18Schema(t, ctx, db, 18)
		if _, err := db.Exec(ctx, "ALTER TABLE whatsmeow_chat_settings ADD COLUMN wasa_root_secret_id TEXT NOT NULL DEFAULT ''"); err != nil {
			t.Fatal(err)
		}
		seedTestDeviceRow(t, ctx, db, "100000000001@s.whatsapp.net")
		if _, err := db.Exec(ctx, `INSERT INTO whatsmeow_chat_settings (our_jid, chat_jid, wasa_root_secret_id) VALUES ('100000000001@s.whatsapp.net', 'chat@s.whatsapp.net', 'existing-secret')`); err != nil {
			t.Fatal(err)
		}

		if err := db.Upgrade(ctx); err != nil {
			t.Fatalf("upgrade with existing wasa_root_secret_id failed: %v", err)
		}
		assertVersion(t, db, 22, 8)

		var secretID string
		if err := db.QueryRow(ctx, "SELECT wasa_root_secret_id FROM whatsmeow_chat_settings WHERE chat_jid = 'chat@s.whatsapp.net'").Scan(&secretID); err != nil {
			t.Fatal(err)
		}
		if secretID != "existing-secret" {
			t.Fatalf("wasa_root_secret_id = %q, want %q", secretID, "existing-secret")
		}

		assertMatchesFreshSchema(t, db)
	})

	t.Run("v20 column already present", func(t *testing.T) {
		db := openTestSQLiteDB(t)
		seedSQLiteV18Schema(t, ctx, db, 19)
		if _, err := db.Exec(ctx, "ALTER TABLE whatsmeow_chat_settings ADD COLUMN wasa_root_secret_id TEXT NOT NULL DEFAULT ''"); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, "ALTER TABLE whatsmeow_device ADD COLUMN is_hosted BOOLEAN NOT NULL DEFAULT false"); err != nil {
			t.Fatal(err)
		}
		seedTestDeviceRow(t, ctx, db, "100000000001@s.whatsapp.net")
		if _, err := db.Exec(ctx, `UPDATE whatsmeow_device SET is_hosted = true WHERE jid = '100000000001@s.whatsapp.net'`); err != nil {
			t.Fatal(err)
		}

		if err := db.Upgrade(ctx); err != nil {
			t.Fatalf("upgrade with existing is_hosted failed: %v", err)
		}
		assertVersion(t, db, 22, 8)

		var isHosted bool
		if err := db.QueryRow(ctx, "SELECT is_hosted FROM whatsmeow_device WHERE jid = '100000000001@s.whatsapp.net'").Scan(&isHosted); err != nil {
			t.Fatal(err)
		}
		if !isHosted {
			t.Fatal("existing is_hosted = true was not preserved")
		}
		assertMatchesFreshSchema(t, db)
	})

	t.Run("v21 column already present", func(t *testing.T) {
		db := openTestSQLiteDB(t)
		seedSQLiteV18Schema(t, ctx, db, 20)
		if _, err := db.Exec(ctx, "ALTER TABLE whatsmeow_chat_settings ADD COLUMN wasa_root_secret_id TEXT NOT NULL DEFAULT ''"); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, "ALTER TABLE whatsmeow_device ADD COLUMN is_hosted BOOLEAN NOT NULL DEFAULT false"); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, "ALTER TABLE whatsmeow_event_buffer ADD COLUMN group_status BOOLEAN"); err != nil {
			t.Fatal(err)
		}
		seedTestDeviceRow(t, ctx, db, "100000000001@s.whatsapp.net")
		if _, err := db.Exec(ctx, `INSERT INTO whatsmeow_event_buffer (our_jid, ciphertext_hash, server_timestamp, insert_timestamp, group_status) VALUES ('100000000001@s.whatsapp.net', ?1, 1, 2, true)`, make([]byte, 32)); err != nil {
			t.Fatal(err)
		}

		if err := db.Upgrade(ctx); err != nil {
			t.Fatalf("upgrade with existing group_status failed: %v", err)
		}
		assertVersion(t, db, 22, 8)

		var groupStatus sql.NullBool
		if err := db.QueryRow(ctx, "SELECT group_status FROM whatsmeow_event_buffer").Scan(&groupStatus); err != nil {
			t.Fatal(err)
		}
		if !groupStatus.Valid || !groupStatus.Bool {
			t.Fatalf("group_status = %+v, want true", groupStatus)
		}
		assertMatchesFreshSchema(t, db)
	})

	t.Run("v22 tables already present", func(t *testing.T) {
		db := openTestSQLiteDB(t)
		seedSQLiteV18Schema(t, ctx, db, 21)
		if _, err := db.Exec(ctx, "ALTER TABLE whatsmeow_chat_settings ADD COLUMN wasa_root_secret_id TEXT NOT NULL DEFAULT ''"); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, "ALTER TABLE whatsmeow_device ADD COLUMN is_hosted BOOLEAN NOT NULL DEFAULT false"); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, "ALTER TABLE whatsmeow_event_buffer ADD COLUMN group_status BOOLEAN"); err != nil {
			t.Fatal(err)
		}
		seedTestDeviceRow(t, ctx, db, "100000000001@s.whatsapp.net")
		kyberSQL, err := upgrades.ReadFile("22-kyber-pre-keys.sql")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, string(kyberSQL)); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ctx, `INSERT INTO whatsmeow_kyber_state (jid, next_key_id, migrated) VALUES ('100000000001@s.whatsapp.net', 42, true)`); err != nil {
			t.Fatal(err)
		}

		if err := db.Upgrade(ctx); err != nil {
			t.Fatalf("upgrade with existing kyber tables failed: %v", err)
		}
		assertVersion(t, db, 22, 8)

		var nextKeyID int
		var migrated bool
		if err := db.QueryRow(ctx, "SELECT next_key_id, migrated FROM whatsmeow_kyber_state WHERE jid = '100000000001@s.whatsapp.net'").Scan(&nextKeyID, &migrated); err != nil {
			t.Fatal(err)
		}
		if nextKeyID != 42 || !migrated {
			t.Fatalf("kyber state = (%d, %v), want (42, true)", nextKeyID, migrated)
		}
		assertMatchesFreshSchema(t, db)
	})
}
