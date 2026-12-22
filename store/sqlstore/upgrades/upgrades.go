// Copyright (c) 2025 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package upgrades

import (
	"context"
	"embed"
	"fmt"

	"go.mau.fi/util/dbutil"
)

//go:embed *.sql
var upgrades embed.FS

var Table = dbutil.BuildUpgradeTable().
	WithFS(upgrades).
	WithRaw(18, 19, 8, "Remember the active WASA root secret per bot", dbutil.TxnModeOn,
		addColumnIfMissing("whatsmeow_chat_settings", "wasa_root_secret_id", "TEXT NOT NULL DEFAULT ''")).
	WithRaw(19, 20, 8, "Remember whether the companion is paired to a hosted (coexistence) account", dbutil.TxnModeOn,
		addColumnIfMissing("whatsmeow_device", "is_hosted", "BOOLEAN NOT NULL DEFAULT false")).
	WithRaw(20, 21, 8, "Retain legacy group publication receipt classification without plaintext", dbutil.TxnModeOn,
		addColumnIfMissing("whatsmeow_event_buffer", "group_status", "BOOLEAN")).
	Finish()

func addColumnIfMissing(table, column, definition string) func(context.Context, *dbutil.Database) error {
	return func(ctx context.Context, db *dbutil.Database) error {
		switch db.Dialect {
		case dbutil.Postgres:
			_, err := db.Exec(ctx, fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s;", table, column, definition))
			return err
		case dbutil.SQLite:
			exists, err := db.ColumnExists(ctx, table, column)
			if err != nil {
				return err
			}
			if exists {
				return nil
			}
			_, err = db.Exec(ctx, fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s;", table, column, definition))
			return err
		default:
			return fmt.Errorf("%w: %s", dbutil.ErrUnsupportedDialect, db.Dialect)
		}
	}
}
