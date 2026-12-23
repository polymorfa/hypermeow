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
	WithRaw(22, 23, 8, "Keep a deleted username until the phone number of the contact is known", dbutil.TxnModeOn,
		addColumnIfMissing("whatsmeow_contacts", "deleted_username", "TEXT")).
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
