// Copyright (c) 2025 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package upgrades

import (
	"context"
	"embed"
	"slices"

	"go.mau.fi/util/dbutil"
)

//go:embed *.sql
var upgrades embed.FS

var Table = dbutil.BuildUpgradeTable().WithFS(upgrades).
	WithRaw(18, 19, 8, "Remember the active WASA root secret per bot", dbutil.TxnModeOn, upgradeWASA).
	Finish()

func upgradeWASA(ctx context.Context, db *dbutil.Database) error {
	// Inspect the table on the current search path, even if other schemas have a copy.
	rows, err := db.Query(ctx, "SELECT * FROM whatsmeow_chat_settings LIMIT 0")
	if err != nil {
		return err
	}
	columns, err := rows.Columns()
	_ = rows.Close()
	if err != nil {
		return err
	}
	// whatsmeow v16 added this column in place of HyperMeow's sender index.
	// Earlier releases could commit v17 and v18 before hitting the duplicate column.
	if slices.Contains(columns, "wasa_root_secret_id") {
		_, err = db.Exec(ctx, "CREATE INDEX IF NOT EXISTS whatsmeow_sender_keys_sender_idx ON whatsmeow_sender_keys (our_jid, sender_id)")
	} else {
		_, err = db.Exec(ctx, "ALTER TABLE whatsmeow_chat_settings ADD COLUMN wasa_root_secret_id TEXT NOT NULL DEFAULT '';")
	}
	return err
}
