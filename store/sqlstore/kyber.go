// Copyright (c) 2026 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"go.mau.fi/libsignal/state/record"
	"go.mau.fi/util/dbutil"

	"go.mau.fi/whatsmeow/store"
)

var _ store.KyberPreKeyStore = (*SQLStore)(nil)

const (
	reserveKyberPreKeyIDsQuery = `
		INSERT INTO whatsmeow_kyber_state (jid, next_key_id, migrated) VALUES ($1, (1 + $2) % 16777215, false)
		ON CONFLICT (jid) DO UPDATE SET next_key_id=(whatsmeow_kyber_state.next_key_id + $2) % 16777215
		RETURNING next_key_id
	`
	getKyberPreKeysMigratedQuery = `SELECT migrated FROM whatsmeow_kyber_state WHERE jid=$1`
	setKyberPreKeysMigratedQuery = `
		INSERT INTO whatsmeow_kyber_state (jid, next_key_id, migrated) VALUES ($1, 1, $2)
		ON CONFLICT (jid) DO UPDATE SET migrated=excluded.migrated
	`
	putKyberPreKeyQuery = `
		INSERT INTO whatsmeow_kyber_pre_keys (jid, key_id, seed, signature, last_resort, uploaded, timestamp)
		VALUES ($1, $2, $3, $4, $5, false, $6)
		ON CONFLICT (jid, key_id) DO NOTHING
	`
	getKyberPreKeyQuery = `
		SELECT key_id, seed, signature, last_resort, timestamp FROM whatsmeow_kyber_pre_keys WHERE jid=$1 AND key_id=$2
	`
	getLatestKyberLastResortKeyQuery = `
		SELECT key_id, seed, signature, last_resort, timestamp FROM whatsmeow_kyber_pre_keys
		WHERE jid=$1 AND last_resort=true AND uploaded=true
		ORDER BY timestamp DESC, key_id DESC
		LIMIT 1
	`
	deleteKyberPreKeyQuery         = `DELETE FROM whatsmeow_kyber_pre_keys WHERE jid=$1 AND key_id=$2`
	markKyberPreKeyAsUploadedQuery = `UPDATE whatsmeow_kyber_pre_keys SET uploaded=true WHERE jid=$1 AND key_id=$2`
)

var scanKyberPreKey = dbutil.ConvertRowFn[*record.KyberPreKey](func(row dbutil.Scannable) (*record.KyberPreKey, error) {
	var key record.KyberPreKey
	err := row.Scan(&key.ID, &key.Seed, &key.Signature, &key.LastResort, &key.Timestamp)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	} else if err != nil {
		return nil, err
	} else if len(key.Seed) != 64 || len(key.Signature) != 64 {
		return nil, ErrInvalidLength
	}
	return &key, nil
})

func (s *SQLStore) ReserveKyberPreKeyIDs(ctx context.Context, count uint32) (uint32, error) {
	if count == 0 || count >= record.KyberPreKeyIDLimit {
		return 0, fmt.Errorf("invalid kyber prekey reservation size %d", count)
	}
	var next uint32
	err := s.db.QueryRow(ctx, reserveKyberPreKeyIDsQuery, s.JID, count).Scan(&next)
	if err != nil {
		return 0, err
	}
	return (next + record.KyberPreKeyIDLimit - count) % record.KyberPreKeyIDLimit, nil
}

func (s *SQLStore) PutKyberPreKeys(ctx context.Context, keys []*record.KyberPreKey) error {
	return s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		for _, key := range keys {
			res, err := s.db.Exec(ctx, putKyberPreKeyQuery, s.JID, key.ID, key.Seed, key.Signature, key.LastResort, key.Timestamp)
			if err != nil {
				return fmt.Errorf("failed to store kyber prekey %d: %w", key.ID, err)
			} else if n, err := res.RowsAffected(); err != nil {
				return fmt.Errorf("failed to store kyber prekey %d: %w", key.ID, err)
			} else if n == 0 {
				return fmt.Errorf("%w: %d", store.ErrKyberPreKeyIDInUse, key.ID)
			}
		}
		return nil
	})
}

func (s *SQLStore) GetKyberPreKey(ctx context.Context, id uint32) (*record.KyberPreKey, error) {
	return scanKyberPreKey(s.db.QueryRow(ctx, getKyberPreKeyQuery, s.JID, id))
}

func (s *SQLStore) GetLatestKyberLastResortKey(ctx context.Context) (*record.KyberPreKey, error) {
	return scanKyberPreKey(s.db.QueryRow(ctx, getLatestKyberLastResortKeyQuery, s.JID))
}

func (s *SQLStore) RemoveKyberPreKeys(ctx context.Context, ids []uint32) error {
	return s.execForKyberPreKeys(ctx, deleteKyberPreKeyQuery, ids)
}

func (s *SQLStore) MarkKyberPreKeysAsUploaded(ctx context.Context, ids []uint32) error {
	return s.execForKyberPreKeys(ctx, markKyberPreKeyAsUploadedQuery, ids)
}

func (s *SQLStore) execForKyberPreKeys(ctx context.Context, query string, ids []uint32) error {
	return s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		for _, id := range ids {
			_, err := s.db.Exec(ctx, query, s.JID, id)
			if err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *SQLStore) GetKyberPreKeysMigrated(ctx context.Context) (migrated bool, err error) {
	err = s.db.QueryRow(ctx, getKyberPreKeysMigratedQuery, s.JID).Scan(&migrated)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return
}

func (s *SQLStore) SetKyberPreKeysMigrated(ctx context.Context, migrated bool) error {
	_, err := s.db.Exec(ctx, setKyberPreKeysMigratedQuery, s.JID, migrated)
	return err
}
