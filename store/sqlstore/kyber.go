// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"go.mau.fi/util/dbutil"

	"github.com/polymorfa/hypermeow/store"
)

var _ store.KyberPreKeyStore = (*SQLStore)(nil)

const (
	getKyberStateQuery  = `SELECT next_key_id, migrated FROM whatsmeow_kyber_state WHERE jid=$1`
	putKyberNextIDQuery = `
		INSERT INTO whatsmeow_kyber_state (jid, next_key_id, migrated) VALUES ($1, $2, false)
		ON CONFLICT (jid) DO UPDATE SET next_key_id=excluded.next_key_id
	`
	putKyberMigratedQuery = `
		INSERT INTO whatsmeow_kyber_state (jid, next_key_id, migrated) VALUES ($1, 1, $2)
		ON CONFLICT (jid) DO UPDATE SET migrated=excluded.migrated
	`
	putKyberPreKeyQuery = `
		INSERT INTO whatsmeow_kyber_pre_keys (jid, key_id, seed, signature, last_resort, uploaded, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (jid, key_id) DO UPDATE SET seed=excluded.seed, signature=excluded.signature,
			last_resort=excluded.last_resort, uploaded=excluded.uploaded, created_at=excluded.created_at
	`
	kyberPreKeyColumns           = `key_id, seed, signature, last_resort, uploaded, created_at`
	getKyberPreKeyQuery          = `SELECT ` + kyberPreKeyColumns + ` FROM whatsmeow_kyber_pre_keys WHERE jid=$1 AND key_id=$2`
	deleteKyberPreKeyQuery       = `DELETE FROM whatsmeow_kyber_pre_keys WHERE jid=$1 AND key_id=$2`
	markKyberPreKeyUploadedQuery = `UPDATE whatsmeow_kyber_pre_keys SET uploaded=true WHERE jid=$1 AND key_id=$2`
	getLatestKyberLastResortKey  = `
		SELECT ` + kyberPreKeyColumns + ` FROM whatsmeow_kyber_pre_keys
		WHERE jid=$1 AND last_resort=true AND uploaded=true
		ORDER BY created_at DESC, key_id DESC LIMIT 1
	`
)

var scanKyberPreKey = dbutil.ConvertRowFn[*store.KyberPreKey](func(row dbutil.Scannable) (*store.KyberPreKey, error) {
	var key store.KyberPreKey
	var seed, signature []byte
	var createdAt int64
	err := row.Scan(&key.KeyID, &seed, &signature, &key.LastResort, &key.Uploaded, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	} else if err != nil {
		return nil, err
	} else if len(seed) != 64 || len(signature) != 64 {
		return nil, ErrInvalidLength
	}
	key.Seed = seed
	key.Signature = [64]byte(signature)
	key.CreatedAt = time.UnixMilli(createdAt)
	return &key, nil
})

func (s *SQLStore) ReserveKyberPreKeyIDs(ctx context.Context, count uint32) (start uint32, err error) {
	if count == 0 || count >= store.KyberPreKeyIDLimit {
		return 0, fmt.Errorf("invalid kyber prekey reservation size %d", count)
	}
	s.preKeyLock.Lock()
	defer s.preKeyLock.Unlock()
	err = s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		var next uint32
		var migrated bool
		err := s.db.QueryRow(ctx, getKyberStateQuery, s.JID).Scan(&next, &migrated)
		if errors.Is(err, sql.ErrNoRows) {
			next = 1
		} else if err != nil {
			return fmt.Errorf("failed to query next kyber prekey ID: %w", err)
		}
		start = next
		_, err = s.db.Exec(ctx, putKyberNextIDQuery, s.JID, store.KyberPreKeyIDAt(next, count))
		return err
	})
	return
}

func (s *SQLStore) PutKyberPreKeys(ctx context.Context, keys []*store.KyberPreKey) error {
	if len(keys) == 0 {
		return nil
	}
	return s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		for _, key := range keys {
			if len(key.Seed) != 64 || key.KeyID >= store.KyberPreKeyIDLimit {
				return fmt.Errorf("invalid kyber prekey %d", key.KeyID)
			}
			_, err := s.db.Exec(ctx, putKyberPreKeyQuery, s.JID, key.KeyID, key.Seed, key.Signature[:],
				key.LastResort, key.Uploaded, key.CreatedAt.UnixMilli())
			if err != nil {
				return fmt.Errorf("failed to store kyber prekey %d: %w", key.KeyID, err)
			}
		}
		return nil
	})
}

func (s *SQLStore) GetKyberPreKey(ctx context.Context, id uint32) (*store.KyberPreKey, error) {
	return scanKyberPreKey(s.db.QueryRow(ctx, getKyberPreKeyQuery, s.JID, id))
}

func (s *SQLStore) RemoveKyberPreKeys(ctx context.Context, ids []uint32) error {
	return s.execForKyberIDs(ctx, deleteKyberPreKeyQuery, ids)
}

func (s *SQLStore) MarkKyberPreKeysUploaded(ctx context.Context, ids []uint32) error {
	return s.execForKyberIDs(ctx, markKyberPreKeyUploadedQuery, ids)
}

func (s *SQLStore) execForKyberIDs(ctx context.Context, query string, ids []uint32) error {
	if len(ids) == 0 {
		return nil
	}
	return s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		for _, id := range ids {
			if _, err := s.db.Exec(ctx, query, s.JID, id); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *SQLStore) GetLatestKyberLastResortKey(ctx context.Context) (*store.KyberPreKey, error) {
	return scanKyberPreKey(s.db.QueryRow(ctx, getLatestKyberLastResortKey, s.JID))
}

func (s *SQLStore) GetPQMigrated(ctx context.Context) (bool, error) {
	var next uint32
	var migrated bool
	err := s.db.QueryRow(ctx, getKyberStateQuery, s.JID).Scan(&next, &migrated)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return migrated, err
}

func (s *SQLStore) SetPQMigrated(ctx context.Context, migrated bool) error {
	_, err := s.db.Exec(ctx, putKyberMigratedQuery, s.JID, migrated)
	return err
}
