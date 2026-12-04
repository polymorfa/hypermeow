// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/polymorfa/libsignal-protocol-go/state/record"
	libsignalstore "github.com/polymorfa/libsignal-protocol-go/state/store"
)

// KyberPreKeyIDLimit is the exclusive upper bound of a Kyber prekey ID. WhatsApp
// encodes the ID in 3 bytes and wraps its counter below 2^24-1
// (WASignalPQTypes.PQ_PRE_KEY_NON_INCLUSIVE_UPPER_BORDER).
const KyberPreKeyIDLimit = 1<<24 - 1

// ErrKyberPreKeyIDInUse is returned by a KyberPreKeyStore asked to store a key
// under an ID that still holds another key, which can happen after the ID
// counter wraps. The existing key is kept.
var ErrKyberPreKeyIDInUse = errors.New("kyber prekey ID is still in use")

// KyberPreKey is a signed ML-KEM-1024 prekey owned by this device.
type KyberPreKey struct {
	KeyID uint32
	// Seed is the 64-byte ML-KEM-1024 decapsulation key seed (d || z).
	Seed []byte
	// Signature is the identity key's XEdDSA signature over the 1568-byte public key.
	Signature [64]byte
	// LastResort keys stay on the server and survive use; one-time keys are
	// deleted after a peer uses them.
	LastResort bool
	Uploaded   bool
	CreatedAt  time.Time
}

// Record converts the key to its libsignal form.
func (k *KyberPreKey) Record() *record.KyberPreKey {
	return &record.KyberPreKey{
		ID:         k.KeyID,
		Seed:       k.Seed,
		Signature:  k.Signature[:],
		Timestamp:  k.CreatedAt.UnixMilli(),
		LastResort: k.LastResort,
	}
}

// PublicKey returns the 1568-byte ML-KEM-1024 encapsulation key.
func (k *KyberPreKey) PublicKey() ([]byte, error) {
	return k.Record().PublicKey()
}

// KyberPreKeyStore persists this device's Kyber prekeys and its PQ migration
// state. It is optional: a store without it leaves post-quantum Signal off.
type KyberPreKeyStore interface {
	// ReserveKyberPreKeyIDs advances the ID counter by count and returns the
	// first reserved ID. IDs wrap below KyberPreKeyIDLimit, starting at 1.
	ReserveKyberPreKeyIDs(ctx context.Context, count uint32) (uint32, error)
	// PutKyberPreKeys inserts or replaces keys by ID.
	PutKyberPreKeys(ctx context.Context, keys []*KyberPreKey) error
	GetKyberPreKey(ctx context.Context, id uint32) (*KyberPreKey, error)
	RemoveKyberPreKeys(ctx context.Context, ids []uint32) error
	MarkKyberPreKeysUploaded(ctx context.Context, ids []uint32) error
	// GetLatestKyberLastResortKey returns the most recently created uploaded
	// last-resort key, or nil. It orders by creation time, not ID, because IDs
	// wrap at KyberPreKeyIDLimit.
	GetLatestKyberLastResortKey(ctx context.Context) (*KyberPreKey, error)
	GetPQMigrated(ctx context.Context) (bool, error)
	SetPQMigrated(ctx context.Context, migrated bool) error
}

// KyberPreKeyIDAt returns the ID offset positions after start, wrapped like
// WAWebUploadPQPrekeysJob does.
func KyberPreKeyIDAt(start, offset uint32) uint32 {
	return (start + offset) % KyberPreKeyIDLimit
}

var _ libsignalstore.KyberPreKey = (*Device)(nil)

// LoadKyberPreKey implements the libsignal Kyber prekey store.
func (device *Device) LoadKyberPreKey(ctx context.Context, id uint32) (*record.KyberPreKey, error) {
	if device.KyberPreKeys == nil {
		return nil, nil
	}
	key, err := device.KyberPreKeys.GetKyberPreKey(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("failed to load kyber prekey %d: %w", id, err)
	} else if key == nil {
		return nil, nil
	}
	return key.Record(), nil
}

// MarkKyberPreKeyUsed deletes a used one-time Kyber prekey and keeps last-resort
// keys, as WACryptoLibrary does with shouldDeleteAfterUse.
func (device *Device) MarkKyberPreKeyUsed(ctx context.Context, id uint32) error {
	if device.KyberPreKeys == nil {
		return nil
	}
	key, err := device.KyberPreKeys.GetKyberPreKey(ctx, id)
	if err != nil {
		return fmt.Errorf("failed to load kyber prekey %d: %w", id, err)
	} else if key == nil || key.LastResort {
		return nil
	}
	if err = device.KyberPreKeys.RemoveKyberPreKeys(ctx, []uint32{id}); err != nil {
		return fmt.Errorf("failed to remove kyber prekey %d: %w", id, err)
	}
	return nil
}

// GenerateKyberPreKey creates an ML-KEM-1024 prekey signed by this device's
// identity key. It is not stored.
func (device *Device) GenerateKyberPreKey(id uint32, lastResort bool) (*KyberPreKey, error) {
	if id >= KyberPreKeyIDLimit {
		return nil, fmt.Errorf("kyber prekey ID %d out of range", id)
	}
	now := time.Now()
	rec, err := record.GenerateKyberPreKey(id, device.GetIdentityKeyPair(), now.UnixMilli(), lastResort)
	if err != nil {
		return nil, fmt.Errorf("failed to generate kyber prekey: %w", err)
	}
	return &KyberPreKey{
		KeyID:      id,
		Seed:       rec.Seed,
		Signature:  [64]byte(rec.Signature),
		LastResort: lastResort,
		CreatedAt:  time.UnixMilli(now.UnixMilli()),
	}, nil
}
