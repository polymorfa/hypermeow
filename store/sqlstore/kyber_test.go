//go:build cgo

// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package sqlstore_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"

	"github.com/polymorfa/libsignal-protocol-go/ecc"

	"github.com/polymorfa/hypermeow/proto/waAdv"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/store/sqlstore"
	"github.com/polymorfa/hypermeow/types"
)

func newKyberTestDevice(t *testing.T) (*sqlstore.Container, *store.Device) {
	t.Helper()
	ctx := context.Background()
	container, err := sqlstore.New(ctx, "sqlite3", "file:"+t.Name()+"?mode=memory&cache=shared&_foreign_keys=on", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = container.Close() })
	device := container.NewDevice()
	jid := types.NewADJID("100000000001", 0, 3)
	device.ID = &jid
	device.Account = &waAdv.ADVSignedDeviceIdentity{Details: []byte{1}, AccountSignature: make([]byte, 64), AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64)}
	if err = container.PutDevice(ctx, device); err != nil {
		t.Fatal(err)
	}
	if device.KyberPreKeys == nil {
		t.Fatal("SQL device has no kyber prekey store")
	}
	return container, device
}

func TestSQLKyberPreKeyStore(t *testing.T) {
	ctx := context.Background()
	container, device := newKyberTestDevice(t)
	kyber := device.KyberPreKeys

	start, err := kyber.ReserveKyberPreKeyIDs(ctx, 11)
	if err != nil || start != 1 {
		t.Fatalf("first reservation = %d, %v; want 1", start, err)
	}
	if start, err = kyber.ReserveKyberPreKeyIDs(ctx, 5); err != nil || start != 12 {
		t.Fatalf("second reservation = %d, %v; want 12", start, err)
	}
	if migrated, err := kyber.GetPQMigrated(ctx); err != nil || migrated {
		t.Fatalf("migrated = %v, %v; want false", migrated, err)
	}

	lastResort, err := device.GenerateKyberPreKey(11, true)
	if err != nil {
		t.Fatal(err)
	}
	oneTime, err := device.GenerateKyberPreKey(1, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = kyber.PutKyberPreKeys(ctx, []*store.KyberPreKey{lastResort, oneTime}); err != nil {
		t.Fatal(err)
	}
	if latest, err := kyber.GetLatestKyberLastResortKey(ctx); err != nil || latest != nil {
		t.Fatalf("unuploaded last-resort key returned: %v, %v", latest, err)
	}
	if err = kyber.MarkKyberPreKeysUploaded(ctx, []uint32{1, 11}); err != nil {
		t.Fatal(err)
	}
	latest, err := kyber.GetLatestKyberLastResortKey(ctx)
	if err != nil || latest == nil || latest.KeyID != 11 || !latest.Uploaded || !latest.LastResort {
		t.Fatalf("latest last-resort key = %+v, %v", latest, err)
	}
	if !bytes.Equal(latest.Seed, lastResort.Seed) || latest.Signature != lastResort.Signature || !latest.CreatedAt.Equal(lastResort.CreatedAt) {
		t.Fatal("stored last-resort key differs from the generated one")
	}
	pub, err := latest.PublicKey()
	if err != nil || len(pub) != 1568 {
		t.Fatalf("public key length %d, %v", len(pub), err)
	}
	identity := ecc.NewDjbECPublicKey(*device.IdentityKey.Pub)
	if !ecc.VerifySignature(identity, pub, latest.Signature) {
		t.Fatal("kyber signature does not verify against the identity key")
	}

	// libsignal consumes keys through the Device: one-time keys go, last resort stays.
	for _, id := range []uint32{1, 11} {
		rec, err := device.LoadKyberPreKey(ctx, id)
		if err != nil || rec == nil {
			t.Fatalf("load %d: %v, %v", id, rec, err)
		}
		if err = device.MarkKyberPreKeyUsed(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	if key, err := kyber.GetKyberPreKey(ctx, 1); err != nil || key != nil {
		t.Fatalf("used one-time key survived: %v, %v", key, err)
	}
	if key, err := kyber.GetKyberPreKey(ctx, 11); err != nil || key == nil {
		t.Fatalf("last-resort key removed after use: %v, %v", key, err)
	}

	if err = kyber.SetPQMigrated(ctx, true); err != nil {
		t.Fatal(err)
	}
	if migrated, err := kyber.GetPQMigrated(ctx); err != nil || !migrated {
		t.Fatalf("migrated = %v, %v; want true", migrated, err)
	}
	if start, err = kyber.ReserveKyberPreKeyIDs(ctx, 1); err != nil || start != 17 {
		t.Fatalf("migration flag changed the ID counter: %d, %v", start, err)
	}

	if err = container.DeleteDevice(ctx, device); err != nil {
		t.Fatal(err)
	}
	other := sqlstore.NewSQLStore(container, *device.ID)
	if key, err := other.GetKyberPreKey(ctx, 11); err != nil || key != nil {
		t.Fatalf("device deletion kept kyber keys: %v, %v", key, err)
	}
	if migrated, err := other.GetPQMigrated(ctx); err != nil || migrated {
		t.Fatalf("device deletion kept kyber state: %v, %v", migrated, err)
	}
}

func TestKyberPreKeyIDsWrapBelowLimit(t *testing.T) {
	if got := store.KyberPreKeyIDAt(store.KyberPreKeyIDLimit-1, 1); got != 0 {
		t.Fatalf("wrap = %d, want 0", got)
	}
	if got := store.KyberPreKeyIDAt(store.KyberPreKeyIDLimit-2, 5); got != 3 {
		t.Fatalf("wrap = %d, want 3", got)
	}
}

// After the ID counter wraps, a reserved ID can still hold a live key. The
// store keeps that key instead of replacing its seed.
func TestSQLKyberPreKeyStoreKeepsKeyOnIDCollision(t *testing.T) {
	ctx := context.Background()
	_, device := newKyberTestDevice(t)
	kyber := device.KyberPreKeys
	original, err := device.GenerateKyberPreKey(5, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = kyber.PutKyberPreKeys(ctx, []*store.KyberPreKey{original}); err != nil {
		t.Fatal(err)
	}
	replacement, err := device.GenerateKyberPreKey(5, false)
	if err != nil {
		t.Fatal(err)
	}
	other, err := device.GenerateKyberPreKey(6, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = kyber.PutKyberPreKeys(ctx, []*store.KyberPreKey{other, replacement}); !errors.Is(err, store.ErrKyberPreKeyIDInUse) {
		t.Fatalf("got %v, want ErrKyberPreKeyIDInUse", err)
	}
	if key, err := kyber.GetKyberPreKey(ctx, 5); err != nil || key == nil || !bytes.Equal(key.Seed, original.Seed) {
		t.Fatal("collision replaced the stored key")
	}
	if key, err := kyber.GetKyberPreKey(ctx, 6); err != nil || key != nil {
		t.Fatal("a refused batch was partly stored")
	}
}

// The latest last-resort key is the newest one, not the highest ID, so it
// stays right after the ID counter wraps.
func TestSQLLatestKyberLastResortKeyAfterIDWrap(t *testing.T) {
	ctx := context.Background()
	_, device := newKyberTestDevice(t)
	kyber := device.KyberPreKeys
	older, err := device.GenerateKyberPreKey(store.KyberPreKeyIDLimit-2, true)
	if err != nil {
		t.Fatal(err)
	}
	newer, err := device.GenerateKyberPreKey(1, true)
	if err != nil {
		t.Fatal(err)
	}
	older.CreatedAt = newer.CreatedAt.Add(-time.Hour)
	if err = kyber.PutKyberPreKeys(ctx, []*store.KyberPreKey{older, newer}); err != nil {
		t.Fatal(err)
	}
	if err = kyber.MarkKyberPreKeysUploaded(ctx, []uint32{older.KeyID, newer.KeyID}); err != nil {
		t.Fatal(err)
	}
	if latest, err := kyber.GetLatestKyberLastResortKey(ctx); err != nil || latest == nil || latest.KeyID != 1 {
		t.Fatalf("latest last-resort key = %+v, %v; want ID 1", latest, err)
	}
}
