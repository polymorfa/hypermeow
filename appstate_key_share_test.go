// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type memAppStateKeyStore struct {
	mu       sync.Mutex
	keys     map[string]store.AppStateSyncKey
	putCalls map[string]int
	getErr   map[string]error
}

func newMemAppStateKeyStore() *memAppStateKeyStore {
	return &memAppStateKeyStore{
		keys:     make(map[string]store.AppStateSyncKey),
		putCalls: make(map[string]int),
		getErr:   make(map[string]error),
	}
}

func (m *memAppStateKeyStore) PutAppStateSyncKey(_ context.Context, id []byte, key store.AppStateSyncKey) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := hex.EncodeToString(id)
	m.putCalls[k]++
	m.keys[k] = store.AppStateSyncKey{
		Data:        append([]byte(nil), key.Data...),
		Fingerprint: append([]byte(nil), key.Fingerprint...),
		Timestamp:   key.Timestamp,
	}
	return nil
}

func (m *memAppStateKeyStore) GetAppStateSyncKey(_ context.Context, id []byte) (*store.AppStateSyncKey, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := hex.EncodeToString(id)
	if err := m.getErr[k]; err != nil {
		return nil, err
	}
	val, ok := m.keys[k]
	if !ok {
		return nil, nil
	}
	cp := store.AppStateSyncKey{
		Data:        append([]byte(nil), val.Data...),
		Fingerprint: append([]byte(nil), val.Fingerprint...),
		Timestamp:   val.Timestamp,
	}
	return &cp, nil
}

func (m *memAppStateKeyStore) GetLatestAppStateSyncKeyID(context.Context) ([]byte, error) {
	return nil, nil
}

func (m *memAppStateKeyStore) GetAllAppStateSyncKeys(context.Context) ([]*store.AppStateSyncKey, error) {
	return nil, nil
}

func newAppStateKeyShareTestClient(keyStore *memAppStateKeyStore) *Client {
	id := types.NewJID("15550001111", types.DefaultUserServer)
	dev := &store.Device{
		ID:           &id,
		AppStateKeys: keyStore,
		AppState:     &store.NoopStore{},
	}
	cli := NewClient(dev, waLog.Noop)
	return cli
}

func makeSyncKey(id, data []byte, ts int64) *waE2E.AppStateSyncKey {
	return &waE2E.AppStateSyncKey{
		KeyID: &waE2E.AppStateSyncKeyId{KeyID: id},
		KeyData: &waE2E.AppStateSyncKeyData{
			KeyData:   data,
			Timestamp: new(ts),
			Fingerprint: &waE2E.AppStateSyncKeyFingerprint{
				RawID:         new(uint32(1)),
				CurrentIndex:  new(uint32(0)),
				DeviceIndexes: []uint32{0},
			},
		},
	}
}

func TestHandleAppStateSyncKeyShareKeepsExistingKeyOnMismatch(t *testing.T) {
	ctx := context.Background()
	keyID := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06}
	origData := bytes.Repeat([]byte{0xAA}, 32)
	newData := bytes.Repeat([]byte{0xBB}, 32)

	for _, requested := range []bool{false, true} {
		name := "unrequested"
		if requested {
			name = "requested"
		}
		t.Run(name, func(t *testing.T) {
			ks := newMemAppStateKeyStore()
			ks.keys[hex.EncodeToString(keyID)] = store.AppStateSyncKey{
				Data:        origData,
				Fingerprint: []byte{1, 2, 3},
				Timestamp:   1000,
			}
			cli := newAppStateKeyShareTestClient(ks)
			if requested {
				cli.appStateKeyRequests = map[string]time.Time{
					hex.EncodeToString(keyID): time.Now(),
				}
			}

			cli.handleAppStateSyncKeyShare(ctx, &waE2E.AppStateSyncKeyShare{
				Keys: []*waE2E.AppStateSyncKey{makeSyncKey(keyID, newData, 2000)},
			})

			if got := ks.putCalls[hex.EncodeToString(keyID)]; got != 0 {
				t.Fatalf("PutAppStateSyncKey calls = %d, want 0", got)
			}
			stored, err := ks.GetAppStateSyncKey(ctx, keyID)
			if err != nil || stored == nil {
				t.Fatalf("GetAppStateSyncKey = (%v, %v), want existing key", stored, err)
			}
			if !bytes.Equal(stored.Data, origData) || stored.Timestamp != 1000 {
				t.Fatalf("stored key mutated to data=%x ts=%d, want data=%x ts=1000", stored.Data, stored.Timestamp, origData)
			}
		})
	}
}

func TestHandleAppStateSyncKeyShareBehavior(t *testing.T) {
	ctx := context.Background()
	existingID := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06}
	sameID := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x07}
	newID := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x08}
	emptyDataID := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x09}
	errID := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x0a}

	origData := bytes.Repeat([]byte{0x11}, 32)
	sameData := bytes.Repeat([]byte{0x22}, 32)
	newData := bytes.Repeat([]byte{0x33}, 32)

	ks := newMemAppStateKeyStore()
	ks.keys[hex.EncodeToString(existingID)] = store.AppStateSyncKey{Data: origData, Timestamp: 100}
	ks.keys[hex.EncodeToString(sameID)] = store.AppStateSyncKey{Data: sameData, Timestamp: 150}
	ks.getErr[hex.EncodeToString(errID)] = errors.New("db read error")

	cli := newAppStateKeyShareTestClient(ks)
	cli.handleAppStateSyncKeyShare(ctx, &waE2E.AppStateSyncKeyShare{
		Keys: []*waE2E.AppStateSyncKey{
			makeSyncKey(existingID, bytes.Repeat([]byte{0xFF}, 32), 200),
			makeSyncKey(sameID, sameData, 250),
			makeSyncKey(newID, newData, 300),
			{KeyID: &waE2E.AppStateSyncKeyId{KeyID: emptyDataID}},
			makeSyncKey(errID, bytes.Repeat([]byte{0x44}, 32), 400),
		},
	})

	if got := ks.putCalls[hex.EncodeToString(existingID)]; got != 0 {
		t.Fatalf("existing mismatched key Put calls = %d, want 0", got)
	}
	if !bytes.Equal(ks.keys[hex.EncodeToString(existingID)].Data, origData) {
		t.Fatal("existing mismatched key was overwritten")
	}
	if got := ks.putCalls[hex.EncodeToString(sameID)]; got != 0 {
		t.Fatalf("existing identical key Put calls = %d, want 0", got)
	}
	if got := ks.putCalls[hex.EncodeToString(newID)]; got != 1 {
		t.Fatalf("new key Put calls = %d, want 1", got)
	}
	if !bytes.Equal(ks.keys[hex.EncodeToString(newID)].Data, newData) {
		t.Fatal("new key was not stored with expected data")
	}
	if got := ks.putCalls[hex.EncodeToString(emptyDataID)]; got != 0 {
		t.Fatalf("empty-data key Put calls = %d, want 0", got)
	}
	if got := ks.putCalls[hex.EncodeToString(errID)]; got != 0 {
		t.Fatalf("get-error key Put calls = %d, want 0", got)
	}
}
