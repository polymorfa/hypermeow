// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package appstate

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waServerSync"
	"github.com/polymorfa/hypermeow/proto/waSyncAction"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/util/cbcutil"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type mutationKeyTestStore struct {
	store.NoopStore
	keys map[string]*store.AppStateSyncKey
	macs map[string][]byte
}

func newMutationKeyTestStore() *mutationKeyTestStore {
	return &mutationKeyTestStore{
		keys: make(map[string]*store.AppStateSyncKey),
		macs: make(map[string][]byte),
	}
}

func (s *mutationKeyTestStore) PutAppStateSyncKey(_ context.Context, id []byte, key store.AppStateSyncKey) error {
	cp := key
	s.keys[hex.EncodeToString(id)] = &cp
	return nil
}

func (s *mutationKeyTestStore) GetAppStateSyncKey(_ context.Context, id []byte) (*store.AppStateSyncKey, error) {
	return s.keys[hex.EncodeToString(id)], nil
}

func (s *mutationKeyTestStore) PutAppStateMutationMACs(_ context.Context, name string, _ uint64, mutations []store.AppStateMutationMAC) error {
	for _, m := range mutations {
		s.macs[name+":"+hex.EncodeToString(m.IndexMAC)] = bytes.Clone(m.ValueMAC)
	}
	return nil
}

func (s *mutationKeyTestStore) DeleteAppStateMutationMACs(_ context.Context, name string, indexMACs [][]byte) error {
	for _, mac := range indexMACs {
		delete(s.macs, name+":"+hex.EncodeToString(mac))
	}
	return nil
}

func (s *mutationKeyTestStore) GetAppStateMutationMAC(_ context.Context, name string, indexMAC []byte) ([]byte, error) {
	return s.macs[name+":"+hex.EncodeToString(indexMAC)], nil
}

func TestGetMissingKeyIDsIncludesPatchMutationKeys(t *testing.T) {
	ctx := context.Background()
	mem := newMutationKeyTestStore()
	activeKeyID := []byte{0, 1, 0, 0, 0, 2}
	oldRemoveKeyID := []byte{0, 1, 0, 0, 0, 1}
	oldSetKeyID := []byte{0, 2, 0, 0, 0, 3}
	if err := mem.PutAppStateSyncKey(ctx, activeKeyID, store.AppStateSyncKey{Data: bytes.Repeat([]byte{0x11}, 32)}); err != nil {
		t.Fatal(err)
	}

	proc := NewProcessor(&store.Device{AppStateKeys: mem, AppState: mem}, waLog.Noop)
	pl := &PatchList{
		Name: WAPatchRegular,
		Patches: []*waServerSync.SyncdPatch{{
			KeyID: &waServerSync.KeyId{ID: activeKeyID},
			Mutations: []*waServerSync.SyncdMutation{
				{
					Operation: waServerSync.SyncdMutation_REMOVE.Enum(),
					Record:    &waServerSync.SyncdRecord{KeyID: &waServerSync.KeyId{ID: oldRemoveKeyID}},
				},
				{
					Operation: waServerSync.SyncdMutation_REMOVE.Enum(),
					Record:    &waServerSync.SyncdRecord{KeyID: &waServerSync.KeyId{ID: oldRemoveKeyID}},
				},
				{
					Operation: waServerSync.SyncdMutation_SET.Enum(),
					Record:    &waServerSync.SyncdRecord{KeyID: &waServerSync.KeyId{ID: oldSetKeyID}},
				},
				{
					Operation: waServerSync.SyncdMutation_REMOVE.Enum(),
					Record:    &waServerSync.SyncdRecord{KeyID: &waServerSync.KeyId{ID: []byte{}}},
				},
			},
		}},
	}

	missing := proc.GetMissingKeyIDs(ctx, pl)
	if len(missing) != 2 {
		t.Fatalf("missing key count = %d (%x), want 2", len(missing), missing)
	}
	if !bytes.Equal(missing[0], oldRemoveKeyID) || !bytes.Equal(missing[1], oldSetKeyID) {
		t.Fatalf("missing keys = %x, want [%x %x]", missing, oldRemoveKeyID, oldSetKeyID)
	}
}

func TestDecodePatchesMissingRemoveMutationKeyReportedByGetMissingKeyIDs(t *testing.T) {
	ctx := context.Background()
	mem := newMutationKeyTestStore()
	activeKeyID := []byte{0, 1, 0, 0, 0, 2}
	activeKeyData := bytes.Repeat([]byte{0x22}, 32)
	oldKeyID := []byte{0, 1, 0, 0, 0, 1}
	oldKeyData := bytes.Repeat([]byte{0x11}, 32)
	if err := mem.PutAppStateSyncKey(ctx, activeKeyID, store.AppStateSyncKey{Data: activeKeyData}); err != nil {
		t.Fatal(err)
	}

	oldKeys := expandAppStateKeys(oldKeyData)
	activeKeys := expandAppStateKeys(activeKeyData)

	indexBytes := []byte(`["mute","12345@s.whatsapp.net"]`)
	indexMAC := concatAndHMAC(sha256.New, oldKeys.Index, indexBytes)
	actionData, err := proto.Marshal(&waSyncAction.SyncActionData{
		Index: indexBytes,
		Value: &waSyncAction.SyncActionValue{
			Timestamp: proto.Int64(1700000000000),
		},
		Version: proto.Int32(2),
	})
	if err != nil {
		t.Fatal(err)
	}
	ciphertext, err := cbcutil.Encrypt(oldKeys.ValueEncryption, bytes.Repeat([]byte{0xaa}, 16), actionData)
	if err != nil {
		t.Fatal(err)
	}
	prevValueMAC := generateContentMAC(waServerSync.SyncdMutation_SET, ciphertext, oldKeyID, oldKeys.ValueMAC)
	removeValueMAC := generateContentMAC(waServerSync.SyncdMutation_REMOVE, ciphertext, oldKeyID, oldKeys.ValueMAC)

	// Seed the prior SET state so the REMOVE patch validates cleanly up to decryption.
	initialState := HashState{Version: 1}
	if _, err := initialState.updateHash([]*waServerSync.SyncdMutation{{
		Operation: waServerSync.SyncdMutation_SET.Enum(),
		Record: &waServerSync.SyncdRecord{
			Index: &waServerSync.SyncdIndex{Blob: indexMAC},
			Value: &waServerSync.SyncdValue{Blob: append(bytes.Clone(ciphertext), prevValueMAC...)},
			KeyID: &waServerSync.KeyId{ID: oldKeyID},
		},
	}}, func([]byte, int) ([]byte, error) { return nil, nil }); err != nil {
		t.Fatal(err)
	}
	if err := mem.PutAppStateMutationMACs(ctx, string(WAPatchRegularHigh), 1, []store.AppStateMutationMAC{{
		IndexMAC: indexMAC,
		ValueMAC: prevValueMAC,
	}}); err != nil {
		t.Fatal(err)
	}

	removeMut := &waServerSync.SyncdMutation{
		Operation: waServerSync.SyncdMutation_REMOVE.Enum(),
		Record: &waServerSync.SyncdRecord{
			Index: &waServerSync.SyncdIndex{Blob: indexMAC},
			Value: &waServerSync.SyncdValue{Blob: append(bytes.Clone(ciphertext), removeValueMAC...)},
			KeyID: &waServerSync.KeyId{ID: oldKeyID},
		},
	}
	nextState := initialState
	nextState.Version = 2
	if _, err := nextState.updateHash([]*waServerSync.SyncdMutation{removeMut}, func(mac []byte, _ int) ([]byte, error) {
		return mem.GetAppStateMutationMAC(ctx, string(WAPatchRegularHigh), mac)
	}); err != nil {
		t.Fatal(err)
	}

	patch := &waServerSync.SyncdPatch{
		Version:     &waServerSync.SyncdVersion{Version: proto.Uint64(2)},
		Mutations:   []*waServerSync.SyncdMutation{removeMut},
		SnapshotMAC: nextState.generateSnapshotMAC(WAPatchRegularHigh, activeKeys.SnapshotMAC),
		KeyID:       &waServerSync.KeyId{ID: activeKeyID},
	}
	patch.PatchMAC = generatePatchMAC(patch, WAPatchRegularHigh, activeKeys.PatchMAC, 2)

	pl := &PatchList{
		Name:    WAPatchRegularHigh,
		Patches: []*waServerSync.SyncdPatch{patch},
	}

	proc := NewProcessor(&store.Device{AppStateKeys: mem, AppState: mem}, waLog.Noop)
	_, _, err = proc.DecodePatches(ctx, pl, initialState, true)
	if !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("DecodePatches error = %v, want ErrKeyNotFound", err)
	}

	missing := proc.GetMissingKeyIDs(ctx, pl)
	if len(missing) != 1 || !bytes.Equal(missing[0], oldKeyID) {
		t.Fatalf("GetMissingKeyIDs = %x, want [%x]", missing, oldKeyID)
	}
}
