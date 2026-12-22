// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package appstate

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"reflect"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waServerSync"
	"github.com/polymorfa/hypermeow/proto/waSyncAction"
	"github.com/polymorfa/hypermeow/proto/waUserPassword"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type memoryAppStateStore struct {
	versions map[string]HashState
	macs     map[string]map[string][]byte
	keys     map[string]store.AppStateSyncKey
	latestID []byte
}

func newMemoryAppStateStore(keyID, keyData []byte) *memoryAppStateStore {
	s := &memoryAppStateStore{
		versions: make(map[string]HashState),
		macs:     make(map[string]map[string][]byte),
		keys:     make(map[string]store.AppStateSyncKey),
		latestID: bytes.Clone(keyID),
	}
	s.keys[hex.EncodeToString(keyID)] = store.AppStateSyncKey{Data: bytes.Clone(keyData)}
	return s
}

func (s *memoryAppStateStore) PutAppStateSyncKey(_ context.Context, id []byte, key store.AppStateSyncKey) error {
	s.keys[hex.EncodeToString(id)] = key
	s.latestID = bytes.Clone(id)
	return nil
}

func (s *memoryAppStateStore) GetAppStateSyncKey(_ context.Context, id []byte) (*store.AppStateSyncKey, error) {
	key, ok := s.keys[hex.EncodeToString(id)]
	if !ok {
		return nil, nil
	}
	return &key, nil
}

func (s *memoryAppStateStore) GetLatestAppStateSyncKeyID(_ context.Context) ([]byte, error) {
	return bytes.Clone(s.latestID), nil
}

func (s *memoryAppStateStore) GetAllAppStateSyncKeys(_ context.Context) ([]*store.AppStateSyncKey, error) {
	out := make([]*store.AppStateSyncKey, 0, len(s.keys))
	for _, key := range s.keys {
		k := key
		out = append(out, &k)
	}
	return out, nil
}

func (s *memoryAppStateStore) PutAppStateVersion(_ context.Context, name string, version uint64, hash [128]byte) error {
	s.versions[name] = HashState{Version: version, Hash: hash}
	return nil
}

func (s *memoryAppStateStore) GetAppStateVersion(_ context.Context, name string) (uint64, [128]byte, error) {
	st := s.versions[name]
	return st.Version, st.Hash, nil
}

func (s *memoryAppStateStore) DeleteAppStateVersion(_ context.Context, name string) error {
	delete(s.versions, name)
	delete(s.macs, name)
	return nil
}

func (s *memoryAppStateStore) PutAppStateMutationMACs(_ context.Context, name string, _ uint64, mutations []store.AppStateMutationMAC) error {
	if s.macs[name] == nil {
		s.macs[name] = make(map[string][]byte)
	}
	for _, m := range mutations {
		s.macs[name][hex.EncodeToString(m.IndexMAC)] = bytes.Clone(m.ValueMAC)
	}
	return nil
}

func (s *memoryAppStateStore) DeleteAppStateMutationMACs(_ context.Context, name string, indexMACs [][]byte) error {
	for _, indexMAC := range indexMACs {
		delete(s.macs[name], hex.EncodeToString(indexMAC))
	}
	return nil
}

func (s *memoryAppStateStore) GetAppStateMutationMAC(_ context.Context, name string, indexMAC []byte) ([]byte, error) {
	return bytes.Clone(s.macs[name][hex.EncodeToString(indexMAC)]), nil
}

func roundTripPatches(t *testing.T, patches ...PatchInfo) []Mutation {
	t.Helper()
	keyID := []byte{1, 2, 3, 4}
	keyData := bytes.Repeat([]byte{0x42}, 32)
	mem := newMemoryAppStateStore(keyID, keyData)
	proc := NewProcessor(&store.Device{AppState: mem, AppStateKeys: mem}, waLog.Noop)

	var all []Mutation
	state := HashState{}
	for i, p := range patches {
		if p.Timestamp.IsZero() {
			p.Timestamp = time.UnixMilli(1700000000000 + int64(i)*1000)
		}
		raw, err := proc.EncodePatch(context.Background(), keyID, state, p)
		if err != nil {
			t.Fatalf("EncodePatch #%d failed: %v", i, err)
		}
		var wirePatch waServerSync.SyncdPatch
		if err := proto.Unmarshal(raw, &wirePatch); err != nil {
			t.Fatalf("unmarshal encoded patch #%d: %v", i, err)
		}
		wirePatch.Version = &waServerSync.SyncdVersion{Version: proto.Uint64(state.Version + 1)}
		mutations, newState, err := proc.DecodePatches(context.Background(), &PatchList{
			Name:    p.Type,
			Patches: []*waServerSync.SyncdPatch{&wirePatch},
		}, state, true)
		if err != nil {
			t.Fatalf("DecodePatches #%d failed: %v", i, err)
		}
		state = newState
		all = append(all, mutations...)
	}
	return all
}

func validChatLockSecretCode() *waUserPassword.UserPassword {
	return &waUserPassword.UserPassword{
		Encoding:        waUserPassword.UserPassword_UTF8.Enum(),
		Transformer:     waUserPassword.UserPassword_PBKDF2_HMAC_SHA512.Enum(),
		TransformedData: bytes.Repeat([]byte{0xaa}, 32),
		TransformerArg: []*waUserPassword.UserPassword_TransformerArg{
			{
				Key: proto.String("iterations"),
				Value: &waUserPassword.UserPassword_TransformerArg_Value{
					Value: &waUserPassword.UserPassword_TransformerArg_Value_AsUnsignedInteger{AsUnsignedInteger: 100000},
				},
			},
			{
				Key: proto.String("salt"),
				Value: &waUserPassword.UserPassword_TransformerArg_Value{
					Value: &waUserPassword.UserPassword_TransformerArg_Value_AsBlob{AsBlob: bytes.Repeat([]byte{0xbb}, 16)},
				},
			},
		},
	}
}

func TestBuildLockChat(t *testing.T) {
	chat := types.NewJID("15551234567", types.DefaultUserServer)
	patch, err := BuildLockChat(chat, true)
	if err != nil {
		t.Fatal(err)
	}
	if patch.Type != WAPatchRegularLow || len(patch.Mutations) != 1 {
		t.Fatalf("patch = %#v", patch)
	}
	decoded := roundTripPatches(t, patch)
	if len(decoded) != 1 {
		t.Fatalf("decoded len = %d, want 1", len(decoded))
	}
	m := decoded[0]
	if m.Operation != waServerSync.SyncdMutation_SET || m.Version != 7 || !reflect.DeepEqual(m.Index, []string{IndexLock, chat.String()}) {
		t.Fatalf("decoded mutation = %#v", m)
	}
	if m.Action.GetLockChatAction().Locked == nil || !m.Action.GetLockChatAction().GetLocked() {
		t.Fatalf("lock action = %#v", m.Action.GetLockChatAction())
	}

	unlockPatch, err := BuildLockChat(chat, false)
	if err != nil {
		t.Fatal(err)
	}
	decodedUnlock := roundTripPatches(t, unlockPatch)
	if decodedUnlock[0].Action.GetLockChatAction().Locked == nil || decodedUnlock[0].Action.GetLockChatAction().GetLocked() {
		t.Fatalf("unlock action = %#v", decodedUnlock[0].Action.GetLockChatAction())
	}

	if _, err := BuildLockChat(types.EmptyJID, true); err == nil {
		t.Fatal("empty JID accepted")
	}
	if _, err := BuildLockChat(types.NewJID("", types.DefaultUserServer), true); err == nil {
		t.Fatal("server-only JID accepted")
	}
}

func TestBuildChatLockSettings(t *testing.T) {
	sc := validChatLockSecretCode()
	patch, err := BuildChatLockSettings(true, sc)
	if err != nil {
		t.Fatal(err)
	}
	// Mutate caller copy to confirm builder cloned it.
	sc.TransformedData[0] = 0x00

	decoded := roundTripPatches(t, patch)
	if len(decoded) != 1 {
		t.Fatalf("decoded len = %d, want 1", len(decoded))
	}
	m := decoded[0]
	if m.Version != 7 || !reflect.DeepEqual(m.Index, []string{IndexSettingChatLock}) {
		t.Fatalf("decoded mutation = %#v", m)
	}
	got := m.Action.GetChatLockSettings()
	if got.HideLockedChats == nil || !got.GetHideLockedChats() || got.GetSecretCode() == nil {
		t.Fatalf("settings = %#v", got)
	}
	if got.GetSecretCode().GetTransformedData()[0] != 0xaa {
		t.Fatalf("secret code was not cloned")
	}

	// Nil secret code is valid (hiding disabled / no secret code configured).
	noCodePatch, err := BuildChatLockSettings(false, nil)
	if err != nil {
		t.Fatal(err)
	}
	decodedNoCode := roundTripPatches(t, noCodePatch)
	if decodedNoCode[0].Action.GetChatLockSettings().GetHideLockedChats() || decodedNoCode[0].Action.GetChatLockSettings().GetSecretCode() != nil {
		t.Fatalf("no-code settings = %#v", decodedNoCode[0].Action.GetChatLockSettings())
	}

	// Invalid transformer rejected.
	badTransformer := validChatLockSecretCode()
	badTransformer.Transformer = waUserPassword.UserPassword_PBKDF2_HMAC_SHA384.Enum()
	if _, err := BuildChatLockSettings(true, badTransformer); err == nil {
		t.Fatal("incompatible transformer accepted")
	}

	// Missing salt rejected.
	noSalt := validChatLockSecretCode()
	noSalt.TransformerArg = noSalt.TransformerArg[:1]
	if _, err := BuildChatLockSettings(true, noSalt); err == nil {
		t.Fatal("missing salt accepted")
	}
}

func TestBuildFavorites(t *testing.T) {
	chat1 := types.NewJID("15551234567", types.DefaultUserServer)
	chat2 := types.NewJID("120363000000000001", types.GroupServer)
	patch, err := BuildFavorites([]types.JID{chat1, chat2})
	if err != nil {
		t.Fatal(err)
	}
	if patch.Type != WAPatchRegularHigh || len(patch.Mutations) != 1 {
		t.Fatalf("patch = %#v", patch)
	}
	decoded := roundTripPatches(t, patch)
	m := decoded[0]
	if m.Version != 1 || !reflect.DeepEqual(m.Index, []string{IndexFavorites}) {
		t.Fatalf("decoded mutation = %#v", m)
	}
	favs := m.Action.GetFavoritesAction().GetFavorites()
	if len(favs) != 2 || favs[0].GetID() != chat1.String() || favs[1].GetID() != chat2.String() {
		t.Fatalf("favorites = %#v", favs)
	}

	// Empty list clears favorites.
	clearPatch, err := BuildFavorites(nil)
	if err != nil {
		t.Fatal(err)
	}
	decodedClear := roundTripPatches(t, clearPatch)
	if decodedClear[0].Action.GetFavoritesAction() == nil || len(decodedClear[0].Action.GetFavoritesAction().GetFavorites()) != 0 {
		t.Fatalf("clear favorites = %#v", decodedClear[0].Action.GetFavoritesAction())
	}

	if _, err := BuildFavorites([]types.JID{chat1, types.EmptyJID}); err == nil {
		t.Fatal("empty JID in favorites accepted")
	}
}

func TestBuildNoteEditAndDelete(t *testing.T) {
	chat := types.NewJID("15551234567", types.DefaultUserServer)
	createdAt := time.UnixMilli(1700000123000)
	wantID := GenerateNoteID(chat)
	if wantID == "" {
		t.Fatal("GenerateNoteID returned empty string")
	}
	if GenerateNoteID(types.EmptyJID) != "" {
		t.Fatal("GenerateNoteID accepted empty JID")
	}

	patch, err := BuildNoteEdit("", chat, waSyncAction.NoteEditAction_UNSTRUCTURED, "VIP customer", createdAt)
	if err != nil {
		t.Fatal(err)
	}
	if patch.Type != WAPatchRegularLow || len(patch.Mutations) != 1 {
		t.Fatalf("patch = %#v", patch)
	}
	decoded := roundTripPatches(t, patch)
	m := decoded[0]
	if m.Version != 7 || !reflect.DeepEqual(m.Index, []string{IndexNoteEdit, wantID}) {
		t.Fatalf("decoded mutation = %#v", m)
	}
	act := m.Action.GetNoteEditAction()
	if act.GetType() != waSyncAction.NoteEditAction_UNSTRUCTURED || act.GetChatJID() != chat.String() || act.GetUnstructuredContent() != "VIP customer" || act.GetCreatedAt() != createdAt.UnixMilli() || act.GetDeleted() {
		t.Fatalf("note action = %#v", act)
	}

	delPatch, err := BuildNoteDelete(wantID)
	if err != nil {
		t.Fatal(err)
	}
	decodedDel := roundTripPatches(t, delPatch)
	dm := decodedDel[0]
	if dm.Version != 7 || !reflect.DeepEqual(dm.Index, []string{IndexNoteEdit, wantID}) || !dm.Action.GetNoteEditAction().GetDeleted() {
		t.Fatalf("delete mutation = %#v", dm)
	}

	if _, err := BuildNoteEdit("", types.EmptyJID, waSyncAction.NoteEditAction_UNSTRUCTURED, "x", createdAt); err == nil {
		t.Fatal("empty JID accepted")
	}
	if _, err := BuildNoteEdit("", chat, waSyncAction.NoteEditAction_NoteType(0), "x", createdAt); err == nil {
		t.Fatal("invalid note type accepted")
	}
	if _, err := BuildNoteDelete(""); err == nil {
		t.Fatal("empty note ID accepted on delete")
	}
}

func TestBuildThreadPin(t *testing.T) {
	botChat := types.NewMetaAIJID
	patch, err := BuildThreadPin(botChat, "thread-123", true)
	if err != nil {
		t.Fatal(err)
	}
	if patch.Type != WAPatchRegularLow || len(patch.Mutations) != 1 {
		t.Fatalf("patch = %#v", patch)
	}
	decoded := roundTripPatches(t, patch)
	m := decoded[0]
	if m.Version != 7 || !reflect.DeepEqual(m.Index, []string{IndexThreadPin, botChat.String(), "thread-123"}) {
		t.Fatalf("decoded mutation = %#v", m)
	}
	if m.Action.GetThreadPinAction().Pinned == nil || !m.Action.GetThreadPinAction().GetPinned() {
		t.Fatalf("thread pin action = %#v", m.Action.GetThreadPinAction())
	}

	unpinPatch, err := BuildThreadPin(botChat, "thread-123", false)
	if err != nil {
		t.Fatal(err)
	}
	decodedUnpin := roundTripPatches(t, unpinPatch)
	if decodedUnpin[0].Action.GetThreadPinAction().Pinned == nil || decodedUnpin[0].Action.GetThreadPinAction().GetPinned() {
		t.Fatalf("thread unpin action = %#v", decodedUnpin[0].Action.GetThreadPinAction())
	}

	if _, err := BuildThreadPin(types.EmptyJID, "thread-123", true); err == nil {
		t.Fatal("empty JID accepted")
	}
	if _, err := BuildThreadPin(botChat, "   ", true); err == nil {
		t.Fatal("whitespace thread ID accepted")
	}
}

func TestBuildLabelReordering(t *testing.T) {
	ids := []int32{3, 1, 2}
	patch, err := BuildLabelReordering(ids)
	if err != nil {
		t.Fatal(err)
	}
	ids[0] = 99
	if patch.Type != WAPatchRegular || len(patch.Mutations) != 1 {
		t.Fatalf("patch = %#v", patch)
	}
	decoded := roundTripPatches(t, patch)
	m := decoded[0]
	if m.Version != 3 || !reflect.DeepEqual(m.Index, []string{IndexLabelReordering}) {
		t.Fatalf("decoded mutation = %#v", m)
	}
	if !reflect.DeepEqual(m.Action.GetLabelReorderingAction().GetSortedLabelIDs(), []int32{3, 1, 2}) {
		t.Fatalf("sorted label IDs = %#v", m.Action.GetLabelReorderingAction().GetSortedLabelIDs())
	}

	if _, err := BuildLabelReordering(nil); err == nil {
		t.Fatal("empty sorted label IDs accepted")
	}
}

func TestBuildLabelSublistSetAndRemove(t *testing.T) {
	chat := types.NewJID("15551234567", types.DefaultUserServer)
	setPatch, err := BuildLabelSublist(16, chat, 2)
	if err != nil {
		t.Fatal(err)
	}
	removePatch, err := BuildLabelSublistRemove(16, chat)
	if err != nil {
		t.Fatal(err)
	}
	if setPatch.Type != WAPatchRegular || removePatch.Type != WAPatchRegular {
		t.Fatalf("patch types = %q, %q", setPatch.Type, removePatch.Type)
	}

	// Roundtrip SET followed by REMOVE through EncodePatch and DecodePatches to verify LTHash and MACs.
	decoded := roundTripPatches(t, setPatch, removePatch)
	if len(decoded) != 2 {
		t.Fatalf("decoded len = %d, want 2", len(decoded))
	}
	setMut, rmMut := decoded[0], decoded[1]
	wantIndex := []string{IndexLabelSublist, "16", chat.String()}
	if setMut.Operation != waServerSync.SyncdMutation_SET || setMut.Version != 1 || !reflect.DeepEqual(setMut.Index, wantIndex) {
		t.Fatalf("set mutation = %#v", setMut)
	}
	if setMut.Action.GetLabelSublistAction().SubListID == nil || setMut.Action.GetLabelSublistAction().GetSubListID() != 2 {
		t.Fatalf("set sublist action = %#v", setMut.Action.GetLabelSublistAction())
	}
	if rmMut.Operation != waServerSync.SyncdMutation_REMOVE || rmMut.Version != 1 || !reflect.DeepEqual(rmMut.Index, wantIndex) {
		t.Fatalf("remove mutation = %#v", rmMut)
	}

	if _, err := BuildLabelSublist(16, types.EmptyJID, 2); err == nil {
		t.Fatal("empty JID accepted on set")
	}
	if _, err := BuildLabelSublistRemove(16, types.EmptyJID); err == nil {
		t.Fatal("empty JID accepted on remove")
	}
}

func TestEncodePatchRefusesRemovalWithoutSet(t *testing.T) {
	patch, err := BuildLabelSublistRemove(16, types.NewJID("15551234567", types.DefaultUserServer))
	if err != nil {
		t.Fatal(err)
	}
	keyID := []byte{1, 2, 3, 4}
	mem := newMemoryAppStateStore(keyID, bytes.Repeat([]byte{0x42}, 32))
	proc := NewProcessor(&store.Device{AppState: mem, AppStateKeys: mem}, waLog.Noop)
	if _, err = proc.EncodePatch(t.Context(), keyID, HashState{}, patch); !errors.Is(err, ErrMissingPreviousSetValueOperation) {
		t.Fatalf("err = %v, want ErrMissingPreviousSetValueOperation", err)
	}
}

func TestBuildCallLog(t *testing.T) {
	creator := types.NewJID("15551234567", types.DefaultUserServer)
	outgoing := &waSyncAction.CallLogRecord{
		CallCreatorJID: proto.String(creator.String()),
		CallID:         proto.String("CALL-OUT-1"),
		IsIncoming:     proto.Bool(false),
		CallResult:     waSyncAction.CallLogRecord_CONNECTED.Enum(),
		StartTime:      proto.Int64(1700000000),
		Duration:       proto.Int64(42),
		IsVideo:        proto.Bool(true),
		CallType:       waSyncAction.CallLogRecord_REGULAR.Enum(),
	}
	patch, err := BuildCallLog(outgoing)
	if err != nil {
		t.Fatal(err)
	}
	// Mutate caller copy to verify cloning.
	outgoing.Duration = proto.Int64(999)
	if patch.Type != WAPatchRegular || len(patch.Mutations) != 1 {
		t.Fatalf("patch = %#v", patch)
	}
	decoded := roundTripPatches(t, patch)
	m := decoded[0]
	if m.Version != 1 || !reflect.DeepEqual(m.Index, []string{IndexCallLog, creator.String(), "CALL-OUT-1", "0"}) {
		t.Fatalf("outgoing mutation = %#v", m)
	}
	gotRec := m.Action.GetCallLogAction().GetCallLogRecord()
	if gotRec.GetDuration() != 42 || gotRec.GetIsIncoming() || !gotRec.GetIsVideo() || gotRec.GetCallResult() != waSyncAction.CallLogRecord_CONNECTED {
		t.Fatalf("outgoing record = %#v", gotRec)
	}

	incoming := &waSyncAction.CallLogRecord{
		CallCreatorJID: proto.String(creator.String()),
		CallID:         proto.String("CALL-IN-1"),
		IsIncoming:     proto.Bool(true),
		CallResult:     waSyncAction.CallLogRecord_MISSED.Enum(),
		StartTime:      proto.Int64(1700000100),
	}
	inPatch, err := BuildCallLog(incoming)
	if err != nil {
		t.Fatal(err)
	}
	decodedIn := roundTripPatches(t, inPatch)
	if !reflect.DeepEqual(decodedIn[0].Index, []string{IndexCallLog, creator.String(), "CALL-IN-1", "1"}) {
		t.Fatalf("incoming index = %#v", decodedIn[0].Index)
	}

	invalid := []*waSyncAction.CallLogRecord{
		nil,
		{CallCreatorJID: proto.String("bad-jid"), CallID: proto.String("c1"), IsIncoming: proto.Bool(false), CallResult: waSyncAction.CallLogRecord_CONNECTED.Enum(), StartTime: proto.Int64(1)},
		{CallCreatorJID: proto.String(creator.String()), CallID: proto.String(""), IsIncoming: proto.Bool(false), CallResult: waSyncAction.CallLogRecord_CONNECTED.Enum(), StartTime: proto.Int64(1)},
		{CallCreatorJID: proto.String(creator.String()), CallID: proto.String("c1"), CallResult: waSyncAction.CallLogRecord_CONNECTED.Enum(), StartTime: proto.Int64(1)},
		{CallCreatorJID: proto.String(creator.String()), CallID: proto.String("c1"), IsIncoming: proto.Bool(false), StartTime: proto.Int64(1)},
		{CallCreatorJID: proto.String(creator.String()), CallID: proto.String("c1"), IsIncoming: proto.Bool(false), CallResult: waSyncAction.CallLogRecord_CONNECTED.Enum()},
	}
	for i, rec := range invalid {
		if _, err := BuildCallLog(rec); err == nil {
			t.Fatalf("invalid record %d accepted", i)
		}
	}
}
