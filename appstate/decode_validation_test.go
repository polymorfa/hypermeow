// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package appstate

import (
	"context"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waServerSync"
	"github.com/polymorfa/hypermeow/proto/waSyncAction"
	"github.com/polymorfa/hypermeow/proto/waSyncdSnapshotRecovery"
	"github.com/polymorfa/hypermeow/store"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type versionTracker struct {
	store.NoopStore
	writes int
}

func (s *versionTracker) PutAppStateVersion(context.Context, string, uint64, [128]byte) error {
	s.writes++
	return nil
}

func (s *versionTracker) DeleteAppStateVersion(context.Context, string) error {
	s.writes++
	return nil
}

func validationProcessor() (*Processor, *versionTracker) {
	db := &versionTracker{}
	proc := NewProcessor(&store.Device{AppState: db}, waLog.Noop)
	proc.keyCache[""] = expandAppStateKeys(make([]byte, 32))
	return proc, db
}

func TestShortSnapshotValue(t *testing.T) {
	proc, db := validationProcessor()
	record := &waServerSync.SyncdRecord{Value: &waServerSync.SyncdValue{Blob: make([]byte, 31)}}
	list := &PatchList{Snapshot: &waServerSync.SyncdSnapshot{Records: []*waServerSync.SyncdRecord{record}}}
	if _, _, err := proc.DecodePatches(t.Context(), list, HashState{}, true); err == nil || db.writes != 0 {
		t.Errorf("writes %d, err %v", db.writes, err)
	}
}

func TestShortRemoveValue(t *testing.T) {
	proc, db := validationProcessor()
	patch := &waServerSync.SyncdPatch{
		Version:   &waServerSync.SyncdVersion{Version: new(uint64(1))},
		Mutations: []*waServerSync.SyncdMutation{{Operation: waServerSync.SyncdMutation_REMOVE.Enum(), Record: &waServerSync.SyncdRecord{}}},
	}
	list := &PatchList{Patches: []*waServerSync.SyncdPatch{patch}}
	if _, _, err := proc.DecodePatches(t.Context(), list, HashState{}, true); err == nil || db.writes != 0 {
		t.Errorf("writes %d, err %v", db.writes, err)
	}
}

func TestShortMutationValue(t *testing.T) {
	proc, _ := validationProcessor()
	for _, size := range []int{32, 47, 48, 49, 0, 31} {
		mutation := &waServerSync.SyncdMutation{Record: &waServerSync.SyncdRecord{Value: &waServerSync.SyncdValue{Blob: make([]byte, size)}}}
		if _, _, _, _, _, err := proc.decodeMutation(t.Context(), mutation, 0, false); err == nil {
			t.Errorf("accepted size %d", size)
		}
	}
}

func TestInvalidPatchIndex(t *testing.T) {
	for _, index := range [][]string{
		nil, {}, {""}, {IndexLabelEdit}, {IndexLabelEdit, ""},
		{IndexLabelAssociationChat, "", "chat"},
		{IndexLabelAssociationMessage, "", "chat", "message", "0", "0"},
		{"future"},
	} {
		proc, db := validationProcessor()
		data, err := proc.EncodePatch(t.Context(), nil, HashState{}, PatchInfo{
			Type: WAPatchRegular,
			Mutations: []MutationInfo{
				{Index: []string{IndexLabelEdit, "1"}, Value: &waSyncAction.SyncActionValue{}},
				{Index: index, Value: &waSyncAction.SyncActionValue{}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		patch := &waServerSync.SyncdPatch{}
		if err = proto.Unmarshal(data, patch); err != nil {
			t.Fatal(err)
		}
		patch.Version = &waServerSync.SyncdVersion{Version: new(uint64(1))}
		mutations, _, err := proc.DecodePatches(t.Context(), &PatchList{Name: WAPatchRegular, Patches: []*waServerSync.SyncdPatch{patch}}, HashState{}, true)
		if len(index) > 0 && index[0] == "future" {
			if err != nil || db.writes != 1 || len(mutations) != 2 || mutations[1].Index[0] != "future" {
				t.Fatalf("valid patch: %v, writes %d, err %v", mutations, db.writes, err)
			}
		} else if err == nil || db.writes != 0 || len(mutations) != 0 {
			t.Errorf("index %q: %d mutations, writes %d, err %v", index, len(mutations), db.writes, err)
		}
	}
}

func TestInvalidRecoveryRecord(t *testing.T) {
	for _, tc := range []struct {
		index string
		size  int
	}{{"[]", 32}, {`["label_edit"]`, 32}, {`["label_edit","1"]`, 31}} {
		proc, db := validationProcessor()
		record := &waSyncdSnapshotRecovery.SyncdPlainTextRecord{Value: &waSyncAction.SyncActionData{Index: []byte(tc.index)}, Mac: make([]byte, tc.size)}
		mutations, err := proc.ProcessRecovery(t.Context(), &waSyncdSnapshotRecovery.SyncdSnapshotRecovery{
			CollectionLthash: make([]byte, 128),
			MutationRecords:  []*waSyncdSnapshotRecovery.SyncdPlainTextRecord{record},
		})
		if err == nil || db.writes != 0 || len(mutations) != 0 {
			t.Errorf("%v: %d mutations, writes %d, err %v", tc, len(mutations), db.writes, err)
		}
	}
}
