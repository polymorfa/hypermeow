// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"slices"
	"testing"

	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/proto/waSyncdSnapshotRecovery"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/appstate"
	"github.com/polymorfa/hypermeow/proto/waServerSync"
	"github.com/polymorfa/hypermeow/proto/waSyncAction"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	"github.com/polymorfa/hypermeow/util/hkdfutil"
)

type assignmentLIDs struct {
	store.LIDStore
	pn, lid types.JID
}

func (m assignmentLIDs) GetPNForLID(context.Context, types.JID) (types.JID, error) { return m.pn, nil }
func (m assignmentLIDs) GetLIDForPN(context.Context, types.JID) (types.JID, error) { return m.lid, nil }

func TestBusinessAssignments(t *testing.T) {
	ctx := context.Background()
	pn, lid := types.NewJID("peer", types.DefaultUserServer), types.NewJID("alias", types.HiddenUserServer)
	me := types.NewADJID("self", 0, 2)
	cli := &Client{Store: &store.Device{ID: &me, BusinessName: "Shop", LIDs: assignmentLIDs{nil, pn, lid}}}
	apply := func(index, key string, v *waSyncAction.SyncActionValue) []any {
		t.Helper()
		m := appstate.Mutation{Index: []string{index, key}, Action: v, Operation: waServerSync.SyncdMutation_SET}
		if v == nil {
			m.Operation = waServerSync.SyncdMutation_REMOVE
		}
		var out []any
		if err := cli.collectEventsToDispatch(ctx, appstate.WAPatchRegular, []appstate.Mutation{m}, false, &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	check := func(id string) {
		t.Helper()
		for _, jid := range []types.JID{pn, lid} {
			a, err := cli.GetChatAgent(ctx, jid)
			if err != nil || (id == "" && a != nil) || (id != "" && (a == nil || a.ID != id)) {
				t.Fatalf("want %q, got %+v %v", id, a, err)
			}
		}
	}
	assignment := func(id *string) *waSyncAction.SyncActionValue {
		return &waSyncAction.SyncActionValue{ChatAssignment: &waSyncAction.ChatAssignmentAction{DeviceAgentID: id}}
	}
	agent := func(device *int32, deleted bool) *waSyncAction.SyncActionValue {
		return &waSyncAction.SyncActionValue{AgentAction: &waSyncAction.AgentAction{DeviceID: device, IsDeleted: proto.Bool(deleted)}}
	}
	const chat = "agentChatAssignment"
	const device = "deviceAgent"
	apply(chat, lid.String(), assignment(proto.String("a")))
	check("")
	out := apply(device, "a", agent(proto.Int32(2), false))
	if len(out) != 3 || out[2].(*events.ChatAssignment).AgentID != "a" || !out[1].(*events.DeviceAgent).Agent.IsMe {
		t.Fatal(out)
	}
	check("a")
	apply(device, "b", agent(proto.Int32(0), false))
	apply(chat, pn.String(), assignment(proto.String("b")))
	check("b")
	if chats, err := cli.GetAssignedChats(ctx, "a"); err != nil || len(chats) != 0 {
		t.Fatal(chats, err)
	}
	if chats, err := cli.GetAssignedChats(ctx, "b"); err != nil || !slices.Equal(chats, []types.JID{pn}) {
		t.Fatal(chats, err)
	}
	apply(chat, pn.String(), nil)
	apply(chat, pn.String(), &waSyncAction.SyncActionValue{})
	apply(device, "b", &waSyncAction.SyncActionValue{})
	apply(chat, "invalid", assignment(proto.String("a")))
	check("b")
	for _, id := range []*string{nil, proto.String("")} {
		out = apply(chat, lid.String(), assignment(id))
		if len(out) != 2 || out[1].(*events.ChatAssignment).AgentID != "" {
			t.Fatal(out)
		}
		check("")
		apply(chat, lid.String(), assignment(proto.String("a")))
	}
	apply(device, "a", agent(nil, true))
	list, err := cli.GetAgents(ctx)
	if err != nil || len(list) != 2 || !list[0].Deleted || list[0].DeviceID != -1 || list[1].Name != "Shop" {
		t.Fatal(list, err)
	}
	out = apply(device, "a", nil)
	if len(out) != 1 || !out[0].(*events.DeviceAgent).Removed {
		t.Fatal(out)
	}
	check("")
	for _, id := range []string{"a", ""} {
		patch := appstate.BuildChatAssignment(lid, id)
		if patch.Type != "regular" || len(patch.Mutations) != 1 {
			t.Fatal(patch)
		}
		m := patch.Mutations[0]
		if !slices.Equal(m.Index, []string{chat, lid.String()}) || m.Version != 7 || !proto.Equal(m.Value, assignment(proto.String(id))) || m.Value.ChatAssignment.DeviceAgentID == nil {
			t.Fatal(m)
		}
	}
}

type reviewState struct{ store.AppStateStore }

func (reviewState) GetAppStateVersion(context.Context, string) (uint64, [128]byte, error) {
	return 0, [128]byte{}, nil
}
func (reviewState) DeleteAppStateVersion(context.Context, string) error                 { return nil }
func (reviewState) PutAppStateVersion(context.Context, string, uint64, [128]byte) error { return nil }
func (reviewState) PutAppStateMutationMACs(context.Context, string, uint64, []store.AppStateMutationMAC) error {
	return nil
}
func (reviewState) DeleteAppStateMutationMACs(context.Context, string, [][]byte) error { return nil }

type brokenMapping struct{ store.LIDStore }

func (brokenMapping) GetLIDForPN(context.Context, types.JID) (types.JID, error) {
	return types.EmptyJID, errors.New("mapping unavailable")
}

func TestAssignmentReview(t *testing.T) {
	ctx := context.Background()
	pn, lid := types.NewJID("peer", types.DefaultUserServer), types.NewJID("alias", types.HiddenUserServer)
	for _, first := range []types.JID{pn, lid} {
		second := pn
		if first == pn {
			second = lid
		}
		for _, id := range []string{"b", "", "snapshot"} {
			t.Run(first.Server+"/"+id, func(t *testing.T) {
				cli := NewClient(&store.Device{AppState: reviewState{}}, nil)
				cli.EmitAppStateEventsOnFullSync = first == pn
				cli.EmitAssignmentEventsOnFullSync = first == lid
				set := func(key, index string, v *waSyncAction.SyncActionValue) {
					t.Helper()
					_, err := cli.applyAssignment(ctx, appstate.Mutation{Index: []string{key, index}, Action: v, Operation: waServerSync.SyncdMutation_SET}, false)
					if err != nil {
						t.Fatal(err)
					}
				}
				for _, agent := range []string{"a", "b"} {
					set("deviceAgent", agent, &waSyncAction.SyncActionValue{AgentAction: &waSyncAction.AgentAction{}})
				}
				assign := func(j types.JID, id string) {
					set("agentChatAssignment", j.String(), &waSyncAction.SyncActionValue{ChatAssignment: &waSyncAction.ChatAssignmentAction{DeviceAgentID: proto.String(id)}})
				}
				assign(first, "a")
				if id == "snapshot" {
					if first == pn {
						cli.Store.LIDs = brokenMapping{}
					}
					var removed, cleared int
					cli.AddEventHandler(func(evt any) {
						switch v := evt.(type) {
						case *events.DeviceAgent:
							if v.Removed {
								removed++
							}
						case *events.ChatAssignment:
							if v.AgentID == "" {
								cleared++
							}
						}
					})
					data, err := proto.Marshal(&waSyncdSnapshotRecovery.SyncdSnapshotRecovery{Version: &waSyncdSnapshotRecovery.SyncdVersion{Version: proto.Uint64(2)}, CollectionName: proto.String("regular"), CollectionLthash: make([]byte, 128)})
					if err != nil {
						t.Fatal(err)
					}
					cli.handleAppStateRecovery(ctx, "test", []*waE2E.PeerDataOperationRequestResponseMessage_PeerDataOperationResult{{SyncdSnapshotFatalRecoveryResponse: &waE2E.PeerDataOperationRequestResponseMessage_PeerDataOperationResult_SyncDSnapshotFatalRecoveryResponse{CollectionSnapshot: data}}})
					if removed != 2 || cleared != 1 {
						t.Fatalf("removed=%d cleared=%d", removed, cleared)
					}
					return
				}
				assign(second, id)
				cli.Store.LIDs = assignmentLIDs{nil, pn, lid}
				for _, j := range []types.JID{first, second} {
					a, err := cli.GetChatAgent(ctx, j)
					if err != nil || (id == "" && a != nil) || (id != "" && (a == nil || a.ID != id)) {
						t.Errorf("want %q, got %v %v", id, a, err)
					}
				}
				for _, agent := range []string{"a", "b"} {
					chats, err := cli.GetAssignedChats(ctx, agent)
					if err != nil || (agent != id && len(chats) != 0) || (agent == id && !slices.Equal(chats, []types.JID{second})) {
						t.Errorf("agent %s: %v %v", agent, chats, err)
					}
				}
			})
		}
	}
}
func TestAssignmentRecordless(t *testing.T) {
	cli := NewClient(&store.Device{AppState: reviewState{}}, nil)
	list := &appstate.PatchList{Name: appstate.WAPatchRegular, Patches: []*waServerSync.SyncdPatch{{Version: &waServerSync.SyncdVersion{Version: proto.Uint64(1)}, Mutations: []*waServerSync.SyncdMutation{{}}}}}
	got, state, err := cli.appStateProc.DecodePatches(context.Background(), list, appstate.HashState{}, false)
	if err != nil || len(got) != 0 || state.Version != 1 {
		t.Fatal(got, state, err)
	}
}

func TestAssignmentFinalSnapshot(t *testing.T) {
	ctx := context.Background()
	pn, lid := types.NewJID("peer", types.DefaultUserServer), types.NewJID("alias", types.HiddenUserServer)
	cli := &Client{Store: &store.Device{LIDs: assignmentLIDs{nil, pn, lid}}}
	cli.assignments.agents = map[string]types.DeviceAgent{"a": {ID: "a"}}
	cli.assignments.chats = map[types.JID]store.Assignment{pn: {AgentID: "a", Order: 1}}
	old, err := cli.beforeReplacement(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cli.resetAssignments(ctx)
	// A later page restores both records under the other address.
	cli.assignments.agents = map[string]types.DeviceAgent{"a": {ID: "a"}}
	cli.assignments.chats = map[types.JID]store.Assignment{lid: {AgentID: "a", Order: 2}}
	if got := cli.missingAssignments(ctx, old, nil); len(got) != 0 {
		t.Fatal(got)
	}
	delete(cli.assignments.agents, "a")
	delete(cli.assignments.chats, lid)
	explicit := []any{&events.ChatAssignment{JID: lid}, &events.DeviceAgent{Agent: types.DeviceAgent{ID: "a"}, Removed: true}}
	if got := cli.missingAssignments(ctx, old, explicit); len(got) != 2 {
		t.Fatal(got)
	}
}

type assignmentKeys struct{ store.AppStateSyncKeyStore }

func (assignmentKeys) GetAppStateSyncKey(context.Context, []byte) (*store.AppStateSyncKey, error) {
	return &store.AppStateSyncKey{Data: make([]byte, 32)}, nil
}
func (reviewState) GetAppStateMutationMAC(context.Context, string, []byte) ([]byte, error) {
	return nil, nil
}
func TestAssignmentSavedPage(t *testing.T) {
	ctx := context.Background()
	cli := NewClient(&store.Device{AppState: reviewState{}, AppStateKeys: assignmentKeys{}}, nil)
	cli.EmitAppStateEventsOnFullSync = true
	raw, err := cli.appStateProc.EncodePatch(ctx, []byte{1}, appstate.HashState{}, appstate.BuildChatAssignment(types.NewJID("peer", types.DefaultUserServer), ""))
	if err != nil {
		t.Fatal(err)
	}
	patch := &waServerSync.SyncdPatch{}
	if err = proto.Unmarshal(raw, patch); err != nil {
		t.Fatal(err)
	}
	patch.Version = &waServerSync.SyncdVersion{Version: proto.Uint64(1)}
	calls, clears := 0, 0
	cli.AddEventHandler(func(evt any) {
		if _, ok := evt.(*events.ChatAssignment); ok {
			clears++
		}
	})
	_, err = cli.fetchAppStatePages(ctx, appstate.WAPatchRegular, false, false, func(context.Context, appstate.WAPatchName, uint64, bool) (*appstate.PatchList, error) {
		calls++
		if calls == 1 {
			return &appstate.PatchList{Name: appstate.WAPatchRegular, Patches: []*waServerSync.SyncdPatch{patch}, HasMorePatches: true}, nil
		}
		return &appstate.PatchList{Name: appstate.WAPatchRegular, Snapshot: &waServerSync.SyncdSnapshot{}}, nil
	})
	if calls != 2 || err == nil || clears != 1 {
		t.Fatalf("calls=%d clears=%d err=%v", calls, clears, err)
	}
}

func encodedPage(t *testing.T, cli *Client, version uint64, patch appstate.PatchInfo) *waServerSync.SyncdPatch {
	t.Helper()
	raw, err := cli.appStateProc.EncodePatch(context.Background(), []byte{1}, appstate.HashState{Version: version - 1}, patch)
	if err != nil {
		t.Fatal(err)
	}
	page := &waServerSync.SyncdPatch{}
	if err = proto.Unmarshal(raw, page); err != nil {
		t.Fatal(err)
	}
	page.Version = &waServerSync.SyncdVersion{Version: proto.Uint64(version)}
	return page
}

type syncedState struct{ reviewState }

func (syncedState) GetAppStateVersion(context.Context, string) (uint64, [128]byte, error) {
	return 1, [128]byte{}, nil
}

// An incremental sync has no replaced snapshot, and must still return its events.
func TestIncrementalSyncReturnsEvents(t *testing.T) {
	ctx := context.Background()
	cli := NewClient(&store.Device{AppState: syncedState{}, AppStateKeys: assignmentKeys{}}, nil)
	page := encodedPage(t, cli, 2, appstate.BuildChatAssignment(types.NewJID("peer", types.DefaultUserServer), ""))
	got, err := cli.fetchAppStatePages(ctx, appstate.WAPatchRegular, false, false, func(context.Context, appstate.WAPatchName, uint64, bool) (*appstate.PatchList, error) {
		return &appstate.PatchList{Name: appstate.WAPatchRegular, Patches: []*waServerSync.SyncdPatch{page}}, nil
	})
	if err != nil || len(got) != 2 {
		t.Fatalf("events=%v err=%v", got, err)
	}
	if _, ok := got[0].(*events.AppState); !ok {
		t.Fatalf("unexpected first event %T", got[0])
	}
	if _, ok := got[1].(*events.ChatAssignment); !ok {
		t.Fatalf("unexpected second event %T", got[1])
	}
}

type brokenAssignmentStore struct{ reviewState }

var errBrokenStore = errors.New("store unavailable")

func (brokenAssignmentStore) LoadAssignments(context.Context) (map[string]types.DeviceAgent, map[types.JID]store.Assignment, error) {
	return map[string]types.DeviceAgent{}, map[types.JID]store.Assignment{}, nil
}
func (brokenAssignmentStore) SaveAgent(context.Context, types.DeviceAgent, bool) error {
	return errBrokenStore
}
func (brokenAssignmentStore) SaveAssignment(context.Context, types.JID, types.JID, store.Assignment) error {
	return errBrokenStore
}
func (brokenAssignmentStore) ResetAssignments(context.Context) error { return errBrokenStore }

// The page is already committed when its mutations are applied, so one failure
// must lose neither the assignment nor the mutations that follow it.
func TestAssignmentFailureKeepsPage(t *testing.T) {
	ctx := context.Background()
	pn := types.NewJID("peer", types.DefaultUserServer)
	for name, device := range map[string]*store.Device{
		"lookup": {AppState: reviewState{}, LIDs: brokenMapping{}},
		"save":   {AppState: brokenAssignmentStore{}},
	} {
		t.Run(name, func(t *testing.T) {
			cli := NewClient(device, nil)
			set := func(v *waSyncAction.SyncActionValue, index ...string) appstate.Mutation {
				return appstate.Mutation{Index: index, Action: v, Operation: waServerSync.SyncdMutation_SET}
			}
			var out []any
			err := cli.collectEventsToDispatch(ctx, appstate.WAPatchRegular, []appstate.Mutation{
				set(&waSyncAction.SyncActionValue{AgentAction: &waSyncAction.AgentAction{}}, appstate.IndexDeviceAgent, "a"),
				set(&waSyncAction.SyncActionValue{ChatAssignment: &waSyncAction.ChatAssignmentAction{DeviceAgentID: proto.String("a")}}, appstate.IndexAgentChatAssignment, pn.String()),
				set(&waSyncAction.SyncActionValue{LabelEditAction: &waSyncAction.LabelEditAction{Name: proto.String("label")}}, appstate.IndexLabelEdit, "1"),
			}, false, &out)
			if err != nil {
				t.Fatal(err)
			}
			var assigned, labelled bool
			for _, evt := range out {
				switch v := evt.(type) {
				case *events.ChatAssignment:
					assigned = v.AgentID == "a"
				case *events.LabelEdit:
					labelled = true
				}
			}
			if !assigned || !labelled {
				t.Fatalf("assigned=%v labelled=%v", assigned, labelled)
			}
		})
	}
}

// Once the replacement snapshot is saved the previous state is gone, so a later
// failure is the last chance to report what the snapshot dropped.
func TestAssignmentRemovalsAfterFailedSync(t *testing.T) {
	ctx := context.Background()
	cli := NewClient(&store.Device{AppState: reviewState{}, AppStateKeys: assignmentKeys{}}, nil)
	cli.EmitAssignmentEventsOnFullSync = true
	cli.assignments.agents = map[string]types.DeviceAgent{"a": {ID: "a"}}
	cli.assignments.chats = map[types.JID]store.Assignment{types.NewJID("peer", types.DefaultUserServer): {AgentID: "a", Order: 1}}
	var removed, cleared, calls int
	cli.AddEventHandler(func(evt any) {
		switch v := evt.(type) {
		case *events.DeviceAgent:
			if v.Removed {
				removed++
			}
		case *events.ChatAssignment:
			if v.AgentID == "" {
				cleared++
			}
		}
	})
	_, err := cli.fetchAppStatePages(ctx, appstate.WAPatchRegular, true, false, func(context.Context, appstate.WAPatchName, uint64, bool) (*appstate.PatchList, error) {
		calls++
		if calls > 1 {
			return nil, errors.New("connection lost")
		}
		return &appstate.PatchList{Name: appstate.WAPatchRegular, HasMorePatches: true, Snapshot: emptySnapshot(t, cli)}, nil
	})
	if err == nil || calls != 2 || removed != 1 || cleared != 1 {
		t.Fatalf("calls=%d removed=%d cleared=%d err=%v", calls, removed, cleared, err)
	}
}

func emptySnapshot(t *testing.T, cli *Client) *waServerSync.SyncdSnapshot {
	t.Helper()
	key, err := cli.Store.AppStateKeys.GetAppStateSyncKey(context.Background(), []byte{1})
	if err != nil {
		t.Fatal(err)
	}
	macKey := hkdfutil.SHA256(key.Data, nil, []byte("WhatsApp Mutation Keys"), 160)[96:128]
	mac := hmac.New(sha256.New, macKey)
	mac.Write(make([]byte, 128))
	mac.Write(binary.BigEndian.AppendUint64(nil, 1))
	mac.Write([]byte(appstate.WAPatchRegular))
	return &waServerSync.SyncdSnapshot{
		Version: &waServerSync.SyncdVersion{Version: proto.Uint64(1)},
		KeyID:   &waServerSync.KeyId{ID: []byte{1}},
		Mac:     mac.Sum(nil),
	}
}

type unreadableAssignmentStore struct{ brokenAssignmentStore }

func (unreadableAssignmentStore) LoadAssignments(context.Context) (map[string]types.DeviceAgent, map[types.JID]store.Assignment, error) {
	return nil, nil, errBrokenStore
}

// The recovered version is saved before the previous state is loaded.
func TestRecoveryCompletesWithoutPreviousAssignments(t *testing.T) {
	cli := NewClient(&store.Device{AppState: unreadableAssignmentStore{}}, nil)
	cli.EmitAssignmentEventsOnFullSync = true
	completed := false
	cli.AddEventHandler(func(evt any) {
		if v, ok := evt.(*events.AppStateSyncComplete); ok {
			completed = v.Recovery
			// Handlers can start another sync, so the lock must be free by now.
			if !cli.appStateSyncLock.TryLock() {
				t.Error("recovery events were dispatched under the sync lock")
			} else {
				cli.appStateSyncLock.Unlock()
			}
		}
	})
	data, err := proto.Marshal(&waSyncdSnapshotRecovery.SyncdSnapshotRecovery{Version: &waSyncdSnapshotRecovery.SyncdVersion{Version: proto.Uint64(2)}, CollectionName: proto.String("regular"), CollectionLthash: make([]byte, 128)})
	if err != nil {
		t.Fatal(err)
	}
	cli.handleAppStateRecovery(context.Background(), "test", []*waE2E.PeerDataOperationRequestResponseMessage_PeerDataOperationResult{{SyncdSnapshotFatalRecoveryResponse: &waE2E.PeerDataOperationRequestResponseMessage_PeerDataOperationResult_SyncDSnapshotFatalRecoveryResponse{CollectionSnapshot: data}}})
	if !completed {
		t.Fatal("recovery stopped before its mutations were applied")
	}
}
