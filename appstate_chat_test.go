// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/appstate"
	"github.com/polymorfa/hypermeow/proto/waChatLockSettings"
	"github.com/polymorfa/hypermeow/proto/waServerSync"
	"github.com/polymorfa/hypermeow/proto/waSyncAction"
	"github.com/polymorfa/hypermeow/proto/waUserPassword"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

func testChatLockSecretCode() *waUserPassword.UserPassword {
	return &waUserPassword.UserPassword{
		Encoding:        waUserPassword.UserPassword_UTF8.Enum(),
		Transformer:     waUserPassword.UserPassword_PBKDF2_HMAC_SHA512.Enum(),
		TransformedData: bytes.Repeat([]byte{0x11}, 32),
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
					Value: &waUserPassword.UserPassword_TransformerArg_Value_AsBlob{AsBlob: bytes.Repeat([]byte{0x22}, 16)},
				},
			},
		},
	}
}

func TestChatLockAppStateEvents(t *testing.T) {
	cli := &Client{}
	chat := types.NewJID("15551234567", types.DefaultUserServer)
	ts := int64(1700000000000)

	// Explicit locked=true event.
	got := cli.dispatchAppState(context.Background(), appstate.WAPatchRegularLow, appstate.Mutation{
		Operation: waServerSync.SyncdMutation_SET,
		Index:     []string{appstate.IndexLock, chat.String()},
		Action: &waSyncAction.SyncActionValue{
			Timestamp:      proto.Int64(ts),
			LockChatAction: &waSyncAction.LockChatAction{Locked: proto.Bool(true)},
		},
	}, false)
	evt, ok := got.(*events.LockChat)
	if !ok {
		t.Fatalf("event = %T, want *events.LockChat", got)
	}
	if evt.JID != chat || !evt.Locked || !evt.Action.GetLocked() || evt.Timestamp != time.UnixMilli(ts) || evt.FromFullSync {
		t.Fatalf("event = %#v", evt)
	}

	// Explicit locked=false event.
	got = cli.dispatchAppState(context.Background(), appstate.WAPatchRegularLow, appstate.Mutation{
		Operation: waServerSync.SyncdMutation_SET,
		Index:     []string{appstate.IndexLock, chat.String()},
		Action: &waSyncAction.SyncActionValue{
			Timestamp:      proto.Int64(ts),
			LockChatAction: &waSyncAction.LockChatAction{Locked: proto.Bool(false)},
		},
	}, true)
	evt, ok = got.(*events.LockChat)
	if !ok || evt.Locked || evt.Action.GetLocked() || !evt.FromFullSync {
		t.Fatalf("unlock event = %#v", got)
	}

	// Malformed cases must not emit an event (especially omitted Locked field).
	malformed := []appstate.Mutation{
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexLock, chat.String()},
			Action:    &waSyncAction.SyncActionValue{LockChatAction: &waSyncAction.LockChatAction{}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexLock, chat.String()},
			Action:    &waSyncAction.SyncActionValue{},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexLock, "not-a-jid"},
			Action:    &waSyncAction.SyncActionValue{LockChatAction: &waSyncAction.LockChatAction{Locked: proto.Bool(true)}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexLock},
			Action:    &waSyncAction.SyncActionValue{LockChatAction: &waSyncAction.LockChatAction{Locked: proto.Bool(true)}},
		},
		{
			Operation: waServerSync.SyncdMutation_REMOVE,
			Index:     []string{appstate.IndexLock, chat.String()},
			Action:    &waSyncAction.SyncActionValue{LockChatAction: &waSyncAction.LockChatAction{Locked: proto.Bool(true)}},
		},
	}
	for i, m := range malformed {
		if got := cli.dispatchAppState(context.Background(), appstate.WAPatchRegularLow, m, false); got != nil {
			t.Fatalf("malformed case %d emitted %#v", i, got)
		}
	}
}

func TestChatLockSettingsAppStateEvents(t *testing.T) {
	cli := &Client{}
	ts := int64(1700000001000)

	got := cli.dispatchAppState(context.Background(), appstate.WAPatchRegularLow, appstate.Mutation{
		Operation: waServerSync.SyncdMutation_SET,
		Index:     []string{appstate.IndexSettingChatLock},
		Action: &waSyncAction.SyncActionValue{
			Timestamp: proto.Int64(ts),
			ChatLockSettings: &waChatLockSettings.ChatLockSettings{
				HideLockedChats: proto.Bool(true),
				SecretCode:      testChatLockSecretCode(),
			},
		},
	}, false)
	evt, ok := got.(*events.ChatLockSettings)
	if !ok {
		t.Fatalf("event = %T, want *events.ChatLockSettings", got)
	}
	if !evt.HideLockedChats || !evt.HasSecretCode || evt.Timestamp != time.UnixMilli(ts) {
		t.Fatalf("event = %#v", evt)
	}

	// Verify trace log redaction clears secret code material without mutating original.
	action := &waSyncAction.SyncActionValue{
		ChatLockSettings: &waChatLockSettings.ChatLockSettings{
			HideLockedChats: proto.Bool(true),
			SecretCode:      testChatLockSecretCode(),
		},
	}
	logged := appStateActionForLog(action)
	if len(logged.GetChatLockSettings().GetSecretCode().GetTransformedData()) != 0 || len(logged.GetChatLockSettings().GetSecretCode().GetTransformerArg()) != 0 {
		t.Fatalf("secret code material leaked into log action: %#v", logged.GetChatLockSettings().GetSecretCode())
	}
	if len(action.GetChatLockSettings().GetSecretCode().GetTransformedData()) == 0 {
		t.Fatal("redaction mutated original action")
	}

	badTransformer := testChatLockSecretCode()
	badTransformer.Transformer = waUserPassword.UserPassword_NONE.Enum()
	malformed := []appstate.Mutation{
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexSettingChatLock},
			Action:    &waSyncAction.SyncActionValue{ChatLockSettings: &waChatLockSettings.ChatLockSettings{}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexSettingChatLock, "extra"},
			Action:    &waSyncAction.SyncActionValue{ChatLockSettings: &waChatLockSettings.ChatLockSettings{HideLockedChats: proto.Bool(true)}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexSettingChatLock},
			Action: &waSyncAction.SyncActionValue{
				ChatLockSettings: &waChatLockSettings.ChatLockSettings{
					HideLockedChats: proto.Bool(true),
					SecretCode:      badTransformer,
				},
			},
		},
	}
	for i, m := range malformed {
		if got := cli.dispatchAppState(context.Background(), appstate.WAPatchRegularLow, m, false); got != nil {
			t.Fatalf("malformed case %d emitted %#v", i, got)
		}
	}
}

func TestFavoritesAppStateEvents(t *testing.T) {
	cli := &Client{}
	chat1 := types.NewJID("15551234567", types.DefaultUserServer)
	chat2 := types.NewJID("120363000000000001", types.GroupServer)
	ts := int64(1700000002000)

	got := cli.dispatchAppState(context.Background(), appstate.WAPatchRegularHigh, appstate.Mutation{
		Operation: waServerSync.SyncdMutation_SET,
		Index:     []string{appstate.IndexFavorites},
		Action: &waSyncAction.SyncActionValue{
			Timestamp: proto.Int64(ts),
			FavoritesAction: &waSyncAction.FavoritesAction{
				Favorites: []*waSyncAction.FavoritesAction_Favorite{
					{ID: proto.String(chat1.String())},
					{},
					{ID: proto.String(chat2.String())},
				},
			},
		},
	}, true)
	evt, ok := got.(*events.Favorites)
	if !ok {
		t.Fatalf("event = %T, want *events.Favorites", got)
	}
	if len(evt.Favorites) != 2 || evt.Favorites[0] != chat1 || evt.Favorites[1] != chat2 || !evt.FromFullSync || evt.Timestamp != time.UnixMilli(ts) {
		t.Fatalf("event = %#v", evt)
	}

	// Empty list is a valid clear-all mutation.
	got = cli.dispatchAppState(context.Background(), appstate.WAPatchRegularHigh, appstate.Mutation{
		Operation: waServerSync.SyncdMutation_SET,
		Index:     []string{appstate.IndexFavorites},
		Action: &waSyncAction.SyncActionValue{
			Timestamp:       proto.Int64(ts),
			FavoritesAction: &waSyncAction.FavoritesAction{},
		},
	}, false)
	evt, ok = got.(*events.Favorites)
	if !ok || len(evt.Favorites) != 0 {
		t.Fatalf("empty favorites event = %#v", got)
	}

	malformed := []appstate.Mutation{
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexFavorites},
			Action:    &waSyncAction.SyncActionValue{},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexFavorites, "extra"},
			Action:    &waSyncAction.SyncActionValue{FavoritesAction: &waSyncAction.FavoritesAction{}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexFavorites},
			Action: &waSyncAction.SyncActionValue{
				FavoritesAction: &waSyncAction.FavoritesAction{
					Favorites: []*waSyncAction.FavoritesAction_Favorite{{ID: proto.String("invalid-jid")}},
				},
			},
		},
		{
			Operation: waServerSync.SyncdMutation_REMOVE,
			Index:     []string{appstate.IndexFavorites},
			Action:    &waSyncAction.SyncActionValue{FavoritesAction: &waSyncAction.FavoritesAction{}},
		},
	}
	for i, m := range malformed {
		if got := cli.dispatchAppState(context.Background(), appstate.WAPatchRegularHigh, m, false); got != nil {
			t.Fatalf("malformed case %d emitted %#v", i, got)
		}
	}
}

func TestNoteEditAppStateEvents(t *testing.T) {
	cli := &Client{}
	chat := types.NewJID("15551234567", types.DefaultUserServer)
	noteID := appstate.GenerateNoteID(chat)
	ts := int64(1700000003000)

	got := cli.dispatchAppState(context.Background(), appstate.WAPatchRegularLow, appstate.Mutation{
		Operation: waServerSync.SyncdMutation_SET,
		Index:     []string{appstate.IndexNoteEdit, noteID},
		Action: &waSyncAction.SyncActionValue{
			Timestamp: proto.Int64(ts),
			NoteEditAction: &waSyncAction.NoteEditAction{
				Type:                waSyncAction.NoteEditAction_UNSTRUCTURED.Enum(),
				ChatJID:             proto.String(chat.String()),
				CreatedAt:           proto.Int64(ts - 1000),
				UnstructuredContent: proto.String("Call back Tuesday"),
			},
		},
	}, false)
	evt, ok := got.(*events.NoteEdit)
	if !ok {
		t.Fatalf("event = %T, want *events.NoteEdit", got)
	}
	if evt.NoteID != noteID || evt.ChatJID != chat || evt.Deleted || evt.Action.GetUnstructuredContent() != "Call back Tuesday" || evt.Timestamp != time.UnixMilli(ts) {
		t.Fatalf("event = %#v", evt)
	}

	// Deleted tombstone without ChatJID or Type is valid.
	got = cli.dispatchAppState(context.Background(), appstate.WAPatchRegularLow, appstate.Mutation{
		Operation: waServerSync.SyncdMutation_SET,
		Index:     []string{appstate.IndexNoteEdit, noteID},
		Action: &waSyncAction.SyncActionValue{
			Timestamp:      proto.Int64(ts),
			NoteEditAction: &waSyncAction.NoteEditAction{Deleted: proto.Bool(true)},
		},
	}, true)
	evt, ok = got.(*events.NoteEdit)
	if !ok || !evt.Deleted || evt.NoteID != noteID || !evt.ChatJID.IsEmpty() || !evt.FromFullSync {
		t.Fatalf("delete event = %#v", got)
	}

	malformed := []appstate.Mutation{
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexNoteEdit, ""},
			Action:    &waSyncAction.SyncActionValue{NoteEditAction: &waSyncAction.NoteEditAction{Deleted: proto.Bool(true)}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexNoteEdit, noteID},
			Action:    &waSyncAction.SyncActionValue{},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexNoteEdit, noteID},
			Action: &waSyncAction.SyncActionValue{
				NoteEditAction: &waSyncAction.NoteEditAction{ChatJID: proto.String(chat.String())},
			},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexNoteEdit, noteID},
			Action: &waSyncAction.SyncActionValue{
				NoteEditAction: &waSyncAction.NoteEditAction{
					Type:    waSyncAction.NoteEditAction_UNSTRUCTURED.Enum(),
					ChatJID: proto.String("bad-jid"),
				},
			},
		},
		{
			Operation: waServerSync.SyncdMutation_REMOVE,
			Index:     []string{appstate.IndexNoteEdit, noteID},
			Action:    &waSyncAction.SyncActionValue{NoteEditAction: &waSyncAction.NoteEditAction{Deleted: proto.Bool(true)}},
		},
	}
	for i, m := range malformed {
		if got := cli.dispatchAppState(context.Background(), appstate.WAPatchRegularLow, m, false); got != nil {
			t.Fatalf("malformed case %d emitted %#v", i, got)
		}
	}
}

func TestThreadPinAppStateEvents(t *testing.T) {
	cli := &Client{}
	botChat := types.NewMetaAIJID
	ts := int64(1700000004000)

	got := cli.dispatchAppState(context.Background(), appstate.WAPatchRegularLow, appstate.Mutation{
		Operation: waServerSync.SyncdMutation_SET,
		Index:     []string{appstate.IndexThreadPin, botChat.String(), "thread-42"},
		Action: &waSyncAction.SyncActionValue{
			Timestamp:       proto.Int64(ts),
			ThreadPinAction: &waSyncAction.ThreadPinAction{Pinned: proto.Bool(true)},
		},
	}, false)
	evt, ok := got.(*events.ThreadPin)
	if !ok {
		t.Fatalf("event = %T, want *events.ThreadPin", got)
	}
	if evt.ChatJID != botChat || evt.ThreadID != "thread-42" || !evt.Pinned || evt.Timestamp != time.UnixMilli(ts) || evt.FromFullSync {
		t.Fatalf("event = %#v", evt)
	}

	malformed := []appstate.Mutation{
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexThreadPin, botChat.String(), "   "},
			Action:    &waSyncAction.SyncActionValue{ThreadPinAction: &waSyncAction.ThreadPinAction{Pinned: proto.Bool(true)}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexThreadPin, "not-a-jid", "thread-42"},
			Action:    &waSyncAction.SyncActionValue{ThreadPinAction: &waSyncAction.ThreadPinAction{Pinned: proto.Bool(true)}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexThreadPin, botChat.String(), "thread-42"},
			Action:    &waSyncAction.SyncActionValue{ThreadPinAction: &waSyncAction.ThreadPinAction{}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexThreadPin, botChat.String()},
			Action:    &waSyncAction.SyncActionValue{ThreadPinAction: &waSyncAction.ThreadPinAction{Pinned: proto.Bool(true)}},
		},
		{
			Operation: waServerSync.SyncdMutation_REMOVE,
			Index:     []string{appstate.IndexThreadPin, botChat.String(), "thread-42"},
			Action:    &waSyncAction.SyncActionValue{ThreadPinAction: &waSyncAction.ThreadPinAction{Pinned: proto.Bool(true)}},
		},
	}
	for i, m := range malformed {
		if got := cli.dispatchAppState(context.Background(), appstate.WAPatchRegularLow, m, false); got != nil {
			t.Fatalf("malformed case %d emitted %#v", i, got)
		}
	}
}

func TestLabelReorderingAndSublistAppStateEvents(t *testing.T) {
	cli := &Client{EmitLabelEventsOnFullSync: true}
	chat := types.NewJID("15551234567", types.DefaultUserServer)
	ts := int64(1700000005000)

	for _, idx := range []string{appstate.IndexLabelReordering, appstate.IndexLabelSublist} {
		if !cli.shouldEmitFullSyncMutation([]string{idx}) {
			t.Fatalf("EmitLabelEventsOnFullSync suppressed %q", idx)
		}
	}

	got := cli.dispatchAppState(context.Background(), appstate.WAPatchRegular, appstate.Mutation{
		Operation: waServerSync.SyncdMutation_SET,
		Index:     []string{appstate.IndexLabelReordering},
		Action: &waSyncAction.SyncActionValue{
			Timestamp:             proto.Int64(ts),
			LabelReorderingAction: &waSyncAction.LabelReorderingAction{SortedLabelIDs: []int32{5, 2, 1}},
		},
	}, true)
	reorderEvt, ok := got.(*events.LabelReordering)
	if !ok {
		t.Fatalf("event = %T, want *events.LabelReordering", got)
	}
	if len(reorderEvt.SortedLabelIDs) != 3 || reorderEvt.SortedLabelIDs[0] != 5 || reorderEvt.SortedLabelIDs[2] != 1 || !reorderEvt.FromFullSync || reorderEvt.Timestamp != time.UnixMilli(ts) {
		t.Fatalf("reorder event = %#v", reorderEvt)
	}

	// Label sublist SET.
	got = cli.dispatchAppState(context.Background(), appstate.WAPatchRegular, appstate.Mutation{
		Operation: waServerSync.SyncdMutation_SET,
		Index:     []string{appstate.IndexLabelSublist, "16", chat.String()},
		Action: &waSyncAction.SyncActionValue{
			Timestamp:          proto.Int64(ts),
			LabelSublistAction: &waSyncAction.LabelSublistAction{SubListID: proto.Int32(3)},
		},
	}, false)
	sublistEvt, ok := got.(*events.LabelSublist)
	if !ok {
		t.Fatalf("event = %T, want *events.LabelSublist", got)
	}
	if sublistEvt.JID != chat || sublistEvt.PredefinedID != 16 || sublistEvt.SubListID != 3 || sublistEvt.Removed || sublistEvt.Action == nil {
		t.Fatalf("sublist set event = %#v", sublistEvt)
	}

	// Label sublist REMOVE.
	got = cli.dispatchAppState(context.Background(), appstate.WAPatchRegular, appstate.Mutation{
		Operation: waServerSync.SyncdMutation_REMOVE,
		Index:     []string{appstate.IndexLabelSublist, "16", chat.String()},
		Action:    &waSyncAction.SyncActionValue{Timestamp: proto.Int64(ts)},
	}, false)
	sublistEvt, ok = got.(*events.LabelSublist)
	if !ok {
		t.Fatalf("remove event = %T, want *events.LabelSublist", got)
	}
	if sublistEvt.JID != chat || sublistEvt.PredefinedID != 16 || !sublistEvt.Removed || sublistEvt.Action != nil || sublistEvt.SubListID != 0 {
		t.Fatalf("sublist remove event = %#v", sublistEvt)
	}

	malformed := []appstate.Mutation{
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexLabelReordering},
			Action:    &waSyncAction.SyncActionValue{LabelReorderingAction: &waSyncAction.LabelReorderingAction{}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexLabelReordering, "extra"},
			Action:    &waSyncAction.SyncActionValue{LabelReorderingAction: &waSyncAction.LabelReorderingAction{SortedLabelIDs: []int32{1}}},
		},
		{
			Operation: waServerSync.SyncdMutation_REMOVE,
			Index:     []string{appstate.IndexLabelReordering},
			Action:    &waSyncAction.SyncActionValue{LabelReorderingAction: &waSyncAction.LabelReorderingAction{SortedLabelIDs: []int32{1}}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexLabelSublist, "not-a-number", chat.String()},
			Action:    &waSyncAction.SyncActionValue{LabelSublistAction: &waSyncAction.LabelSublistAction{SubListID: proto.Int32(1)}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexLabelSublist, "16", "not-a-jid"},
			Action:    &waSyncAction.SyncActionValue{LabelSublistAction: &waSyncAction.LabelSublistAction{SubListID: proto.Int32(1)}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexLabelSublist, "16", chat.String()},
			Action:    &waSyncAction.SyncActionValue{LabelSublistAction: &waSyncAction.LabelSublistAction{}},
		},
		{
			Operation: waServerSync.SyncdMutation_REMOVE,
			Index:     []string{appstate.IndexLabelSublist, "bad", chat.String()},
			Action:    &waSyncAction.SyncActionValue{},
		},
	}
	for i, m := range malformed {
		if got := cli.dispatchAppState(context.Background(), appstate.WAPatchRegular, m, false); got != nil {
			t.Fatalf("malformed case %d emitted %#v", i, got)
		}
	}
}

func TestCallLogAppStateEvents(t *testing.T) {
	cli := &Client{}
	creator := types.NewJID("15551234567", types.DefaultUserServer)
	ts := int64(1700000006000)

	// Incoming SET ("1" in index[3]).
	got := cli.dispatchAppState(context.Background(), appstate.WAPatchRegular, appstate.Mutation{
		Operation: waServerSync.SyncdMutation_SET,
		Index:     []string{appstate.IndexCallLog, creator.String(), "CALL-1", "1"},
		Action: &waSyncAction.SyncActionValue{
			Timestamp: proto.Int64(ts),
			CallLogAction: &waSyncAction.CallLogAction{
				CallLogRecord: &waSyncAction.CallLogRecord{
					CallCreatorJID: proto.String(creator.String()),
					CallID:         proto.String("CALL-1"),
					IsIncoming:     proto.Bool(true),
					CallResult:     waSyncAction.CallLogRecord_MISSED.Enum(),
					StartTime:      proto.Int64(1700000000),
				},
			},
		},
	}, false)
	evt, ok := got.(*events.CallLog)
	if !ok {
		t.Fatalf("event = %T, want *events.CallLog", got)
	}
	if evt.CallCreatorJID != creator || evt.CallID != "CALL-1" || !evt.IsIncoming || evt.Removed || evt.Action.GetCallLogRecord().GetCallResult() != waSyncAction.CallLogRecord_MISSED || evt.Timestamp != time.UnixMilli(ts) {
		t.Fatalf("set event = %#v", evt)
	}

	// Outgoing REMOVE ("0" in index[3]).
	got = cli.dispatchAppState(context.Background(), appstate.WAPatchRegular, appstate.Mutation{
		Operation: waServerSync.SyncdMutation_REMOVE,
		Index:     []string{appstate.IndexCallLog, creator.String(), "CALL-2", "0"},
		Action:    &waSyncAction.SyncActionValue{Timestamp: proto.Int64(ts)},
	}, true)
	evt, ok = got.(*events.CallLog)
	if !ok {
		t.Fatalf("remove event = %T, want *events.CallLog", got)
	}
	if evt.CallCreatorJID != creator || evt.CallID != "CALL-2" || evt.IsIncoming || !evt.Removed || evt.Action != nil || !evt.FromFullSync {
		t.Fatalf("remove event = %#v", evt)
	}

	malformed := []appstate.Mutation{
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexCallLog, creator.String(), "CALL-1", "1"},
			Action:    &waSyncAction.SyncActionValue{CallLogAction: &waSyncAction.CallLogAction{}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexCallLog, "bad-jid", "CALL-1", "1"},
			Action:    &waSyncAction.SyncActionValue{CallLogAction: &waSyncAction.CallLogAction{CallLogRecord: &waSyncAction.CallLogRecord{}}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexCallLog, creator.String(), "", "1"},
			Action:    &waSyncAction.SyncActionValue{CallLogAction: &waSyncAction.CallLogAction{CallLogRecord: &waSyncAction.CallLogRecord{}}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexCallLog, creator.String(), "CALL-1", "2"},
			Action:    &waSyncAction.SyncActionValue{CallLogAction: &waSyncAction.CallLogAction{CallLogRecord: &waSyncAction.CallLogRecord{}}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexCallLog, creator.String(), "CALL-1"},
			Action:    &waSyncAction.SyncActionValue{CallLogAction: &waSyncAction.CallLogAction{CallLogRecord: &waSyncAction.CallLogRecord{}}},
		},
	}
	for i, m := range malformed {
		if got := cli.dispatchAppState(context.Background(), appstate.WAPatchRegular, m, false); got != nil {
			t.Fatalf("malformed case %d emitted %#v", i, got)
		}
	}
}
