// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/mex"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

func TestBuildLimitSharingMessage(t *testing.T) {
	ts := time.UnixMilli(1767225600123)
	msg := BuildLimitSharingMessage(true, waCommon.LimitSharing_UNKNOWN, ts)

	wrapped := msg.GetLimitSharingMessage().GetMessage()
	if wrapped == nil {
		t.Fatal("BuildLimitSharingMessage did not wrap in LimitSharingMessage")
	}
	pm := wrapped.GetProtocolMessage()
	if pm.GetType() != waE2E.ProtocolMessage_LIMIT_SHARING {
		t.Fatalf("protocolMessage.type = %v, want LIMIT_SHARING", pm.GetType())
	}
	ls := pm.GetLimitSharing()
	if !ls.GetSharingLimited() || ls.GetTrigger() != waCommon.LimitSharing_CHAT_SETTING || ls.GetLimitSharingSettingTimestamp() != ts.UnixMilli() || !ls.GetInitiatedByMe() {
		t.Fatalf("unexpected limitSharing payload: %+v", ls)
	}
	if got := getTypeFromMessage(msg); got != "text" {
		t.Fatalf("getTypeFromMessage() = %q, want text", got)
	}
	if got := getMediaTypeFromMessage(msg); got != "" {
		t.Fatalf("getMediaTypeFromMessage() = %q, want empty", got)
	}
}

func TestUpdateGroupLimitSharingMexBindingAndVariables(t *testing.T) {
	op, ok := mex.Lookup(mex.UpdateGroupProperty)
	if !ok {
		t.Fatal("missing UpdateGroupProperty MEX binding")
	}
	if op.DocumentID != "9418211574894172" || op.Kind != mex.KindMutation || op.ResponseDiscriminator != "xwa2_group_update_property" {
		t.Fatalf("unexpected MEX binding: %+v", op)
	}

	groupJID := types.NewJID("120363000000000001", types.GroupServer)
	vars, err := buildUpdateGroupLimitSharingVariables(groupJID, true)
	if err != nil {
		t.Fatalf("buildUpdateGroupLimitSharingVariables: %v", err)
	}
	encoded, err := json.Marshal(vars)
	if err != nil {
		t.Fatalf("marshal vars: %v", err)
	}
	want := `{"group_id":"120363000000000001@g.us","update":{"limit_sharing":{"limit_sharing_enabled":true,"limit_sharing_trigger":"CHAT_SETTING"}}}`
	if string(encoded) != want {
		t.Fatalf("variables JSON = %s, want %s", encoded, want)
	}

	// Reject non-group or device JIDs.
	for _, bad := range []types.JID{
		types.EmptyJID,
		types.NewJID("12345", types.DefaultUserServer),
		{User: "120363000000000001", Server: types.GroupServer, Device: 1},
	} {
		if _, err := buildUpdateGroupLimitSharingVariables(bad, true); err == nil {
			t.Errorf("expected error for invalid group JID %v", bad)
		}
	}

	// Response decoding.
	if err := decodeUpdateGroupPropertyResponse(json.RawMessage(`{"xwa2_group_update_property":{"id":"120363000000000001@g.us","state":"ACTIVE"}}`)); err != nil {
		t.Fatalf("ACTIVE state failed: %v", err)
	}
	if err := decodeUpdateGroupPropertyResponse(json.RawMessage(`{"xwa2_group_update_property":{"id":"120363000000000001@g.us"}}`)); err != nil {
		t.Fatalf("omitted state failed: %v", err)
	}
	if err := decodeUpdateGroupPropertyResponse(json.RawMessage(`{"xwa2_group_update_property":{"id":"120363000000000001@g.us","state":"SUSPENDED"}}`)); err == nil {
		t.Fatal("expected error for non-ACTIVE state")
	}
	if err := decodeUpdateGroupPropertyResponse(json.RawMessage(`{}`)); err == nil {
		t.Fatal("expected error for missing xwa2_group_update_property")
	}
}

func TestParseGroupNodeLimitSharingEnabled(t *testing.T) {
	cli := &Client{}
	enabledNode := &waBinary.Node{
		Tag:   "group",
		Attrs: waBinary.Attrs{"id": "120363000000000001"},
		Content: []waBinary.Node{
			{Tag: "limit_sharing_enabled"},
		},
	}
	info, err := cli.parseGroupNode(enabledNode)
	if err != nil {
		t.Fatalf("parseGroupNode: %v", err)
	}
	if !info.LimitSharingEnabled {
		t.Fatal("LimitSharingEnabled = false, want true")
	}

	disabledNode := &waBinary.Node{
		Tag:   "group",
		Attrs: waBinary.Attrs{"id": "120363000000000002"},
	}
	info2, err := cli.parseGroupNode(disabledNode)
	if err != nil {
		t.Fatalf("parseGroupNode(disabled): %v", err)
	}
	if info2.LimitSharingEnabled {
		t.Fatal("LimitSharingEnabled = true, want false")
	}
}

func TestGroupLimitSharingMexNotification(t *testing.T) {
	cli, _, _ := newTestRemote(t)
	var got *events.GroupLimitSharing
	cli.AddEventHandler(func(evt any) {
		if ls, ok := evt.(*events.GroupLimitSharing); ok {
			got = ls
		}
	})

	cli.handleMexNotification(context.Background(), &waBinary.Node{
		Tag: "notification",
		Attrs: waBinary.Attrs{
			"from": "120363000000000001@g.us",
			"t":    "1767225600",
		},
		Content: []waBinary.Node{{
			Tag:   "update",
			Attrs: waBinary.Attrs{"op_name": "NotificationGroupLimitSharingPropertyUpdate"},
			Content: []byte(`{"data":{"xwa2_notify_group_on_prop_change":{` +
				`"id":"120363000000000001@g.us",` +
				`"update_time":"1767225600123",` +
				`"updated_by":{"id":"1234567890@lid"},` +
				`"properties":{"limit_sharing":{` +
				`"limit_sharing_enabled":true,` +
				`"limit_sharing_trigger":"CHAT_SETTING",` +
				`"limit_companion_sharing_enabled":false` +
				`}}}}}`),
		}},
	})

	if got == nil {
		t.Fatal("GroupLimitSharing event was not dispatched")
	}
	if got.GroupJID.String() != "120363000000000001@g.us" {
		t.Fatalf("GroupJID = %s, want 120363000000000001@g.us", got.GroupJID)
	}
	if got.UpdatedBy.String() != "1234567890@lid" {
		t.Fatalf("UpdatedBy = %s, want 1234567890@lid", got.UpdatedBy)
	}
	if got.UpdateTime.UnixMilli() != 1767225600123 {
		t.Fatalf("UpdateTime = %v, want 1767225600123ms", got.UpdateTime)
	}
	if !got.SharingLimited {
		t.Fatal("SharingLimited = false, want true")
	}
	if got.Trigger != waCommon.LimitSharing_CHAT_SETTING {
		t.Fatalf("Trigger = %v, want CHAT_SETTING", got.Trigger)
	}
	if got.CompanionSharingLimited == nil || *got.CompanionSharingLimited != false {
		t.Fatalf("CompanionSharingLimited = %v, want false", got.CompanionSharingLimited)
	}
	if got.Mex.OpName != "NotificationGroupLimitSharingPropertyUpdate" {
		t.Fatalf("Mex.OpName = %q", got.Mex.OpName)
	}

	// Malformed payload should not dispatch an event.
	got = nil
	cli.handleMexNotification(context.Background(), &waBinary.Node{
		Tag:   "notification",
		Attrs: waBinary.Attrs{"from": "120363000000000001@g.us"},
		Content: []waBinary.Node{{
			Tag:     "update",
			Attrs:   waBinary.Attrs{"op_name": "NotificationGroupLimitSharingPropertyUpdate"},
			Content: []byte(`{"data":{"xwa2_notify_group_on_prop_change":{}}}`),
		}},
	})
	if got != nil {
		t.Fatalf("malformed notification dispatched event: %+v", got)
	}
}
