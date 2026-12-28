// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

func groupNotification(children ...waBinary.Node) *waBinary.Node {
	return &waBinary.Node{Tag: "notification", Attrs: waBinary.Attrs{"type": "w:gp2", "id": "test", "from": types.NewJID("111", types.GroupServer), "t": "123", "participant": types.NewJID("2", types.HiddenUserServer)}, Content: children}
}

func TestGroupNotificationSiblings(t *testing.T) {
	cli := groupTestClient(t, nil)
	cli.Store.LIDs = guardedTestLIDs{}
	sent := installIQResponder(t, cli, nil)
	var got []any
	cli.AddEventHandler(func(evt any) { got = append(got, evt) })
	node := groupNotification(
		waBinary.Node{Tag: "create", Content: []waBinary.Node{{Tag: "group", Attrs: waBinary.Attrs{"id": "111", "subject": "new"}}}},
		waBinary.Node{Tag: "locked"},
		waBinary.Node{Tag: "description", Content: []waBinary.Node{{Tag: "other", Content: []byte("invalid")}}},
		waBinary.Node{Tag: "unknown"},
		waBinary.Node{Tag: "unlocked"},
	)
	cli.handleNotification(context.Background(), node)
	if len(got) != 4 {
		t.Fatalf("got %d events, want create, lock, unknown and unlock", len(got))
	}
	if got[0].(*events.JoinedGroup).Name != "new" || !got[1].(*events.GroupInfo).Locked.IsLocked || got[2].(*events.GroupInfo).UnknownChanges[0].Tag != "unknown" || got[3].(*events.GroupInfo).Locked.IsLocked {
		t.Fatal(got)
	}
	if len(sent.nodes) != 1 || sent.nodes[0].Tag != "ack" || sent.nodes[0].Attrs["id"] != "test" {
		t.Fatal(sent.tags())
	}
}

func TestGroupMembershipRequests(t *testing.T) {
	cli := groupTestClient(t, nil)
	parent := types.NewJID("333", types.GroupServer)
	first, second := types.NewJID("3", types.HiddenUserServer), types.NewJID("4", types.DefaultUserServer)
	var got []*events.GroupMembershipRequest
	cli.AddEventHandler(func(evt any) { got = append(got, evt.(*events.GroupMembershipRequest)) })
	node := groupNotification(
		waBinary.Node{Tag: "created_membership_requests", Attrs: waBinary.Attrs{"request_method": "non_admin_add", "parent_group_jid": parent, "suppress_sys_msg": "true"}, Content: []waBinary.Node{
			{Tag: "requested_user", Attrs: waBinary.Attrs{"jid": first, "username": "example", "phone_number": types.NewJID("5", types.DefaultUserServer)}},
			{Tag: "requested_user", Attrs: waBinary.Attrs{"jid": second}},
		}},
		waBinary.Node{Tag: "revoked_membership_requests", Content: []waBinary.Node{
			{Tag: "participant", Attrs: waBinary.Attrs{"jid": second}}, {Tag: "participant", Attrs: waBinary.Attrs{"jid": first}},
		}},
		waBinary.Node{Tag: "created_membership_requests", Attrs: waBinary.Attrs{"request_method": "invite_link"}},
		waBinary.Node{Tag: "membership_approval_request", Attrs: waBinary.Attrs{"request_method": "future", "parent_group_jid": parent}},
	)
	cli.handleNotification(t.Context(), node)
	if len(got) != 4 {
		t.Fatalf("received %d events", len(got))
	}
	if e := got[0]; e.Action != events.GroupRequestCreated || e.Method != "non_admin_add" || e.ParentGroup != parent || !e.SuppressSystemMessage || e.Timestamp.Unix() != 123 || len(e.Applicants) != 2 || e.Applicants[0].LID != first || e.Applicants[0].Username != "example" || e.Applicants[0].PhoneNumber.User != "5" || e.Applicants[1].JID != second {
		t.Fatal(e)
	}
	if e := got[1]; e.Action != events.GroupRequestRevoked || len(e.Applicants) != 2 || e.Applicants[0].JID != second || e.Applicants[1].JID != first {
		t.Fatal(e)
	}
	if e := got[2]; len(e.Applicants) != 1 || e.Applicants[0].JID != node.Attrs["participant"] {
		t.Fatal(e)
	}
	if e := got[3]; e.Action != events.GroupRequestPending || e.Method != "future" || e.ParentGroup != parent || len(e.Applicants) != 0 {
		t.Fatal(e)
	}
}

func TestGroupRequestInvalid(t *testing.T) {
	node := groupNotification()
	for _, content := range []any{[]byte("wrong"), []waBinary.Node{{Tag: "other"}}, []waBinary.Node{{Tag: "requested_user", Attrs: waBinary.Attrs{"jid": "wrong"}}}, make([]waBinary.Node, 20000)} {
		if _, err := parseMembershipRequest(node, &waBinary.Node{Tag: "created_membership_requests", Attrs: waBinary.Attrs{"request_method": "invite_link"}, Content: content}); err == nil {
			t.Errorf("accepted %T", content)
		}
	}
	if _, err := parseMembershipRequest(node, &waBinary.Node{Tag: "revoked_membership_requests"}); err == nil {
		t.Fatal("revoked using author fallback")
	}
}

func TestGroupsDirtyRefreshesNamedGroups(t *testing.T) {
	jid, other := types.NewJID("111", types.GroupServer), types.NewJID("222", types.GroupServer)
	member := types.NewJID("7", types.HiddenUserServer)
	queries := 0
	cli := groupTestClient(t, func(n *waBinary.Node) *waBinary.Node {
		queries++
		checkGroupIQ(t, n, "get", jid, waBinary.Node{Tag: "query", Attrs: waBinary.Attrs{"request": "interactive"}})
		return iqResult(n, waBinary.Node{Tag: "group", Attrs: waBinary.Attrs{"id": jid.User}, Content: []waBinary.Node{{Tag: "participant", Attrs: waBinary.Attrs{"jid": member}}}})
	})
	cli.Store.LIDs = guardedTestLIDs{}
	cli.groupCache = map[types.JID]*groupMetaCache{jid: {}, other: {}}
	var got *events.GroupsDirty
	cli.AddEventHandler(func(evt any) { got = evt.(*events.GroupsDirty) })
	node := groupNotification(waBinary.Node{Tag: "groups_dirty", Content: []waBinary.Node{{Tag: "group", Attrs: waBinary.Attrs{"jid": jid}}}})
	cli.handleNotification(t.Context(), node)
	if got != nil || cli.groupCache[jid] == nil {
		t.Fatal("accepted non-server dirty notification")
	}
	node.Attrs["from"] = types.GroupServerJID
	cli.handleNotification(t.Context(), node)
	if got == nil || len(got.JIDs) != 1 || got.JIDs[0] != jid || cli.groupCache[jid] != nil || cli.groupCache[other] == nil || queries != 0 {
		t.Fatal("wrong invalidation")
	}
	for range 2 {
		data, err := cli.getCachedGroupData(t.Context(), jid)
		if err != nil || len(data.Members) != 1 || data.Members[0] != member || queries != 1 {
			t.Fatal(data, err, queries)
		}
	}
	if _, err := parseGroupsDirty(node, &waBinary.Node{Content: make([]waBinary.Node, 10001)}); err == nil {
		t.Fatal("accepted oversized list")
	}
}

func BenchmarkGroupNotification(b *testing.B) {
	cli := &Client{}
	node := groupNotification(waBinary.Node{Tag: "locked"})
	b.ReportAllocs()
	for b.Loop() {
		handleGroupActions(b.Context(), cli, node)
	}
}

func TestGroupMembershipQueue(t *testing.T) {
	group, parent := types.NewJID("111", types.GroupServer), types.NewJID("222", types.GroupServer)
	user, admin := types.NewJID("1", types.HiddenUserServer), types.NewJID("2", types.HiddenUserServer)
	items := []waBinary.Node{
		{Tag: "membership_approval_request", Attrs: waBinary.Attrs{"jid": user, "request_time": "123", "request_method": "future", "requestor": admin, "requestor_username": "example", "parent_group_jid": parent}},
		{Tag: "membership_approval_request", Attrs: waBinary.Attrs{"jid": admin, "request_time": "234", "request_method": "invite_link"}},
	}
	cli := groupTestClient(t, func(n *waBinary.Node) *waBinary.Node {
		checkGroupIQ(t, n, "get", group, waBinary.Node{Tag: "membership_approval_requests"})
		return iqResult(n, waBinary.Node{Tag: "membership_approval_requests", Content: items})
	})
	got, err := cli.GetGroupRequestParticipants(t.Context(), group)
	if err != nil || len(got) != 2 || got[0].JID != user || got[0].AddedBy != admin || got[0].AddedByUsername != "example" || got[0].Method != "future" || got[0].ParentGroup != parent || got[1].AddedBy != admin {
		t.Fatal(got, err)
	}
	items[1].Attrs["requestor"] = "invalid"
	if got, err = cli.GetGroupRequestParticipants(t.Context(), group); err == nil || got != nil {
		t.Fatal("accepted invalid requestor", got)
	}
}

func TestGroupSuggestionNotifications(t *testing.T) {
	cli := groupTestClient(t, nil)
	sub, other := types.NewJID("222", types.GroupServer), types.NewJID("333", types.GroupServer)
	creator, next := types.NewJID("2", types.HiddenUserServer), types.NewJID("3", types.HiddenUserServer)
	items := []waBinary.Node{
		{Tag: "sub_group_suggestion", Attrs: waBinary.Attrs{"jid": sub, "creator": creator, "creation": "123"}, Content: []waBinary.Node{
			{Tag: "subject", Content: []byte("Hiking")}, {Tag: "description", Content: []waBinary.Node{{Tag: "body", Content: []byte("Trails")}}},
		}},
		{Tag: "sub_group_suggestion", Attrs: waBinary.Attrs{"jid": other, "creator": creator, "reason": "future"}},
	}
	node := groupNotification(
		waBinary.Node{Tag: "created_sub_group_suggestion", Content: items[:1]},
		waBinary.Node{Tag: "change_number", Attrs: waBinary.Attrs{"jid": next}, Content: items},
		waBinary.Node{Tag: "revoked_sub_group_suggestions", Content: items},
	)
	var got []*events.SubGroupSuggestionChange
	cli.AddEventHandler(func(evt any) { got = append(got, evt.(*events.SubGroupSuggestionChange)) })
	cli.handleNotification(t.Context(), node)
	if len(got) != 3 || got[0].Created.Subject != "Hiking" || got[0].Created.Description != "Trails" || got[1].OldOwner != creator || got[1].NewOwner != next || len(got[1].ChangedOwner) != 2 || len(got[2].Revoked) != 2 || got[2].Revoked[1].Reason != "future" {
		t.Fatal(got)
	}
	items[0].Content = []waBinary.Node{{Tag: "subject", Content: []byte("Hiking")}, {Tag: "is_existing_group", Content: []byte("true")}}
	if _, err := parseSuggestionChange(node, &node.GetChildren()[0]); err == nil {
		t.Fatal("accepted gated existing-group proposal")
	}
}
