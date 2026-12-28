// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"reflect"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
)

func TestGroupInvitePreview(t *testing.T) {
	group, admin := types.NewJID("111", types.GroupServer), types.NewJID("2", types.HiddenUserServer)
	request := waBinary.Node{Tag: "add_request", Attrs: waBinary.Attrs{"admin": admin, "code": "token", "expiration": "1234"}}
	cli := groupTestClient(t, func(n *waBinary.Node) *waBinary.Node {
		checkGroupIQ(t, n, "get", group, waBinary.Node{Tag: "query", Content: []waBinary.Node{request}})
		return iqResult(n, waBinary.Node{Tag: "group", Attrs: waBinary.Attrs{"id": group.User}, Content: []waBinary.Node{{Tag: "membership_approval_request"}, {Tag: "linked_parent", Attrs: waBinary.Attrs{"jid": types.NewJID("333", types.GroupServer), "subject": "parent"}}}})
	})
	info, err := cli.GetGroupInfoFromInvite(t.Context(), group, admin, "token", 1234)
	if err != nil || !info.MembershipApprovalRequest || info.LinkedParentName != "parent" {
		t.Fatal(info, err)
	}
	for _, kind := range []string{"image", "preview"} {
		cli = groupTestClient(t, func(n *waBinary.Node) *waBinary.Node {
			want := waBinary.Node{Tag: "picture", Attrs: waBinary.Attrs{"type": kind, "query": "url"}}
			if kind == "image" {
				want.Content = []waBinary.Node{request}
				if n.Attrs["xmlns"] != "w:profile:picture" || n.Attrs["to"] != types.ServerJID || n.Attrs["target"] != group || n.Attrs["type"] != "get" || !reflect.DeepEqual(n.GetChildren(), []waBinary.Node{want}) {
					t.Errorf("unexpected private image IQ: %s", n)
				}
			} else {
				want.Attrs["invite"] = "token"
				checkGroupIQ(t, n, "get", group, want)
			}
			return iqResult(n, waBinary.Node{Tag: "picture", Attrs: waBinary.Attrs{"type": kind, "id": "a", "url": "https://example.org/image", "direct_path": "/image"}})
		})
		var pic *types.ProfilePictureInfo
		if kind == "image" {
			pic, err = cli.GetGroupPictureFromInvite(t.Context(), group, admin, "token", 1234)
		} else {
			pic, err = cli.GetGroupPictureFromLink(t.Context(), group, InviteLinkPrefix+"token")
		}
		if err != nil || pic.ID != "a" || pic.Type != kind || pic.DirectPath != "/image" {
			t.Fatal(pic, err)
		}
	}
	for _, tag := range []string{"picture", "wrong"} {
		if _, err := parseInvitePicture(&waBinary.Node{Content: []waBinary.Node{{Tag: tag, Attrs: waBinary.Attrs{"id": 123}}}}); err == nil {
			t.Fatal("accepted invalid picture")
		}
	}
}

func TestGroupSubGroupInfo(t *testing.T) {
	parent, sub, hint := types.NewJID("111", types.GroupServer), types.NewJID("222", types.GroupServer), types.NewJID("333", types.GroupServer)
	group := waBinary.Node{Tag: "group", Attrs: waBinary.Attrs{"id": sub.User, "size": "12", "subject": "sub", "creation": "1234"}, Content: []waBinary.Node{
		{Tag: "membership_approval_mode", Content: []waBinary.Node{{Tag: "group_join", Attrs: waBinary.Attrs{"state": "on"}}}},
		{Tag: "membership_approval_request", Attrs: waBinary.Attrs{"error": "304"}}, {Tag: "admin_request_required"}, {Tag: "suspended"}, {Tag: "hidden_group"},
	}}
	cli := groupTestClient(t, func(n *waBinary.Node) *waBinary.Node {
		checkGroupIQ(t, n, "get", parent, waBinary.Node{Tag: "query_linked", Attrs: waBinary.Attrs{"jid": sub, "type": "sub_group", "sub_group_jid": hint}})
		return iqResult(n, waBinary.Node{Tag: "linked_group", Attrs: waBinary.Attrs{"jid": sub}, Content: []waBinary.Node{group}})
	})
	g, err := cli.GetSubGroupInfo(t.Context(), parent, sub, hint)
	if err != nil || g.JID != sub || g.LinkedParentJID != parent || !g.IsJoinApprovalRequired || g.MembershipApprovalRequest || !g.AdminRequestRequired || !g.Suspended || !g.HiddenGroup || g.ParticipantCount != 12 {
		t.Fatal(g, err)
	}
	group.Attrs["id"] = "other"
	if _, err = cli.GetSubGroupInfo(t.Context(), parent, sub, hint); err == nil {
		t.Fatal("accepted mismatched group")
	}
}
