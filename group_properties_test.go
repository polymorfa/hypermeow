// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"fmt"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

func TestGroupPropertyIQ(t *testing.T) {
	jid := types.NewJID("111", types.GroupServer)
	for blocked, tag := range map[bool]string{true: "no_frequently_forwarded", false: "frequently_forwarded_ok"} {
		cli := groupTestClient(t, func(n *waBinary.Node) *waBinary.Node {
			checkGroupIQ(t, n, "set", jid, waBinary.Node{Tag: tag})
			return iqResult(n)
		})
		if err := cli.SetGroupNoFrequentlyForwarded(t.Context(), jid, blocked); err != nil {
			t.Fatal(err)
		}
		evt, _, err := cli.parseGroupChange(groupNotification(waBinary.Node{Tag: tag}))
		if err != nil || evt.NoFrequentlyForwarded == nil || *evt.NoFrequentlyForwarded != blocked {
			t.Fatal(evt, err)
		}
	}
}

func TestGroupPropertyMetadata(t *testing.T) {
	cli := groupTestClient(t, nil)
	children := []waBinary.Node{
		{Tag: "growth_locked", Attrs: waBinary.Attrs{"type": "invite", "expiration": "300"}}, {Tag: "suspended"},
		{Tag: "appeal_status", Attrs: waBinary.Attrs{"type": "future"}}, {Tag: "appeal_update_time", Attrs: waBinary.Attrs{"value": "123"}},
		{Tag: "no_frequently_forwarded"}, {Tag: "general_chat"}, {Tag: "hidden_group"}, {Tag: "auto_add_disabled"},
		{Tag: "allow_non_admin_sub_group_creation"}, {Tag: "group_safety_check"}, {Tag: "member_share_group_history_mode", Content: []byte("admin_share")},
	}
	g, err := cli.parseGroupNode(&waBinary.Node{Tag: "group", Attrs: waBinary.Attrs{"id": "111"}, Content: children})
	if err != nil || !g.Suspended || g.Appeal.Status != "future" || g.Appeal.UpdateTime != 123 || !g.GrowthLock.Locked || g.GrowthLock.Expiration.Unix() != 300 || !g.NoFrequentlyForwarded || !g.GeneralChat || !g.HiddenGroup || !g.AutoAddDisabled || !g.AllowNonAdminSubGroupCreation || !g.GroupSafetyCheck || g.MemberShareGroupHistoryMode != "admin_share" {
		t.Fatal(g, err)
	}
	evt, _, err := cli.parseGroupChange(groupNotification(children[0], children[7], children[8], children[9], waBinary.Node{Tag: "member_add_mode", Content: []byte("future")}))
	if err != nil || !evt.GrowthLock.Locked || !evt.AutoAddDisabled || !*evt.AllowNonAdminSubGroupCreation || !*evt.GroupSafetyCheck || *evt.MemberAddMode != "future" {
		t.Fatal(evt, err)
	}
	evt, _, err = cli.parseGroupChange(groupNotification(waBinary.Node{Tag: "growth_unlocked"}, waBinary.Node{Tag: "not_allow_non_admin_sub_group_creation"}))
	if err != nil || evt.GrowthLock.Locked || *evt.AllowNonAdminSubGroupCreation {
		t.Fatal(evt, err)
	}
	for _, tag := range []string{"member_add_mode", "growth_locked", "membership_approval_mode"} {
		if _, _, err := cli.parseGroupChange(groupNotification(waBinary.Node{Tag: tag})); err == nil {
			t.Errorf("accepted empty %s", tag)
		}
	}
}

func TestGroupMexProperties(t *testing.T) {
	cli := groupTestClient(t, nil)
	var got []*events.GroupInfo
	cli.AddEventHandler(func(e any) { got = append(got, e.(*events.GroupInfo)) })
	var updates []waBinary.Node
	for _, item := range []struct{ op, props string }{
		{"PropertyUpdate", `"allow_non_admin_sub_group_creation":true`},
		{"HiddenPropertyUpdate", `"hidden_group":false`},
		{"SafetyCheckPropertyUpdate", `"group_safety_check":true`},
		{"MemberLinkPropertyUpdate", `"member_link_mode":"FUTURE"`},
		{"MemberShareGroupHistoryModePropertyUpdate", `"member_share_group_history_mode":"ADMIN_SHARE"`},
		{"AppealStatusUpdate", `"appeal_status":"IN_REVIEW","appeal_update_time":"789"`},
		{"HiddenPropertyUpdate", `"hidden_group":"false"`},
		{"MemberLinkPropertyUpdate", `"hidden_group":true`},
		{"AppealStatusUpdate", `"appeal_status":"APPROVED","appeal_update_time":-1`},
		{"CustomReactionsPropertyUpdate", `"group_custom_reactions":{}`},
	} {
		payload := fmt.Sprintf(`{"data":{"xwa2_notify_group_on_prop_change":{"id":"111@g.us","updated_by":{"id":"2@lid","pn":"3@s.whatsapp.net","notify_name":"Example"},"update_time":"123456","properties":{%s}}}}`, item.props)
		updates = append(updates, waBinary.Node{Tag: "update", Attrs: waBinary.Attrs{"op_name": "NotificationGroup" + item.op}, Content: []byte(payload)})
	}
	cli.handleMexNotification(t.Context(), &waBinary.Node{Content: updates})
	if len(got) != 6 {
		t.Fatalf("got %d changes", len(got))
	}
	for _, e := range got {
		if e.JID.User != "111" || e.Timestamp.UnixMilli() != 123456 || e.Sender.User != "2" || e.SenderPN.User != "3" || e.Notify != "Example" {
			t.Fatal(e)
		}
	}
	if !*got[0].AllowNonAdminSubGroupCreation || *got[1].HiddenGroup || !*got[2].GroupSafetyCheck || *got[3].MemberLinkMode != "FUTURE" || *got[4].MemberShareGroupHistoryMode != "admin_share" || got[5].Appeal.Status != "IN_REVIEW" || got[5].Appeal.UpdateTime != 789 {
		t.Fatal(got)
	}
}

func TestGroupLinkedChanges(t *testing.T) {
	cli := groupTestClient(t, nil)
	g1, g2 := types.NewJID("111", types.GroupServer), types.NewJID("222", types.GroupServer)
	user := types.NewJID("1", types.HiddenUserServer)
	groups := []waBinary.Node{{Tag: "group", Attrs: waBinary.Attrs{"jid": g1}}, {Tag: "group", Attrs: waBinary.Attrs{"jid": g2}, Content: []waBinary.Node{{Tag: "hidden_group"}}}}
	participants := []waBinary.Node{{Tag: "participant", Attrs: waBinary.Attrs{"jid": user, "expiration": "1234"}}}
	evt, _, err := cli.parseGroupChange(groupNotification(
		waBinary.Node{Tag: "link", Attrs: waBinary.Attrs{"link_type": "sub_group"}, Content: groups},
		waBinary.Node{Tag: "unlink", Attrs: waBinary.Attrs{"unlink_type": "sibling_group", "unlink_reason": "future"}, Content: groups},
		waBinary.Node{Tag: "linked_group_promote", Attrs: waBinary.Attrs{"jid": g1}, Content: participants},
		waBinary.Node{Tag: "revoke", Content: participants},
	))
	if err != nil || evt.Link.Group.JID != g1 || len(evt.LinkTargets) != 2 || !evt.LinkTargets[1].HiddenGroup || evt.Unlink.UnlinkReason != "future" || len(evt.UnlinkTargets) != 2 || evt.LinkedRole.Group != g1 || !evt.LinkedRole.Promoted || evt.LinkedRole.Participants[0] != user || evt.RevokedInvites[0].Expiration.Unix() != 1234 {
		t.Fatal(evt, err)
	}
}

func TestGroupMetadataKeepsParticipantsWithMalformedSettings(t *testing.T) {
	cli := groupTestClient(t, nil)
	member := waBinary.Node{Tag: "participant", Attrs: waBinary.Attrs{"jid": types.NewJID("1", types.HiddenUserServer)}}
	for _, bad := range []waBinary.Node{
		{Tag: "growth_locked", Attrs: waBinary.Attrs{"type": "invite"}},
		{Tag: "membership_approval_mode", Attrs: waBinary.Attrs{"state": "on"}},
		{Tag: "membership_approval_request", Attrs: waBinary.Attrs{"error": ""}},
		{Tag: "linked_parent", Attrs: waBinary.Attrs{"jid": types.ServerJID}},
		{Tag: "appeal_update_time", Attrs: waBinary.Attrs{"value": "-1"}},
		{Tag: "member_add_mode", Content: "invalid"},
	} {
		group, err := cli.parseGroupNode(&waBinary.Node{Tag: "group", Attrs: waBinary.Attrs{"id": "111"}, Content: []waBinary.Node{bad, member}})
		if err != nil || len(group.Participants) != 1 {
			t.Errorf("malformed %s broke the group: %v, %v", bad.Tag, group, err)
		}
	}
	if _, err := parseGroupJoin(&waBinary.Node{Content: []waBinary.Node{{Tag: "membership_approval_request", Attrs: waBinary.Attrs{"error": "403"}}}}, types.NewJID("111", types.GroupServer)); err == nil {
		t.Fatal("accepted unsuccessful approval request")
	}
	if _, err := parseGroupJoin(&waBinary.Node{Content: []waBinary.Node{}}, types.NewJID("111", types.GroupServer)); err != nil {
		t.Fatal(err)
	}
}
