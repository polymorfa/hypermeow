// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
)

func TestCommunityRemoval(t *testing.T) {
	parent := types.NewJID("111", types.GroupServer)
	first, second := types.NewJID("1", types.HiddenUserServer), types.NewJID("2", types.DefaultUserServer)
	people := []types.JID{first, second}
	good := waBinary.Node{Tag: "participant", Attrs: waBinary.Attrs{"jid": first}}
	failed := waBinary.Node{Tag: "participant", Attrs: waBinary.Attrs{"jid": second, "error": "405"}}
	results := []waBinary.Node{failed, good}
	cli := groupTestClient(t, func(n *waBinary.Node) *waBinary.Node {
		checkGroupIQ(t, n, "set", parent, waBinary.Node{Tag: "remove", Attrs: waBinary.Attrs{"linked_groups": "true"}, Content: []waBinary.Node{good, {Tag: "participant", Attrs: waBinary.Attrs{"jid": second}}}})
		return iqResult(n, waBinary.Node{Tag: "remove", Content: results})
	})
	got, err := cli.RemoveCommunityParticipants(t.Context(), parent, people)
	if err != nil || len(got) != 2 || got[0].JID != first || got[0].Error != 0 || got[1].JID != second || got[1].Error != 405 {
		t.Fatal(got, err)
	}
	for _, bad := range [][]waBinary.Node{{good}, {good, good}, {good, {Tag: "participant", Attrs: waBinary.Attrs{"jid": second, "error": "invalid"}}}, {good, {Tag: "participant", Attrs: waBinary.Attrs{"jid": parent}}}} {
		results = bad
		if got, err = cli.RemoveCommunityParticipants(t.Context(), parent, people); err == nil || got != nil {
			t.Fatal("accepted malformed result", got)
		}
	}
	for _, bad := range [][]types.JID{nil, {first, first}, {parent}, make([]types.JID, 1025)} {
		if _, err = cli.RemoveCommunityParticipants(t.Context(), parent, bad); err == nil {
			t.Fatal("accepted invalid participants")
		}
	}
}

func TestCommunityLeave(t *testing.T) {
	parent := types.NewJID("111", types.GroupServer)
	req := waBinary.Node{Tag: "leave", Content: []waBinary.Node{{Tag: "linked_groups", Attrs: waBinary.Attrs{"parent_group_jid": parent}}}}
	result := req
	cli := groupTestClient(t, func(n *waBinary.Node) *waBinary.Node {
		checkGroupIQ(t, n, "set", types.GroupServerJID, req)
		return iqResult(n, result)
	})
	if err := cli.LeaveCommunity(t.Context(), parent); err != nil {
		t.Fatal(err)
	}
	result = waBinary.Node{Tag: "leave", Content: []waBinary.Node{{Tag: "linked_groups", Attrs: waBinary.Attrs{"parent_group_jid": parent, "error": "403"}}}}
	if err := cli.LeaveCommunity(t.Context(), parent); err == nil {
		t.Fatal("accepted failed leave")
	}
}
