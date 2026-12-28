// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/mex"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func newGroupTestClient(t *testing.T) *Client {
	t.Helper()
	device := &store.Device{
		ID:  &types.JID{User: "15550000001", Device: 1, Server: types.DefaultUserServer},
		LID: types.JID{User: "100000000000001", Device: 1, Server: types.HiddenUserServer},
	}
	device.SetAllStores(&store.NoopStore{})
	return NewClient(device, waLog.Noop)
}

func TestDeleteCommunity(t *testing.T) {
	ctx := context.Background()
	community := types.NewJID("120363000000000001", types.GroupServer)

	t.Run("sends delete_parent IQ", func(t *testing.T) {
		cli := newGroupTestClient(t)
		sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node)
		})
		if err := cli.DeleteCommunity(ctx, community); err != nil {
			t.Fatalf("DeleteCommunity failed: %v", err)
		}
		iqs := sent.iqs()
		if len(iqs) != 1 {
			t.Fatalf("sent %d IQs, want 1", len(iqs))
		}
		ag := iqs[0].AttrGetter()
		if ag.String("xmlns") != "w:g2" || ag.String("type") != "set" || ag.JID("to") != community {
			t.Fatalf("unexpected IQ attrs: %v", iqs[0].Attrs)
		}
		children := iqs[0].GetChildren()
		if len(children) != 1 || children[0].Tag != "delete_parent" || len(children[0].Attrs) != 0 || children[0].Content != nil {
			t.Fatalf("unexpected IQ children: %#v", children)
		}
	})

	t.Run("wraps 404 as ErrGroupNotFound", func(t *testing.T) {
		cli := newGroupTestClient(t)
		installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return &waBinary.Node{
				Tag:     "iq",
				Attrs:   waBinary.Attrs{"id": node.AttrGetter().String("id"), "type": "error"},
				Content: []waBinary.Node{{Tag: "error", Attrs: waBinary.Attrs{"code": "404", "text": "item-not-found"}}},
			}
		})
		err := cli.DeleteCommunity(ctx, community)
		if !errors.Is(err, ErrGroupNotFound) || !errors.Is(err, ErrIQNotFound) {
			t.Fatalf("err = %v, want ErrGroupNotFound / ErrIQNotFound", err)
		}
	})

	t.Run("rejects nil client and non-group JID", func(t *testing.T) {
		var nilClient *Client
		if err := nilClient.DeleteCommunity(ctx, community); !errors.Is(err, ErrClientIsNil) {
			t.Fatalf("nil client err = %v, want ErrClientIsNil", err)
		}
		cli := newGroupTestClient(t)
		for _, bad := range []types.JID{
			types.EmptyJID,
			types.NewJID("15550000002", types.DefaultUserServer),
			{User: "120363000000000001", Device: 1, Server: types.GroupServer},
		} {
			if err := cli.DeleteCommunity(ctx, bad); err == nil {
				t.Fatalf("expected error for invalid community JID %v", bad)
			}
		}
	})
}

func TestCreateSubGroupSuggestion(t *testing.T) {
	ctx := context.Background()
	community := types.NewJID("120363000000000001", types.GroupServer)
	suggested := types.NewJID("120363000000000099", types.GroupServer)
	creatorLID := types.NewJID("100000000000010", types.HiddenUserServer)
	creatorPN := types.NewJID("15550000010", types.DefaultUserServer)

	t.Run("sends exact stanza and parses response", func(t *testing.T) {
		cli := newGroupTestClient(t)
		approvalOn := true
		sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag: "sub_group_suggestion",
				Attrs: waBinary.Attrs{
					"jid":              suggested,
					"creator":          creatorLID,
					"creator_pn":       creatorPN,
					"creator_username": "alice",
					"creation":         "1700000100",
				},
			})
		})

		got, err := cli.CreateSubGroupSuggestion(ctx, community, ReqCreateSubGroupSuggestion{
			Name:                 "Book Club",
			Description:          "Weekly reads",
			IsLocked:             true,
			IsAnnounce:           true,
			IsHidden:             true,
			JoinApprovalRequired: &approvalOn,
			MemberAddMode:        types.GroupMemberAddModeAdmin,
		})
		if err != nil {
			t.Fatalf("CreateSubGroupSuggestion failed: %v", err)
		}
		iqs := sent.iqs()
		if len(iqs) != 1 {
			t.Fatalf("sent %d IQs, want 1", len(iqs))
		}
		ag := iqs[0].AttrGetter()
		if ag.String("xmlns") != "w:g2" || ag.String("type") != "set" || ag.JID("to") != community {
			t.Fatalf("unexpected IQ attrs: %v", iqs[0].Attrs)
		}
		sub, ok := iqs[0].GetOptionalChildByTag("sub_group_suggestion")
		if !ok {
			t.Fatalf("missing sub_group_suggestion child: %s", iqs[0])
		}
		if subj, ok := sub.GetOptionalChildByTag("subject"); !ok || string(subj.Content.([]byte)) != "Book Club" {
			t.Fatalf("unexpected subject child: %#v", subj)
		}
		desc, ok := sub.GetOptionalChildByTag("description")
		if !ok {
			t.Fatal("missing description child")
		}
		if body, ok := desc.GetOptionalChildByTag("body"); !ok || string(body.Content.([]byte)) != "Weekly reads" {
			t.Fatalf("unexpected description body: %#v", body)
		}
		for _, tag := range []string{"locked", "announcement", "hidden_group"} {
			if _, ok := sub.GetOptionalChildByTag(tag); !ok {
				t.Fatalf("missing expected child <%s>", tag)
			}
		}
		approval, ok := sub.GetOptionalChildByTag("membership_approval_mode")
		if !ok {
			t.Fatal("missing membership_approval_mode")
		}
		groupJoin := approval.GetChildByTag("group_join")
		if groupJoin.AttrGetter().String("state") != "on" {
			t.Fatalf("unexpected membership_approval_mode: %#v", approval)
		}
		if mode, ok := sub.GetOptionalChildByTag("member_add_mode"); !ok || string(mode.Content.([]byte)) != "admin_add" {
			t.Fatalf("unexpected member_add_mode: %#v", mode)
		}
		if got.JID != suggested || got.ParentJID != community || got.Creator != creatorLID || got.CreatorPN != creatorPN ||
			got.CreatorUsername != "alice" || got.CreatedAt.Unix() != 1700000100 || got.Subject != "Book Club" || got.Description != "Weekly reads" || got.DescriptionError != 0 {
			t.Fatalf("unexpected parsed suggestion: %+v", got)
		}
	})

	t.Run("parses description 406 error", func(t *testing.T) {
		cli := newGroupTestClient(t)
		installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag: "sub_group_suggestion",
				Attrs: waBinary.Attrs{
					"jid":      suggested,
					"creator":  creatorLID,
					"creation": "1700000200",
				},
				Content: []waBinary.Node{{
					Tag:   "description",
					Attrs: waBinary.Attrs{"error": "406"},
				}},
			})
		})
		got, err := cli.CreateSubGroupSuggestion(ctx, community, ReqCreateSubGroupSuggestion{
			Name:        "Events",
			Description: "Rejected",
		})
		if err != nil {
			t.Fatalf("CreateSubGroupSuggestion failed: %v", err)
		}
		if got.DescriptionError != 406 || got.Description != "" {
			t.Fatalf("got Description=%q DescriptionError=%d, want empty / 406", got.Description, got.DescriptionError)
		}
	})

	t.Run("rejects invalid request and malformed response", func(t *testing.T) {
		cli := newGroupTestClient(t)
		if _, err := cli.CreateSubGroupSuggestion(ctx, community, ReqCreateSubGroupSuggestion{}); err == nil {
			t.Fatal("expected error for empty subject")
		}
		if _, err := cli.CreateSubGroupSuggestion(ctx, community, ReqCreateSubGroupSuggestion{Name: "X", MemberAddMode: "bogus"}); err == nil {
			t.Fatal("expected error for invalid member add mode")
		}
		installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node)
		})
		if _, err := cli.CreateSubGroupSuggestion(ctx, community, ReqCreateSubGroupSuggestion{Name: "X"}); err == nil {
			t.Fatal("expected error for missing sub_group_suggestion element")
		}
		installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag:   "sub_group_suggestion",
				Attrs: waBinary.Attrs{"jid": creatorLID, "creator": creatorLID, "creation": "1700000200"},
			})
		})
		if _, err := cli.CreateSubGroupSuggestion(ctx, community, ReqCreateSubGroupSuggestion{Name: "X"}); err == nil {
			t.Fatal("expected error for non-group suggestion jid")
		}
	})
}

func TestSuggestExistingSubGroups(t *testing.T) {
	ctx := context.Background()
	community := types.NewJID("120363000000000001", types.GroupServer)
	g1 := types.NewJID("120363000000000011", types.GroupServer)
	g2 := types.NewJID("120363000000000012", types.GroupServer)

	cli := newGroupTestClient(t)
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		return iqResult(node, waBinary.Node{
			Tag: "sub_group_suggestion",
			Content: []waBinary.Node{
				{Tag: "group", Attrs: waBinary.Attrs{"jid": g1}},
				{Tag: "group", Attrs: waBinary.Attrs{"jid": g2, "error": "409"}},
			},
		})
	})

	results, err := cli.SuggestExistingSubGroups(ctx, community, []types.JID{g1, g2})
	if err != nil {
		t.Fatalf("SuggestExistingSubGroups failed: %v", err)
	}
	iqs := sent.iqs()
	if len(iqs) != 1 {
		t.Fatalf("sent %d IQs, want 1", len(iqs))
	}
	sub, ok := iqs[0].GetOptionalChildByTag("sub_group_suggestion")
	if !ok {
		t.Fatal("missing sub_group_suggestion node")
	}
	children := sub.GetChildrenByTag("group")
	if len(children) != 2 || children[0].AttrGetter().JID("jid") != g1 || children[1].AttrGetter().JID("jid") != g2 {
		t.Fatalf("unexpected group children: %#v", children)
	}
	if len(results) != 2 || results[0].JID != g1 || results[0].Error != 0 || results[1].JID != g2 || results[1].Error != 409 {
		t.Fatalf("unexpected results: %+v", results)
	}

	if _, err := cli.SuggestExistingSubGroups(ctx, community, nil); err == nil {
		t.Fatal("expected error for empty group slice")
	}
	installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		return iqResult(node, waBinary.Node{Tag: "sub_group_suggestion"})
	})
	if _, err := cli.SuggestExistingSubGroups(ctx, community, []types.JID{g1}); err == nil {
		t.Fatal("expected error when response has no <group> children")
	}
}

func TestUpdateSubGroupSuggestions(t *testing.T) {
	ctx := context.Background()
	community := types.NewJID("120363000000000001", types.GroupServer)
	g1 := types.NewJID("120363000000000021", types.GroupServer)
	g2 := types.NewJID("120363000000000022", types.GroupServer)
	creatorLID := types.NewJID("100000000000020", types.HiddenUserServer)
	creatorPN := types.NewJID("15550000020", types.DefaultUserServer)

	t.Run("approve sends creator and optional creator_pn", func(t *testing.T) {
		cli := newGroupTestClient(t)
		sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag: "sub_group_suggestions_action",
				Content: []waBinary.Node{{
					Tag: "approve",
					Content: []waBinary.Node{
						{Tag: "sub_group_suggestion", Attrs: waBinary.Attrs{"jid": g1, "creator": creatorLID, "creator_pn": creatorPN, "creator_username": "bob"}},
						{Tag: "sub_group_suggestion", Attrs: waBinary.Attrs{"jid": g2, "creator": creatorLID, "error": "404"}},
					},
				}},
			})
		})

		results, err := cli.UpdateSubGroupSuggestions(ctx, community, []types.SubGroupSuggestionTarget{
			{JID: g1, Creator: creatorLID, CreatorPN: creatorPN},
			{JID: g2, Creator: creatorLID},
		}, SubGroupSuggestionActionApprove)
		if err != nil {
			t.Fatalf("UpdateSubGroupSuggestions approve failed: %v", err)
		}
		iqs := sent.iqs()
		wrapper := iqs[0].GetChildByTag("sub_group_suggestions_action")
		actionNode := wrapper.GetChildByTag("approve")
		items := actionNode.GetChildrenByTag("sub_group_suggestion")
		if len(items) != 2 {
			t.Fatalf("got %d items, want 2", len(items))
		}
		if items[0].AttrGetter().JID("jid") != g1 || items[0].AttrGetter().JID("creator") != creatorLID || items[0].AttrGetter().JID("creator_pn") != creatorPN {
			t.Fatalf("unexpected item[0] attrs: %v", items[0].Attrs)
		}
		if _, hasPN := items[1].Attrs["creator_pn"]; hasPN {
			t.Fatalf("unexpected creator_pn on item[1]: %v", items[1].Attrs)
		}
		if len(results) != 2 || results[0].JID != g1 || results[0].Creator != creatorLID || results[0].CreatorUsername != "bob" || results[0].Error != 0 || results[1].Error != 404 {
			t.Fatalf("unexpected results: %+v", results)
		}
	})

	t.Run("reject sends reject action", func(t *testing.T) {
		cli := newGroupTestClient(t)
		sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag: "sub_group_suggestions_action",
				Content: []waBinary.Node{{
					Tag:     "reject",
					Content: []waBinary.Node{{Tag: "sub_group_suggestion", Attrs: waBinary.Attrs{"jid": g1, "creator": creatorLID}}},
				}},
			})
		})
		results, err := cli.UpdateSubGroupSuggestions(ctx, community, []types.SubGroupSuggestionTarget{
			{JID: g1, Creator: creatorLID},
		}, SubGroupSuggestionActionReject)
		if err != nil {
			t.Fatalf("UpdateSubGroupSuggestions reject failed: %v", err)
		}
		wrapper := sent.iqs()[0].GetChildByTag("sub_group_suggestions_action")
		if _, ok := wrapper.GetOptionalChildByTag("reject"); !ok {
			t.Fatal("missing reject child")
		}
		if len(results) != 1 || results[0].JID != g1 || results[0].Creator != creatorLID {
			t.Fatalf("unexpected results: %+v", results)
		}
	})

	t.Run("cancel omits creator attribute", func(t *testing.T) {
		cli := newGroupTestClient(t)
		sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag: "sub_group_suggestions_action",
				Content: []waBinary.Node{{
					Tag:     "cancel",
					Content: []waBinary.Node{{Tag: "sub_group_suggestion", Attrs: waBinary.Attrs{"jid": g1}}},
				}},
			})
		})
		results, err := cli.UpdateSubGroupSuggestions(ctx, community, []types.SubGroupSuggestionTarget{
			{JID: g1},
		}, SubGroupSuggestionActionCancel)
		if err != nil {
			t.Fatalf("UpdateSubGroupSuggestions cancel failed: %v", err)
		}
		wrapper := sent.iqs()[0].GetChildByTag("sub_group_suggestions_action")
		cancelNode := wrapper.GetChildByTag("cancel")
		items := cancelNode.GetChildrenByTag("sub_group_suggestion")
		if len(items) != 1 || items[0].AttrGetter().JID("jid") != g1 {
			t.Fatalf("unexpected cancel item: %#v", items)
		}
		if _, hasCreator := items[0].Attrs["creator"]; hasCreator {
			t.Fatalf("cancel must not include creator attr: %v", items[0].Attrs)
		}
		if len(results) != 1 || results[0].JID != g1 || results[0].Error != 0 {
			t.Fatalf("unexpected cancel results: %+v", results)
		}
	})

	t.Run("validates arguments and malformed response", func(t *testing.T) {
		cli := newGroupTestClient(t)
		if _, err := cli.UpdateSubGroupSuggestions(ctx, community, []types.SubGroupSuggestionTarget{{JID: g1}}, SubGroupSuggestionActionApprove); err == nil {
			t.Fatal("expected error for approve without creator")
		}
		if _, err := cli.UpdateSubGroupSuggestions(ctx, community, []types.SubGroupSuggestionTarget{{JID: g1, Creator: creatorLID}}, "invalid"); err == nil {
			t.Fatal("expected error for invalid action")
		}
		installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag: "sub_group_suggestions_action",
				Content: []waBinary.Node{{
					Tag:     "approve",
					Content: []waBinary.Node{{Tag: "sub_group_suggestion", Attrs: waBinary.Attrs{"jid": g1}}},
				}},
			})
		})
		if _, err := cli.UpdateSubGroupSuggestions(ctx, community, []types.SubGroupSuggestionTarget{{JID: g1, Creator: creatorLID}}, SubGroupSuggestionActionApprove); err == nil {
			t.Fatal("expected error when approve response omits creator")
		}
	})
}

func TestBatchGetGroupInfo(t *testing.T) {
	ctx := context.Background()
	g1 := types.NewJID("120363000000000101", types.GroupServer)
	g2 := types.NewJID("120363000000000102", types.GroupServer)
	g3 := types.NewJID("120363000000000103", types.GroupServer)
	g4 := types.NewJID("120363000000000104", types.GroupServer)
	member := types.NewJID("100000000000030", types.HiddenUserServer)

	t.Run("sends query with optional context and parses mixed results", func(t *testing.T) {
		cli := newGroupTestClient(t)
		sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag: "groups",
				Content: []waBinary.Node{
					{
						Tag: "group",
						Attrs: waBinary.Attrs{
							"id":       g1.User,
							"subject":  "Full Group",
							"creation": "1700000000",
							"size":     "1",
						},
						Content: []waBinary.Node{
							{Tag: "participant", Attrs: waBinary.Attrs{"jid": member, "type": "admin"}},
						},
					},
					{Tag: "group", Attrs: waBinary.Attrs{"id": g2.User, "truncated": "true", "size": "512"}},
					{Tag: "group", Attrs: waBinary.Attrs{"id": g3.User, "error": "403"}},
					{Tag: "group", Attrs: waBinary.Attrs{"id": g4.User, "error": "404"}},
				},
			})
		})

		results, err := cli.BatchGetGroupInfo(ctx, []types.JID{g1, g2, g3, g4}, &BatchGroupInfoParams{
			Context: "get_participating_groups_paginated",
		})
		if err != nil {
			t.Fatalf("BatchGetGroupInfo failed: %v", err)
		}
		iqs := sent.iqs()
		if len(iqs) != 1 {
			t.Fatalf("sent %d IQs, want 1", len(iqs))
		}
		ag := iqs[0].AttrGetter()
		if ag.String("xmlns") != "w:g2" || ag.String("type") != "get" || ag.JID("to") != types.GroupServerJID {
			t.Fatalf("unexpected IQ attrs: %v", iqs[0].Attrs)
		}
		queryNode, ok := iqs[0].GetOptionalChildByTag("query")
		if !ok || queryNode.AttrGetter().String("context") != "get_participating_groups_paginated" {
			t.Fatalf("unexpected query node: %#v", queryNode)
		}
		reqGroups := queryNode.GetChildrenByTag("group")
		if len(reqGroups) != 4 || reqGroups[0].AttrGetter().JID("jid") != g1 || reqGroups[3].AttrGetter().JID("jid") != g4 {
			t.Fatalf("unexpected requested groups: %#v", reqGroups)
		}

		if len(results) != 4 {
			t.Fatalf("got %d results, want 4", len(results))
		}
		if results[0].JID != g1 || results[0].GroupInfo == nil || results[0].GroupInfo.Name != "Full Group" || results[0].Truncated || results[0].Error != 0 {
			t.Fatalf("unexpected results[0]: %+v", results[0])
		}
		if results[1].JID != g2 || results[1].GroupInfo != nil || !results[1].Truncated || results[1].Size != 512 || results[1].Error != 0 {
			t.Fatalf("unexpected results[1]: %+v", results[1])
		}
		if results[2].JID != g3 || results[2].Error != 403 || results[2].GroupInfo != nil {
			t.Fatalf("unexpected results[2]: %+v", results[2])
		}
		if results[3].JID != g4 || results[3].Error != 404 || results[3].GroupInfo != nil {
			t.Fatalf("unexpected results[3]: %+v", results[3])
		}
		// Only full group info is cached.
		cli.groupCacheLock.Lock()
		_, hasG1 := cli.groupCache[g1]
		_, hasG2 := cli.groupCache[g2]
		cli.groupCacheLock.Unlock()
		if !hasG1 || hasG2 {
			t.Fatalf("cache mismatch: hasG1=%v hasG2=%v", hasG1, hasG2)
		}
	})

	t.Run("omits context attr when params nil", func(t *testing.T) {
		cli := newGroupTestClient(t)
		sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag:     "groups",
				Content: []waBinary.Node{{Tag: "group", Attrs: waBinary.Attrs{"id": g1.User, "error": "404"}}},
			})
		})
		if _, err := cli.BatchGetGroupInfo(ctx, []types.JID{g1}, nil); err != nil {
			t.Fatalf("BatchGetGroupInfo failed: %v", err)
		}
		queryNode := sent.iqs()[0].GetChildByTag("query")
		if _, hasCtx := queryNode.Attrs["context"]; hasCtx {
			t.Fatalf("expected no context attr, got %v", queryNode.Attrs)
		}
	})

	t.Run("validates arguments and malformed responses", func(t *testing.T) {
		cli := newGroupTestClient(t)
		if _, err := cli.BatchGetGroupInfo(ctx, nil, nil); err == nil {
			t.Fatal("expected error for empty JID list")
		}
		if _, err := cli.BatchGetGroupInfo(ctx, []types.JID{member}, nil); err == nil {
			t.Fatal("expected error for non-group JID")
		}
		installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node)
		})
		if _, err := cli.BatchGetGroupInfo(ctx, []types.JID{g1}, nil); err == nil {
			t.Fatal("expected error for missing <groups>")
		}
		installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag:     "groups",
				Content: []waBinary.Node{{Tag: "group", Attrs: waBinary.Attrs{"id": g1.User, "truncated": "true"}}},
			})
		})
		if _, err := cli.BatchGetGroupInfo(ctx, []types.JID{g1}, nil); err == nil {
			t.Fatal("expected error for truncated group missing size")
		}
	})
}

func TestRevokeGroupRequestCode(t *testing.T) {
	ctx := context.Background()
	group := types.NewJID("120363000000000201", types.GroupServer)
	u1 := types.NewJID("100000000000041", types.HiddenUserServer)
	u1PN := types.NewJID("15550000041", types.DefaultUserServer)
	u2 := types.NewJID("100000000000042", types.HiddenUserServer)

	cli := newGroupTestClient(t)
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		return iqResult(node, waBinary.Node{
			Tag: "revoke",
			Content: []waBinary.Node{
				{Tag: "participant", Attrs: waBinary.Attrs{"jid": u1, "phone_number": u1PN, "username": "carol"}},
				{Tag: "participant", Attrs: waBinary.Attrs{"jid": u2, "error": "404"}},
			},
		})
	})

	got, err := cli.RevokeGroupRequestCode(ctx, group, []types.JID{u1, u2})
	if err != nil {
		t.Fatalf("RevokeGroupRequestCode failed: %v", err)
	}
	iqs := sent.iqs()
	if len(iqs) != 1 {
		t.Fatalf("sent %d IQs, want 1", len(iqs))
	}
	ag := iqs[0].AttrGetter()
	if ag.String("xmlns") != "w:g2" || ag.String("type") != "set" || ag.JID("to") != group {
		t.Fatalf("unexpected IQ attrs: %v", iqs[0].Attrs)
	}
	revokeNode, ok := iqs[0].GetOptionalChildByTag("revoke")
	if !ok {
		t.Fatal("missing <revoke> node")
	}
	pNodes := revokeNode.GetChildrenByTag("participant")
	if len(pNodes) != 2 || pNodes[0].AttrGetter().JID("jid") != u1 || pNodes[1].AttrGetter().JID("jid") != u2 {
		t.Fatalf("unexpected participant children: %#v", pNodes)
	}
	if len(got) != 2 || got[0].JID != u1 || got[0].PhoneNumber != u1PN || got[0].Username != "carol" || got[0].Error != 0 ||
		got[1].JID != u2 || got[1].Error != 404 {
		t.Fatalf("unexpected parsed results: %+v", got)
	}

	if _, err := cli.RevokeGroupRequestCode(ctx, group, nil); err == nil {
		t.Fatal("expected error for empty participants")
	}
	if _, err := cli.RevokeGroupRequestCode(ctx, group, []types.JID{group}); err == nil {
		t.Fatal("expected error for non-user participant")
	}
	installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		return iqResult(node, waBinary.Node{
			Tag:     "revoke",
			Content: []waBinary.Node{{Tag: "participant"}},
		})
	})
	if _, err := cli.RevokeGroupRequestCode(ctx, group, []types.JID{u1}); err == nil {
		t.Fatal("expected error for malformed participant missing jid")
	}
}

func TestCancelGroupMembershipRequests(t *testing.T) {
	ctx := context.Background()
	group := types.NewJID("120363000000000301", types.GroupServer)
	u1 := types.NewJID("100000000000051", types.HiddenUserServer)
	u1PN := types.NewJID("15550000051", types.DefaultUserServer)
	u2 := types.NewJID("100000000000052", types.HiddenUserServer)

	cli := newGroupTestClient(t)
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		return iqResult(node, waBinary.Node{
			Tag: "cancel_membership_requests",
			Content: []waBinary.Node{
				{Tag: "participant", Attrs: waBinary.Attrs{"jid": u1, "phone_number": u1PN, "username": "dave"}},
				{Tag: "participant", Attrs: waBinary.Attrs{"jid": u2, "error": "401"}},
			},
		})
	})

	got, err := cli.CancelGroupMembershipRequests(ctx, group, []types.JID{u1, u2})
	if err != nil {
		t.Fatalf("CancelGroupMembershipRequests failed: %v", err)
	}
	iqs := sent.iqs()
	if len(iqs) != 1 {
		t.Fatalf("sent %d IQs, want 1", len(iqs))
	}
	ag := iqs[0].AttrGetter()
	if ag.String("xmlns") != "w:g2" || ag.String("type") != "set" || ag.JID("to") != group {
		t.Fatalf("unexpected IQ attrs: %v", iqs[0].Attrs)
	}
	cancelNode, ok := iqs[0].GetOptionalChildByTag("cancel_membership_requests")
	if !ok {
		t.Fatal("missing <cancel_membership_requests> node")
	}
	pNodes := cancelNode.GetChildrenByTag("participant")
	if len(pNodes) != 2 || pNodes[0].AttrGetter().JID("jid") != u1 || pNodes[1].AttrGetter().JID("jid") != u2 {
		t.Fatalf("unexpected participant children: %#v", pNodes)
	}
	if len(got) != 2 || got[0].JID != u1 || got[0].PhoneNumber != u1PN || got[0].Username != "dave" || got[0].Error != 0 ||
		got[1].JID != u2 || got[1].Error != 401 {
		t.Fatalf("unexpected parsed results: %+v", got)
	}

	if _, err := cli.CancelGroupMembershipRequests(ctx, group, nil); err == nil {
		t.Fatal("expected error for empty participants")
	}
	installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		return iqResult(node)
	})
	if _, err := cli.CancelGroupMembershipRequests(ctx, group, []types.JID{u1}); err == nil {
		t.Fatal("expected error for missing cancel_membership_requests element")
	}
}

func TestGetGroupProfilePictures(t *testing.T) {
	ctx := context.Background()
	community := types.NewJID("120363000000000401", types.GroupServer)
	sub1 := types.NewJID("120363000000000402", types.GroupServer)
	sub2 := types.NewJID("120363000000000403", types.GroupServer)
	hint := types.NewJID("120363000000000404", types.GroupServer)

	t.Run("queries parent and subgroup pictures with hint and size", func(t *testing.T) {
		cli := newGroupTestClient(t)
		sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag: "pictures",
				Content: []waBinary.Node{
					{
						Tag: "picture",
						Attrs: waBinary.Attrs{
							"parent_group_jid": community,
							"id":               "pic-1",
							"type":             "image",
							"url":              "https://pps.whatsapp.net/v/pic1",
							"direct_path":      "/v/pic1",
						},
					},
					{
						Tag: "picture",
						Attrs: waBinary.Attrs{
							"sub_group_jid": sub1,
							"id":            "pic-2",
							"type":          "preview",
						},
						Content: []byte{0xff, 0xd8, 0xff},
					},
					{
						Tag: "picture",
						Attrs: waBinary.Attrs{
							"sub_group_jid": sub2,
							"status":        "304",
						},
					},
				},
			})
		})

		results, err := cli.GetGroupProfilePictures(ctx, []types.GroupProfilePictureTarget{
			{JID: community, IsParentGroup: true},
			{JID: sub1, Preview: true, Query: "blob"},
			{JID: sub2, Preview: true, ExistingID: "old-id"},
		}, &GetGroupProfilePicturesParams{
			To:              community,
			SubGroupHintJID: hint,
			Size:            3,
		})
		if err != nil {
			t.Fatalf("GetGroupProfilePictures failed: %v", err)
		}

		iqs := sent.iqs()
		if len(iqs) != 1 {
			t.Fatalf("sent %d IQs, want 1", len(iqs))
		}
		ag := iqs[0].AttrGetter()
		if ag.String("xmlns") != "w:g2" || ag.String("type") != "get" || ag.JID("to") != community {
			t.Fatalf("unexpected IQ attrs: %v", iqs[0].Attrs)
		}
		picsNode, ok := iqs[0].GetOptionalChildByTag("pictures")
		if !ok {
			t.Fatal("missing <pictures> node")
		}
		pag := picsNode.AttrGetter()
		if pag.JID("linked_groups_membership_hint") != hint || pag.Int("size") != 3 {
			t.Fatalf("unexpected <pictures> attrs: %v", picsNode.Attrs)
		}
		pNodes := picsNode.GetChildrenByTag("picture")
		if len(pNodes) != 3 {
			t.Fatalf("got %d picture nodes, want 3", len(pNodes))
		}
		p0 := pNodes[0].AttrGetter()
		if p0.JID("parent_group_jid") != community || p0.String("type") != "image" || p0.String("query") != "url" {
			t.Fatalf("unexpected picture[0]: %v", pNodes[0].Attrs)
		}
		p1 := pNodes[1].AttrGetter()
		if p1.JID("sub_group_jid") != sub1 || p1.String("type") != "preview" || p1.String("query") != "blob" {
			t.Fatalf("unexpected picture[1]: %v", pNodes[1].Attrs)
		}
		p2 := pNodes[2].AttrGetter()
		if p2.JID("sub_group_jid") != sub2 || p2.String("id") != "old-id" || p2.String("type") != "preview" {
			t.Fatalf("unexpected picture[2]: %v", pNodes[2].Attrs)
		}

		if len(results) != 3 {
			t.Fatalf("got %d results, want 3", len(results))
		}
		if !results[0].IsParentGroup || results[0].JID != community || results[0].Status != 0 ||
			results[0].Info == nil || results[0].Info.ID != "pic-1" || results[0].Info.URL != "https://pps.whatsapp.net/v/pic1" || results[0].Info.DirectPath != "/v/pic1" {
			t.Fatalf("unexpected results[0]: %+v", results[0])
		}
		if results[1].IsParentGroup || results[1].JID != sub1 || results[1].Info == nil || results[1].Info.Type != "preview" || len(results[1].Data) != 3 {
			t.Fatalf("unexpected results[1]: %+v", results[1])
		}
		if results[2].IsParentGroup || results[2].JID != sub2 || results[2].Status != 304 || results[2].Info != nil {
			t.Fatalf("unexpected results[2]: %+v", results[2])
		}
	})

	t.Run("defaults IQ recipient to g.us and handles 204", func(t *testing.T) {
		cli := newGroupTestClient(t)
		sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag:     "pictures",
				Content: []waBinary.Node{{Tag: "picture", Attrs: waBinary.Attrs{"sub_group_jid": sub1, "status": "204"}}},
			})
		})
		results, err := cli.GetGroupProfilePictures(ctx, []types.GroupProfilePictureTarget{{JID: sub1}}, nil)
		if err != nil {
			t.Fatalf("GetGroupProfilePictures failed: %v", err)
		}
		if sent.iqs()[0].AttrGetter().JID("to") != types.GroupServerJID {
			t.Fatalf("expected to=g.us, got %v", sent.iqs()[0].Attrs["to"])
		}
		if len(results) != 1 || results[0].Status != 204 {
			t.Fatalf("unexpected results: %+v", results)
		}
	})

	t.Run("validates arguments and malformed responses", func(t *testing.T) {
		cli := newGroupTestClient(t)
		if _, err := cli.GetGroupProfilePictures(ctx, nil, nil); err == nil {
			t.Fatal("expected error for empty targets")
		}
		if _, err := cli.GetGroupProfilePictures(ctx, []types.GroupProfilePictureTarget{{JID: sub1, Query: "xml"}}, nil); err == nil {
			t.Fatal("expected error for invalid query")
		}
		installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag:     "pictures",
				Content: []waBinary.Node{{Tag: "picture", Attrs: waBinary.Attrs{"id": "x", "type": "image"}}},
			})
		})
		if _, err := cli.GetGroupProfilePictures(ctx, []types.GroupProfilePictureTarget{{JID: sub1}}, nil); err == nil {
			t.Fatal("expected error for picture missing parent_group_jid/sub_group_jid")
		}
		installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag:     "pictures",
				Content: []waBinary.Node{{Tag: "picture", Attrs: waBinary.Attrs{"sub_group_jid": sub1, "id": "x", "type": "avatar"}}},
			})
		})
		if _, err := cli.GetGroupProfilePictures(ctx, []types.GroupProfilePictureTarget{{JID: sub1}}, nil); err == nil {
			t.Fatal("expected error for invalid picture type")
		}
	})
}

func TestTransferCommunityOwnership(t *testing.T) {
	ctx := context.Background()
	community := types.NewJID("120363000000000501", types.GroupServer)
	newOwner := types.NewJID("100000000000061", types.HiddenUserServer)

	t.Run("sends exact MEX mutation and validates response", func(t *testing.T) {
		cli := newGroupTestClient(t)
		sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			respJSON, _ := json.Marshal(map[string]any{
				"data": map[string]any{
					"xwa2_group_update_users_role": map[string]any{
						"group_id": community.String(),
						"lid_migration_state": map[string]any{
							"addressing_mode": "LID",
						},
					},
				},
			})
			return iqResult(node, waBinary.Node{Tag: "result", Content: respJSON})
		})

		if err := cli.TransferCommunityOwnership(ctx, community, newOwner); err != nil {
			t.Fatalf("TransferCommunityOwnership failed: %v", err)
		}
		iqs := sent.iqs()
		if len(iqs) != 1 {
			t.Fatalf("sent %d IQs, want 1", len(iqs))
		}
		ag := iqs[0].AttrGetter()
		if ag.String("xmlns") != "w:mex" || ag.String("type") != "get" || ag.JID("to") != types.ServerJID {
			t.Fatalf("unexpected IQ attrs: %v", iqs[0].Attrs)
		}
		queryNode, ok := iqs[0].GetOptionalChildByTag("query")
		if !ok {
			t.Fatal("missing <query> node")
		}
		binding, _ := mex.Lookup(mex.TransferCommunityOwnership)
		if queryNode.AttrGetter().String("query_id") != binding.DocumentID {
			t.Fatalf("query_id = %q, want %q", queryNode.AttrGetter().String("query_id"), binding.DocumentID)
		}
		var payload struct {
			Variables transferCommunityOwnershipVariables `json:"variables"`
		}
		if err := json.Unmarshal(queryNode.Content.([]byte), &payload); err != nil {
			t.Fatalf("unmarshal payload: %v", err)
		}
		if payload.Variables.Input.GroupID != community.String() ||
			len(payload.Variables.Input.RoleUpdates) != 1 ||
			payload.Variables.Input.RoleUpdates[0].NewRole != "SUPERADMIN_MEMBER" ||
			payload.Variables.Input.RoleUpdates[0].UserJID != newOwner.String() {
			t.Fatalf("unexpected variables: %+v", payload.Variables)
		}
	})

	t.Run("rejects invalid inputs and mismatched or malformed responses", func(t *testing.T) {
		cli := newGroupTestClient(t)
		if err := cli.TransferCommunityOwnership(ctx, newOwner, newOwner); err == nil {
			t.Fatal("expected error for non-group community JID")
		}
		if err := cli.TransferCommunityOwnership(ctx, community, community); err == nil {
			t.Fatal("expected error for non-user newOwner JID")
		}
		if err := decodeTransferCommunityOwnershipResponse(json.RawMessage(`{}`), community); err == nil {
			t.Fatal("expected error when xwa2_group_update_users_role is missing")
		}
		if err := decodeTransferCommunityOwnershipResponse(json.RawMessage(`{"xwa2_group_update_users_role":{"group_id":"120363000000000999@g.us"}}`), community); err == nil {
			t.Fatal("expected error for mismatched group_id")
		}
	})

	t.Run("dispatches CommunityOwnerUpdate from MEX notification", func(t *testing.T) {
		cli := newGroupTestClient(t)
		oldOwner := types.NewJID("100000000000060", types.HiddenUserServer)
		oldOwnerPN := types.NewJID("15550000060", types.DefaultUserServer)
		var got *events.CommunityOwnerUpdate
		cli.AddEventHandler(func(evt any) {
			if e, ok := evt.(*events.CommunityOwnerUpdate); ok {
				got = e
			}
		})
		body := []byte(`{"data":{"xwa2_notify_group_on_participants_roles_change":{"id":"120363000000000501@g.us","update_time":"1700000500000","updated_by":{"id":"100000000000060@lid","notify_name":"Alice","pn":"15550000060@s.whatsapp.net"},"role_updates":[{"new_role":"SUPERADMIN_MEMBER","user_jid":"100000000000061@lid","user":{"jid":"100000000000061@lid"}}]}}}`)
		cli.handleMexNotification(ctx, &waBinary.Node{
			Tag:   "notification",
			Attrs: waBinary.Attrs{"type": "mex", "t": "1700000500"},
			Content: []waBinary.Node{{
				Tag:     "update",
				Attrs:   waBinary.Attrs{"op_name": "NotificationCommunityOwnerUpdate"},
				Content: body,
			}},
		})
		if got == nil {
			t.Fatal("expected CommunityOwnerUpdate event")
		}
		if got.JID != community || got.OldOwner != oldOwner || got.OldOwnerPN != oldOwnerPN || got.NewOwner != newOwner ||
			got.Notify != "Alice" || got.Timestamp.UnixMilli() != 1700000500000 || got.Mex.OpName != "NotificationCommunityOwnerUpdate" {
			t.Fatalf("unexpected event: %+v", got)
		}

		// Non-SUPERADMIN_MEMBER role update must be ignored.
		got = nil
		badRole := []byte(`{"data":{"xwa2_notify_group_on_participants_roles_change":{"id":"120363000000000501@g.us","update_time":"1700000500000","role_updates":[{"new_role":"ADMIN","user_jid":"100000000000061@lid"}]}}}`)
		cli.handleMexNotification(ctx, &waBinary.Node{
			Tag:   "notification",
			Attrs: waBinary.Attrs{"type": "mex", "t": "1700000500"},
			Content: []waBinary.Node{{
				Tag:     "update",
				Attrs:   waBinary.Attrs{"op_name": "NotificationCommunityOwnerUpdate"},
				Content: badRole,
			}},
		})
		if got != nil {
			t.Fatalf("expected non-SUPERADMIN_MEMBER notification to be ignored, got %+v", got)
		}
	})
}
