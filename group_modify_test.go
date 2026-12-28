// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"slices"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func TestGroupModifyNotification(t *testing.T) {
	groupJID := types.NewJID("120363000000001", types.GroupServer)
	oldPN := types.NewJID("15550001111", types.DefaultUserServer)
	newPN := types.NewJID("15550002222", types.DefaultUserServer)
	newLID := types.NewJID("100000000000022", types.HiddenUserServer)
	other := types.NewJID("15550003333", types.DefaultUserServer)

	t.Run("member number change updates cache and extracts mappings", func(t *testing.T) {
		cli := &Client{
			Log: waLog.Noop,
			groupCache: map[types.JID]*groupMetaCache{
				groupJID: {
					Members: []types.JID{oldPN, other},
					Admins:  []types.JID{other},
				},
			},
		}
		notif := &waBinary.Node{
			Tag: "notification",
			Attrs: waBinary.Attrs{
				"from":        groupJID,
				"participant": oldPN,
				"t":           "1700001000",
			},
			Content: []waBinary.Node{{
				Tag: "modify",
				Attrs: waBinary.Attrs{
					"prev_v_id": "v1",
					"v_id":      "v2",
				},
				Content: []waBinary.Node{{
					Tag: "participant",
					Attrs: waBinary.Attrs{
						"jid":      newPN,
						"lid":      newLID,
						"username": "newuser",
					},
				}},
			}},
		}

		rawEvt, lidPairs, _, usernames, err := cli.parseGroupNotificationWithUsernames(notif)
		if err != nil {
			t.Fatal(err)
		}
		evt, ok := rawEvt.(*events.GroupInfo)
		if !ok {
			t.Fatalf("expected *events.GroupInfo, got %T", rawEvt)
		}
		if len(evt.UnknownChanges) != 0 {
			t.Fatalf("unexpected UnknownChanges: %#v", evt.UnknownChanges)
		}
		if evt.Sender == nil || *evt.Sender != oldPN {
			t.Fatalf("unexpected Sender: %#v", evt.Sender)
		}
		if !slices.Equal(evt.Modify, []types.JID{newPN}) {
			t.Fatalf("Modify = %#v, want [%s]", evt.Modify, newPN)
		}
		if evt.PrevParticipantVersionID != "v1" || evt.ParticipantVersionID != "v2" {
			t.Fatalf("version IDs = (%q, %q), want (v1, v2)", evt.PrevParticipantVersionID, evt.ParticipantVersionID)
		}
		if len(lidPairs) != 1 || lidPairs[0].LID != newLID || lidPairs[0].PN != newPN {
			t.Fatalf("unexpected lidPairs: %#v", lidPairs)
		}
		if len(usernames) != 1 || usernames[0].JID != newLID || usernames[0].Username != "newuser" {
			t.Fatalf("unexpected usernames: %#v", usernames)
		}

		cached := cli.groupCache[groupJID]
		if !slices.Contains(cached.Members, newPN) || slices.Contains(cached.Members, oldPN) || !slices.Contains(cached.Members, other) || len(cached.Members) != 2 {
			t.Fatalf("unexpected cached Members: %#v", cached.Members)
		}
		if !slices.Equal(cached.Admins, []types.JID{other}) {
			t.Fatalf("unexpected cached Admins: %#v", cached.Admins)
		}
	})

	t.Run("admin number change preserves admin status", func(t *testing.T) {
		cli := &Client{
			Log: waLog.Noop,
			groupCache: map[types.JID]*groupMetaCache{
				groupJID: {
					Members: []types.JID{oldPN, other},
					Admins:  []types.JID{oldPN},
				},
			},
		}
		notif := &waBinary.Node{
			Tag: "notification",
			Attrs: waBinary.Attrs{
				"from":        groupJID,
				"participant": oldPN,
				"t":           "1700001001",
			},
			Content: []waBinary.Node{{
				Tag: "modify",
				Content: []waBinary.Node{{
					Tag:   "participant",
					Attrs: waBinary.Attrs{"jid": newPN},
				}},
			}},
		}
		if _, _, _, _, err := cli.parseGroupNotificationWithUsernames(notif); err != nil {
			t.Fatal(err)
		}
		cached := cli.groupCache[groupJID]
		if !slices.Contains(cached.Members, newPN) || slices.Contains(cached.Members, oldPN) || len(cached.Members) != 2 {
			t.Fatalf("unexpected cached Members: %#v", cached.Members)
		}
		if !slices.Equal(cached.Admins, []types.JID{newPN}) {
			t.Fatalf("unexpected cached Admins: %#v", cached.Admins)
		}
	})

	t.Run("malformed modify leaves cache intact", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			notif *waBinary.Node
		}{
			{
				name: "empty modify",
				notif: &waBinary.Node{
					Tag:     "notification",
					Attrs:   waBinary.Attrs{"from": groupJID, "participant": oldPN, "t": "1700001002"},
					Content: []waBinary.Node{{Tag: "modify"}},
				},
			},
			{
				name: "missing sender",
				notif: &waBinary.Node{
					Tag:   "notification",
					Attrs: waBinary.Attrs{"from": groupJID, "t": "1700001002"},
					Content: []waBinary.Node{{
						Tag:     "modify",
						Content: []waBinary.Node{{Tag: "participant", Attrs: waBinary.Attrs{"jid": newPN}}},
					}},
				},
			},
			{
				name: "multiple participants",
				notif: &waBinary.Node{
					Tag:   "notification",
					Attrs: waBinary.Attrs{"from": groupJID, "participant": oldPN, "t": "1700001002"},
					Content: []waBinary.Node{{
						Tag: "modify",
						Content: []waBinary.Node{
							{Tag: "participant", Attrs: waBinary.Attrs{"jid": newPN}},
							{Tag: "participant", Attrs: waBinary.Attrs{"jid": other}},
						},
					}},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cli := &Client{
					Log: waLog.Noop,
					groupCache: map[types.JID]*groupMetaCache{
						groupJID: {
							Members: []types.JID{oldPN, other},
							Admins:  []types.JID{oldPN},
						},
					},
				}
				if _, _, _, _, err := cli.parseGroupNotificationWithUsernames(tc.notif); err != nil {
					t.Fatal(err)
				}
				cached := cli.groupCache[groupJID]
				if !slices.Equal(cached.Members, []types.JID{oldPN, other}) || !slices.Equal(cached.Admins, []types.JID{oldPN}) {
					t.Fatalf("cache modified unexpectedly: members=%#v admins=%#v", cached.Members, cached.Admins)
				}
			})
		}
	})
}
