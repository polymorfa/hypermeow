// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"reflect"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
)

func groupTestClient(t *testing.T, respond iqResponder) *Client {
	t.Helper()
	device, _ := newSignalTestDevice(types.NewJID("1", types.DefaultUserServer), nil)
	cli := NewClient(device, nil)
	cli.SynchronousAck = true
	installIQResponder(t, cli, respond)
	return cli
}

func checkGroupIQ(t *testing.T, node *waBinary.Node, kind string, to types.JID, want waBinary.Node) {
	t.Helper()
	if node.Tag != "iq" || node.Attrs["type"] != kind || node.Attrs["xmlns"] != "w:g2" || node.Attrs["to"] != to || !reflect.DeepEqual(node.GetChildren(), []waBinary.Node{want}) {
		t.Errorf("unexpected group IQ %s, want %s to %s with %#v", node, kind, to, want)
	}
}

func TestGroupJoinResults(t *testing.T) {
	ctx := context.Background()
	parent, group := types.NewJID("111", types.GroupServer), types.NewJID("222", types.GroupServer)
	admin := types.NewJID("3", types.HiddenUserServer)
	for _, outcome := range []GroupJoinOutcome{GroupJoined, GroupJoinPending} {
		for _, route := range []string{"link", "invite", "sub_group", "default_sub_group"} {
			t.Run(route+"/"+string(outcome), func(t *testing.T) {
				cli := groupTestClient(t, func(n *waBinary.Node) *waBinary.Node {
					switch route {
					case "link":
						checkGroupIQ(t, n, "set", types.GroupServerJID, waBinary.Node{Tag: "invite", Attrs: waBinary.Attrs{"code": "token"}})
						tag := "group"
						if outcome == GroupJoinPending {
							tag = "membership_approval_request"
						}
						return iqResult(n, waBinary.Node{Tag: tag, Attrs: waBinary.Attrs{"jid": group}})
					case "invite":
						checkGroupIQ(t, n, "set", group, waBinary.Node{Tag: "accept", Attrs: waBinary.Attrs{"code": "token", "admin": admin, "expiration": "1234"}})
					default:
						checkGroupIQ(t, n, "set", parent, waBinary.Node{Tag: "join_linked_group", Attrs: waBinary.Attrs{"jid": group, "type": route}})
					}
					if outcome == GroupJoinPending {
						return iqResult(n, waBinary.Node{Tag: "membership_approval_request"})
					}
					return iqResult(n)
				})
				var got GroupJoinResult
				var err error
				switch route {
				case "link":
					got, err = cli.JoinGroupWithLinkResult(ctx, InviteLinkPrefix+"token")
					if jid, e := cli.JoinGroupWithLink(ctx, "token"); jid != group || e != nil {
						t.Fatalf("legacy link: %v %v", jid, e)
					}
				case "invite":
					got, err = cli.JoinGroupWithInviteResult(ctx, group, admin, "token", 1234)
					if e := cli.JoinGroupWithInvite(ctx, group, admin, "token", 1234); e != nil {
						t.Fatal(e)
					}
				default:
					got, err = cli.JoinSubGroup(ctx, parent, group, route == "default_sub_group")
				}
				if err != nil || got != (GroupJoinResult{group, outcome}) {
					t.Fatalf("got %+v %v", got, err)
				}
			})
		}
	}
}

func TestGroupJoinMalformed(t *testing.T) {
	group := types.NewJID("222", types.GroupServer)
	for _, content := range []any{nil, []byte("bad"), []waBinary.Node{{Tag: "other"}}, []waBinary.Node{{Tag: "group"}}, []waBinary.Node{{Tag: "membership_approval_request", Attrs: waBinary.Attrs{"jid": "wrong"}}}, []waBinary.Node{{Tag: "group", Attrs: waBinary.Attrs{"jid": types.ServerJID}}}, []waBinary.Node{{Tag: "group", Attrs: waBinary.Attrs{"jid": group}}, {Tag: "membership_approval_request"}}} {
		if got, err := parseGroupJoin(&waBinary.Node{Content: content}, types.EmptyJID); err == nil || got != (GroupJoinResult{}) {
			t.Errorf("accepted %#v", content)
		}
	}
	cli := groupTestClient(t, iqError)
	if _, err := cli.JoinGroupWithLinkResult(context.Background(), "bad"); !errors.Is(err, ErrInviteLinkInvalid) {
		t.Fatal(err)
	}
	if _, err := cli.JoinSubGroup(context.Background(), group, group, false); err == nil {
		t.Fatal("accepted same parent and child")
	}
}
