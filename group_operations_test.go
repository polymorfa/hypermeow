// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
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
