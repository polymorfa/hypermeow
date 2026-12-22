// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"testing"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

func TestCallNackSurfaced(t *testing.T) {
	groupJID := types.JID{User: "120363000000000000", Server: types.GroupServer}

	t.Run("412 membership mismatch through handleDecodedNode and handleNode", func(t *testing.T) {
		relay := &fakeShadowRelay{}
		cli := newTestShadow(t, relay)

		var got []any
		cli.AddEventHandler(func(evt any) { got = append(got, evt) })

		nackNode := &waBinary.Node{
			Tag: "ack",
			Attrs: waBinary.Attrs{
				"id":    "call-offer-1",
				"class": "call",
				"from":  groupJID,
				"type":  "offer",
				"error": "412",
				"t":     "1700000300",
			},
			Content: []waBinary.Node{{
				Tag:   "error",
				Attrs: waBinary.Attrs{"code": "412"},
			}},
		}

		queue := make(chan *waBinary.Node, 4)
		cli.handleDecodedNode(context.Background(), nackNode, queue)
		if len(queue) != 1 {
			t.Fatalf("queue len = %d, want 1", len(queue))
		}
		cli.handleNode(context.Background(), <-queue)

		if len(got) != 1 {
			t.Fatalf("dispatched %d events, want 1", len(got))
		}
		nack, ok := got[0].(*events.CallNack)
		if !ok {
			t.Fatalf("event type = %T, want *events.CallNack", got[0])
		}
		if nack.ID != "call-offer-1" {
			t.Errorf("ID = %q, want %q", nack.ID, "call-offer-1")
		}
		if nack.From != groupJID {
			t.Errorf("From = %v, want %v", nack.From, groupJID)
		}
		if nack.Type != "offer" {
			t.Errorf("Type = %q, want %q", nack.Type, "offer")
		}
		if nack.Code != types.CallNackLinkedGroupCallMembershipMismatch {
			t.Errorf("Code = %d, want %d", nack.Code, types.CallNackLinkedGroupCallMembershipMismatch)
		}
		if !nack.Timestamp.Equal(time.Unix(1700000300, 0)) {
			t.Errorf("Timestamp = %v, want %v", nack.Timestamp, time.Unix(1700000300, 0))
		}
		if nack.Data != nackNode {
			t.Error("expected CallNack.Data to retain original <ack> node")
		}
		if relay.sentCount() != 0 {
			t.Errorf("sentCount = %d, want 0 (must not ack an ack)", relay.sentCount())
		}
	})

	t.Run("412 membership mismatch through shadow InjectNode", func(t *testing.T) {
		relay := &fakeShadowRelay{}
		shadow := newTestShadow(t, relay)

		var got *events.CallNack
		shadow.AddEventHandler(func(evt any) {
			if n, ok := evt.(*events.CallNack); ok {
				got = n
			}
		})

		nackNode := &waBinary.Node{
			Tag: "ack",
			Attrs: waBinary.Attrs{
				"id":    "call-offer-shadow",
				"class": "call",
				"from":  groupJID,
				"type":  "offer",
				"error": "412",
			},
		}
		if err := shadow.InjectNode(context.Background(), nackNode); err != nil {
			t.Fatalf("InjectNode error = %v", err)
		}
		if got == nil {
			t.Fatal("expected CallNack event from InjectNode")
		}
		if got.Code != types.CallNackLinkedGroupCallMembershipMismatch {
			t.Errorf("Code = %d, want %d", got.Code, types.CallNackLinkedGroupCallMembershipMismatch)
		}
		if relay.sentCount() != 0 {
			t.Errorf("sentCount = %d, want 0", relay.sentCount())
		}
	})

	t.Run("waitResponse consumes matching call ack without emitting event", func(t *testing.T) {
		cli := newTestShadow(t, &fakeShadowRelay{})

		var got []any
		cli.AddEventHandler(func(evt any) { got = append(got, evt) })

		waiter := cli.waitResponse("call-offer-awaited")
		nackNode := &waBinary.Node{
			Tag: "ack",
			Attrs: waBinary.Attrs{
				"id":    "call-offer-awaited",
				"class": "call",
				"from":  groupJID,
				"type":  "offer",
				"error": "412",
			},
		}

		queue := make(chan *waBinary.Node, 4)
		cli.handleDecodedNode(context.Background(), nackNode, queue)

		if len(queue) != 0 {
			t.Fatalf("queue len = %d, want 0 when response waiter matches", len(queue))
		}
		select {
		case resp := <-waiter:
			if resp != nackNode {
				t.Fatalf("waiter received %v, want original nackNode", resp)
			}
		default:
			t.Fatal("expected response waiter to receive call nack node")
		}
		if len(got) != 0 {
			t.Fatalf("dispatched %d events, want 0", len(got))
		}
	})

	t.Run("other and unknown call nack codes", func(t *testing.T) {
		for _, tc := range []struct {
			raw  string
			want types.CallNackCode
		}{
			{raw: "411", want: types.CallNackDuplicateLinkedGroupCall},
			{raw: "427", want: types.CallNackGroupCallNotEnabled},
			{raw: "473", want: types.CallNackUnavailable},
			{raw: "503", want: types.CallNackCode(503)},
		} {
			evt, ok := parseCallNack(&waBinary.Node{
				Tag: "ack",
				Attrs: waBinary.Attrs{
					"id":    "id-" + tc.raw,
					"class": "call",
					"error": tc.raw,
				},
			})
			if !ok {
				t.Fatalf("parseCallNack(%s) = false, want true", tc.raw)
			}
			if evt.Code != tc.want {
				t.Errorf("Code = %d, want %d", evt.Code, tc.want)
			}
		}
	})

	t.Run("non-nack and malformed acks are ignored", func(t *testing.T) {
		cli := newTestShadow(t, &fakeShadowRelay{})
		var got []any
		cli.AddEventHandler(func(evt any) { got = append(got, evt) })

		cases := []*waBinary.Node{
			nil,
			{Tag: "ack", Attrs: waBinary.Attrs{"id": "1", "class": "call", "type": "offer"}},
			{Tag: "ack", Attrs: waBinary.Attrs{"id": "2", "class": "call", "error": "0"}},
			{Tag: "ack", Attrs: waBinary.Attrs{"id": "3", "class": "call", "error": "-1"}},
			{Tag: "ack", Attrs: waBinary.Attrs{"id": "4", "class": "call", "error": "not-a-number"}},
			{Tag: "ack", Attrs: waBinary.Attrs{"id": "5", "class": "call", "error": 412}},
			{Tag: "ack", Attrs: waBinary.Attrs{"id": "6", "class": "message", "error": "412"}},
			{Tag: "ack", Attrs: waBinary.Attrs{"id": "7", "class": "receipt", "error": "412"}},
		}

		queue := make(chan *waBinary.Node, len(cases))
		for _, node := range cases {
			if isCallNackNode(node) {
				t.Errorf("isCallNackNode(%v) = true, want false", node)
			}
			if node != nil {
				cli.handleDecodedNode(context.Background(), node, queue)
			}
		}
		if len(queue) != 0 {
			t.Errorf("queue len = %d, want 0 for ignored acks", len(queue))
		}
		if len(got) != 0 {
			t.Errorf("dispatched %d events, want 0", len(got))
		}
	})
}
