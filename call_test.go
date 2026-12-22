// Copyright (c) 2026 Rajeh Taher
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"testing"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

func decodeSentAck(t *testing.T, relay *fakeShadowRelay) *waBinary.Node {
	t.Helper()
	relay.mu.Lock()
	defer relay.mu.Unlock()
	if len(relay.sentNodes) != 1 {
		t.Fatalf("sentNodes count = %d, want 1", len(relay.sentNodes))
	}
	unpacked, err := waBinary.Unpack(relay.sentNodes[0])
	if err != nil {
		t.Fatalf("waBinary.Unpack(ack) error = %v", err)
	}
	node, err := waBinary.Unmarshal(unpacked)
	if err != nil {
		t.Fatalf("waBinary.Unmarshal(ack) error = %v", err)
	}
	return node
}

func TestHandleCallEventTransfer(t *testing.T) {
	relay := &fakeShadowRelay{}
	cli := newTestShadow(t, relay)
	cli.SynchronousAck = true

	from := types.JID{User: "100000000000001", Device: 1, Server: types.HiddenUserServer}
	creator := types.JID{User: "100000000000001", Device: 1, Server: types.HiddenUserServer}
	callerPN := types.JID{User: "15550000002", Server: types.DefaultUserServer}
	groupJID := types.JID{User: "120363000000000000", Server: types.GroupServer}

	var got []any
	cli.AddEventHandler(func(evt any) {
		got = append(got, evt)
	})

	encChild := waBinary.Node{
		Tag:     "enc",
		Attrs:   waBinary.Attrs{"v": "2", "type": "pkmsg", "count": "0"},
		Content: []byte{0x01, 0x02, 0x03},
	}
	node := &waBinary.Node{
		Tag: "call",
		Attrs: waBinary.Attrs{
			"from":     from,
			"id":       "stanza-transfer-1",
			"t":        "1700000100",
			"platform": "android",
			"version":  "2.26.1.1",
		},
		Content: []waBinary.Node{{
			Tag: "transfer",
			Attrs: waBinary.Attrs{
				"call-id":      "call-transfer-1",
				"call-creator": creator,
				"caller_pn":    callerPN,
				"group-jid":    groupJID,
			},
			Content: []waBinary.Node{encChild},
		}},
	}

	cli.handleCallEvent(context.Background(), node)

	if len(got) != 1 {
		t.Fatalf("dispatched %d events, want 1", len(got))
	}
	transfer, ok := got[0].(*events.CallTransfer)
	if !ok {
		t.Fatalf("event type = %T, want *events.CallTransfer", got[0])
	}
	if transfer.From != from {
		t.Errorf("From = %v, want %v", transfer.From, from)
	}
	if !transfer.Timestamp.Equal(time.Unix(1700000100, 0)) {
		t.Errorf("Timestamp = %v, want %v", transfer.Timestamp, time.Unix(1700000100, 0))
	}
	if transfer.CallCreator != creator {
		t.Errorf("CallCreator = %v, want %v", transfer.CallCreator, creator)
	}
	if transfer.CallCreatorAlt != callerPN {
		t.Errorf("CallCreatorAlt = %v, want %v", transfer.CallCreatorAlt, callerPN)
	}
	if transfer.CallID != "call-transfer-1" {
		t.Errorf("CallID = %q, want %q", transfer.CallID, "call-transfer-1")
	}
	if transfer.GroupJID != groupJID {
		t.Errorf("GroupJID = %v, want %v", transfer.GroupJID, groupJID)
	}
	if transfer.RemotePlatform != "android" {
		t.Errorf("RemotePlatform = %q, want %q", transfer.RemotePlatform, "android")
	}
	if transfer.RemoteVersion != "2.26.1.1" {
		t.Errorf("RemoteVersion = %q, want %q", transfer.RemoteVersion, "2.26.1.1")
	}
	if transfer.Data == nil || transfer.Data.Tag != "transfer" {
		t.Fatalf("Data = %v, want <transfer> node", transfer.Data)
	}
	if _, hasEnc := transfer.Data.GetOptionalChildByTag("enc"); !hasEnc {
		t.Error("expected <enc> child to be preserved on CallTransfer.Data")
	}

	ack := decodeSentAck(t, relay)
	if ack.Tag != "ack" {
		t.Fatalf("ack.Tag = %q, want %q", ack.Tag, "ack")
	}
	aag := ack.AttrGetter()
	if gotClass := aag.OptionalString("class"); gotClass != "call" {
		t.Errorf("ack class = %q, want %q", gotClass, "call")
	}
	if gotID := aag.OptionalString("id"); gotID != "stanza-transfer-1" {
		t.Errorf("ack id = %q, want %q", gotID, "stanza-transfer-1")
	}
	if gotTo := aag.OptionalJIDOrEmpty("to"); gotTo != from {
		t.Errorf("ack to = %v, want %v", gotTo, from)
	}
}

func TestHandleCallEventTransferMalformed(t *testing.T) {
	t.Run("missing optional attrs", func(t *testing.T) {
		cli := newTestShadow(t, &fakeShadowRelay{})
		cli.SynchronousAck = true

		var got []any
		cli.AddEventHandler(func(evt any) { got = append(got, evt) })

		cli.handleCallEvent(context.Background(), &waBinary.Node{
			Tag: "call",
			Attrs: waBinary.Attrs{
				"id":       "stanza-transfer-minimal",
				"platform": 42,
				"version":  99,
			},
			Content: []waBinary.Node{{
				Tag:   "transfer",
				Attrs: waBinary.Attrs{"call-id": 123},
			}},
		})

		if len(got) != 1 {
			t.Fatalf("dispatched %d events, want 1", len(got))
		}
		transfer, ok := got[0].(*events.CallTransfer)
		if !ok {
			t.Fatalf("event type = %T, want *events.CallTransfer", got[0])
		}
		if transfer.CallID != "" || transfer.RemotePlatform != "" || transfer.RemoteVersion != "" || !transfer.From.IsEmpty() {
			t.Errorf("expected zero-safe fields for malformed attrs, got %+v", transfer)
		}
	})

	t.Run("no children dispatches unknown", func(t *testing.T) {
		cli := newTestShadow(t, &fakeShadowRelay{})
		cli.SynchronousAck = true

		var got []any
		cli.AddEventHandler(func(evt any) { got = append(got, evt) })

		cli.handleCallEvent(context.Background(), &waBinary.Node{
			Tag:   "call",
			Attrs: waBinary.Attrs{"id": "stanza-empty"},
		})

		if len(got) != 1 {
			t.Fatalf("dispatched %d events, want 1", len(got))
		}
		if _, ok := got[0].(*events.UnknownCallEvent); !ok {
			t.Fatalf("event type = %T, want *events.UnknownCallEvent", got[0])
		}
	})

	t.Run("multiple children dispatches unknown", func(t *testing.T) {
		cli := newTestShadow(t, &fakeShadowRelay{})
		cli.SynchronousAck = true

		var got []any
		cli.AddEventHandler(func(evt any) { got = append(got, evt) })

		cli.handleCallEvent(context.Background(), &waBinary.Node{
			Tag:   "call",
			Attrs: waBinary.Attrs{"id": "stanza-multi"},
			Content: []waBinary.Node{
				{Tag: "transfer"},
				{Tag: "offer"},
			},
		})

		if len(got) != 1 {
			t.Fatalf("dispatched %d events, want 1", len(got))
		}
		if _, ok := got[0].(*events.UnknownCallEvent); !ok {
			t.Fatalf("event type = %T, want *events.UnknownCallEvent", got[0])
		}
	})
}
