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

func TestHandleCallEventTerminateHintAndIsCallEnded(t *testing.T) {
	from := types.JID{User: "100000000000001", Server: types.HiddenUserServer}
	makeOffer := func(attrs waBinary.Attrs, children ...waBinary.Node) *waBinary.Node {
		merged := waBinary.Attrs{
			"call-id":      "call-ended-1",
			"call-creator": from,
		}
		for k, v := range attrs {
			merged[k] = v
		}
		return &waBinary.Node{
			Tag: "call",
			Attrs: waBinary.Attrs{
				"from": from,
				"id":   "stanza-ended-1",
				"t":    "1700000200",
			},
			Content: []waBinary.Node{{
				Tag:     "offer",
				Attrs:   merged,
				Content: children,
			}},
		}
	}

	t.Run("ended offer with terminate_hint and transaction id", func(t *testing.T) {
		cli := newTestShadow(t, &fakeShadowRelay{})
		cli.SynchronousAck = true
		var got *events.CallOffer
		cli.AddEventHandler(func(evt any) {
			if o, ok := evt.(*events.CallOffer); ok {
				got = o
			}
		})

		cli.handleCallEvent(context.Background(), makeOffer(
			waBinary.Attrs{"is_call_ended": "1", "terminate_reason": "ignored_when_hint_present"},
			waBinary.Node{
				Tag: "terminate_hint",
				Attrs: waBinary.Attrs{
					"terminate_reason":         "timeout",
					"terminate_transaction_id": "tx-42",
				},
			},
		))

		if got == nil {
			t.Fatal("expected CallOffer event")
		}
		if !got.IsCallEnded {
			t.Error("IsCallEnded = false, want true")
		}
		if got.TerminateReason != "timeout" {
			t.Errorf("TerminateReason = %q, want %q", got.TerminateReason, "timeout")
		}
		if got.TerminateTransactionID != "tx-42" {
			t.Errorf("TerminateTransactionID = %q, want tx-42", got.TerminateTransactionID)
		}
	})

	t.Run("ended offer with terminate_hint missing reason does not fall back to offer attr", func(t *testing.T) {
		cli := newTestShadow(t, &fakeShadowRelay{})
		cli.SynchronousAck = true
		var got *events.CallOffer
		cli.AddEventHandler(func(evt any) {
			if o, ok := evt.(*events.CallOffer); ok {
				got = o
			}
		})

		cli.handleCallEvent(context.Background(), makeOffer(
			waBinary.Attrs{"is_call_ended": "1", "terminate_reason": "offer_reason"},
			waBinary.Node{
				Tag:   "terminate_hint",
				Attrs: waBinary.Attrs{"terminate_transaction_id": "tx-43"},
			},
		))

		if got == nil {
			t.Fatal("expected CallOffer event")
		}
		if !got.IsCallEnded {
			t.Error("IsCallEnded = false, want true")
		}
		if got.TerminateReason != "" {
			t.Errorf("TerminateReason = %q, want empty", got.TerminateReason)
		}
		if got.TerminateTransactionID != "tx-43" {
			t.Errorf("TerminateTransactionID = %q, want tx-43", got.TerminateTransactionID)
		}
	})

	t.Run("ended offer with empty terminate_hint node", func(t *testing.T) {
		cli := newTestShadow(t, &fakeShadowRelay{})
		cli.SynchronousAck = true
		var got *events.CallOffer
		cli.AddEventHandler(func(evt any) {
			if o, ok := evt.(*events.CallOffer); ok {
				got = o
			}
		})

		cli.handleCallEvent(context.Background(), makeOffer(
			waBinary.Attrs{"is_call_ended": "1"},
			waBinary.Node{Tag: "terminate_hint"},
		))

		if got == nil {
			t.Fatal("expected CallOffer event")
		}
		if !got.IsCallEnded || got.TerminateReason != "" {
			t.Errorf("got IsCallEnded=%v TerminateReason=%q, want true and empty", got.IsCallEnded, got.TerminateReason)
		}
	})

	t.Run("ended offer without terminate_hint reads child terminate_reason", func(t *testing.T) {
		cli := newTestShadow(t, &fakeShadowRelay{})
		cli.SynchronousAck = true
		var got *events.CallOffer
		cli.AddEventHandler(func(evt any) {
			if o, ok := evt.(*events.CallOffer); ok {
				got = o
			}
		})

		cli.handleCallEvent(context.Background(), makeOffer(
			waBinary.Attrs{"is_call_ended": "1", "terminate_reason": "accepted_elsewhere"},
		))

		if got == nil {
			t.Fatal("expected CallOffer event")
		}
		if !got.IsCallEnded {
			t.Error("IsCallEnded = false, want true")
		}
		if got.TerminateReason != "accepted_elsewhere" {
			t.Errorf("TerminateReason = %q, want %q", got.TerminateReason, "accepted_elsewhere")
		}
		if got.TerminateTransactionID != "" {
			t.Errorf("TerminateTransactionID = %q, want empty", got.TerminateTransactionID)
		}
	})

	t.Run("non-1 is_call_ended ignores terminate_hint and terminate_reason", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			val  any
		}{
			{name: "absent", val: nil},
			{name: "zero", val: "0"},
			{name: "true_string", val: "true"},
			{name: "malformed_int", val: 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cli := newTestShadow(t, &fakeShadowRelay{})
				cli.SynchronousAck = true
				var got *events.CallOffer
				cli.AddEventHandler(func(evt any) {
					if o, ok := evt.(*events.CallOffer); ok {
						got = o
					}
				})

				attrs := waBinary.Attrs{"terminate_reason": "timeout"}
				if tc.val != nil {
					attrs["is_call_ended"] = tc.val
				}
				cli.handleCallEvent(context.Background(), makeOffer(
					attrs,
					waBinary.Node{
						Tag: "terminate_hint",
						Attrs: waBinary.Attrs{
							"terminate_reason":         "timeout",
							"terminate_transaction_id": "tx-1",
						},
					},
				))

				if got == nil {
					t.Fatal("expected CallOffer event")
				}
				if got.IsCallEnded || got.TerminateReason != "" || got.TerminateTransactionID != "" {
					t.Errorf("got IsCallEnded=%v TerminateReason=%q TerminateTransactionID=%q, want zero values", got.IsCallEnded, got.TerminateReason, got.TerminateTransactionID)
				}
			})
		}
	})

	t.Run("terminate stanza does not set IsCallEnded or its details", func(t *testing.T) {
		cli := newTestShadow(t, &fakeShadowRelay{})
		cli.SynchronousAck = true
		var got *events.CallTerminate
		cli.AddEventHandler(func(evt any) {
			if term, ok := evt.(*events.CallTerminate); ok {
				got = term
			}
		})

		cli.handleCallEvent(context.Background(), &waBinary.Node{
			Tag:   "call",
			Attrs: waBinary.Attrs{"from": from, "id": "stanza-term-1", "t": "1700000201"},
			Content: []waBinary.Node{{
				Tag: "terminate",
				Attrs: waBinary.Attrs{
					"call-id":       "call-ended-1",
					"call-creator":  from,
					"reason":        "group_call_ended",
					"is_call_ended": "1",
				},
				Content: []waBinary.Node{{
					Tag:   "terminate_hint",
					Attrs: waBinary.Attrs{"terminate_reason": "other", "terminate_transaction_id": "tx-9"},
				}},
			}},
		})

		if got == nil {
			t.Fatal("expected CallTerminate event")
		}
		if got.Reason != "group_call_ended" {
			t.Errorf("Reason = %q, want %q", got.Reason, "group_call_ended")
		}
		if got.IsCallEnded || got.TerminateReason != "" || got.TerminateTransactionID != "" {
			t.Errorf("got IsCallEnded=%v TerminateReason=%q TerminateTransactionID=%q, want zero values on terminate", got.IsCallEnded, got.TerminateReason, got.TerminateTransactionID)
		}
	})

	t.Run("ended transfer also populates IsCallEnded and TerminateReason", func(t *testing.T) {
		cli := newTestShadow(t, &fakeShadowRelay{})
		cli.SynchronousAck = true
		var got *events.CallTransfer
		cli.AddEventHandler(func(evt any) {
			if tr, ok := evt.(*events.CallTransfer); ok {
				got = tr
			}
		})

		cli.handleCallEvent(context.Background(), &waBinary.Node{
			Tag:   "call",
			Attrs: waBinary.Attrs{"from": from, "id": "stanza-tr-ended", "t": "1700000202"},
			Content: []waBinary.Node{{
				Tag: "transfer",
				Attrs: waBinary.Attrs{
					"call-id":       "call-tr-1",
					"call-creator":  from,
					"is_call_ended": "1",
				},
				Content: []waBinary.Node{{
					Tag:   "terminate_hint",
					Attrs: waBinary.Attrs{"terminate_reason": "device_switch"},
				}},
			}},
		})

		if got == nil {
			t.Fatal("expected CallTransfer event")
		}
		if !got.IsCallEnded || got.TerminateReason != "device_switch" {
			t.Errorf("unexpected transfer end metadata: %+v", got)
		}
	})
}
