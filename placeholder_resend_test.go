// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"testing"
	"time"

	"github.com/polymorfa/libsignal-protocol-go/ecc"
	"github.com/polymorfa/libsignal-protocol-go/keys/prekey"
	"github.com/polymorfa/libsignal-protocol-go/session"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waAdv"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func newPlaceholderTestClient(t *testing.T) (*Client, *sentNodes) {
	t.Helper()
	ctx := context.Background()
	ownDevice := types.JID{User: "15550001111", Device: 2, Server: types.DefaultUserServer}
	primary := types.JID{User: "15550001111", Device: 0, Server: types.DefaultUserServer}
	primaryLID := types.JID{User: "100000001111", Device: 0, Server: types.HiddenUserServer}

	companionDev, _ := newSignalTestDevice(ownDevice, &lidStub{pn: primary, lid: primaryLID})
	companionDev.Account = &waAdv.ADVSignedDeviceIdentity{Details: []byte{1}}
	primaryDev, _ := newSignalTestDevice(primary, &store.NoopStore{})
	cli := NewClient(companionDev, waLog.Noop)
	cli.SynchronousAck = true

	// Establish a Signal session from companion to primary device 0 so
	// SendPeerMessage can encrypt and emit a real <message category="peer"> stanza.
	signedPreKey := primaryDev.SignedPreKey
	preKeyBundle := prekey.NewBundle(
		primaryDev.RegistrationID,
		uint32(primaryLID.Device),
		nil,
		signedPreKey.KeyID,
		nil,
		ecc.NewDjbECPublicKey(*signedPreKey.Pub),
		*signedPreKey.Signature,
		primaryDev.GetIdentityKeyPair().PublicKey(),
	)
	builder := session.NewBuilderFromSignal(companionDev, primaryLID.SignalAddress(), store.SignalProtobufSerializer)
	if err := builder.ProcessBundle(ctx, preKeyBundle); err != nil {
		t.Fatalf("build companion->primary session: %v", err)
	}

	sent := &sentNodes{}
	cli.testSendHook = func(raw []byte) error {
		if err := sent.hook(raw); err != nil {
			return err
		}
		sent.mu.Lock()
		node := sent.nodes[len(sent.nodes)-1]
		sent.mu.Unlock()
		if node.Tag == "message" {
			id := node.AttrGetter().OptionalString("id")
			ack := &waBinary.Node{
				Tag: "ack",
				Attrs: waBinary.Attrs{
					"class": "message",
					"id":    id,
					"t":     "1700000000",
				},
			}
			cli.receiveResponse(ctx, ack)
		}
		return nil
	}
	return cli, sent
}

func countSentTag(sent *sentNodes, tag string) int {
	sent.mu.Lock()
	defer sent.mu.Unlock()
	n := 0
	for _, node := range sent.nodes {
		if node.Tag == tag {
			n++
		}
	}
	return n
}

func countPeerMessages(sent *sentNodes) int {
	sent.mu.Lock()
	defer sent.mu.Unlock()
	n := 0
	for _, node := range sent.nodes {
		if node.Tag == "message" && node.AttrGetter().OptionalString("category") == "peer" {
			n++
		}
	}
	return n
}

func TestUnavailablePlaceholderResendFiltering(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	sender := types.NewJID("15551234567", types.DefaultUserServer)

	cases := []struct {
		name            string
		unavailableAttr waBinary.Attrs
		extraChildren   []waBinary.Node
		category        string
		timestamp       time.Time
		serverOffset    time.Duration
		wantPeerReq     bool
		wantType        events.UnavailableType
		wantHosted      bool
	}{
		{
			name:        "eligible_plain",
			timestamp:   now.Add(-time.Hour),
			wantPeerReq: true,
			wantType:    events.UnavailableTypeUnknown,
		},
		{
			name:        "eligible_within_14_days",
			timestamp:   now.Add(-13 * 24 * time.Hour),
			wantPeerReq: true,
			wantType:    events.UnavailableTypeUnknown,
		},
		{
			name:            "skip_hosted",
			unavailableAttr: waBinary.Attrs{"hosted": "true"},
			timestamp:       now.Add(-time.Hour),
			wantPeerReq:     false,
			wantType:        events.UnavailableTypeUnknown,
			wantHosted:      true,
		},
		{
			name:            "skip_view_once",
			unavailableAttr: waBinary.Attrs{"type": "view_once"},
			timestamp:       now.Add(-time.Hour),
			wantPeerReq:     false,
			wantType:        events.UnavailableTypeViewOnce,
		},
		{
			name:            "skip_sender_drop",
			unavailableAttr: waBinary.Attrs{"type": "sender_drop"},
			timestamp:       now.Add(-time.Hour),
			wantPeerReq:     false,
			wantType:        events.UnavailableTypeSenderDrop,
		},
		{
			name:          "skip_bot_child",
			extraChildren: []waBinary.Node{{Tag: "bot"}},
			timestamp:     now.Add(-time.Hour),
			wantPeerReq:   false,
			wantType:      events.UnavailableTypeUnknown,
		},
		{
			name:        "skip_peer_category",
			category:    "peer",
			timestamp:   now.Add(-time.Hour),
			wantPeerReq: false,
			wantType:    events.UnavailableTypeUnknown,
		},
		{
			name:        "skip_older_than_14_days",
			timestamp:   now.Add(-15 * 24 * time.Hour),
			wantPeerReq: false,
			wantType:    events.UnavailableTypeUnknown,
		},
		{
			name:         "skip_older_with_server_offset",
			timestamp:    now.Add(-13 * 24 * time.Hour),
			serverOffset: 2 * 24 * time.Hour,
			wantPeerReq:  false,
			wantType:     events.UnavailableTypeUnknown,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cli, sent := newPlaceholderTestClient(t)
			cli.serverTimeOffset.Store(int64(tc.serverOffset))

			var got []*events.UndecryptableMessage
			cli.AddEventHandler(func(evt any) {
				if e, ok := evt.(*events.UndecryptableMessage); ok {
					got = append(got, e)
				}
			})

			children := append([]waBinary.Node{{Tag: "unavailable", Attrs: tc.unavailableAttr}}, tc.extraChildren...)
			attrs := waBinary.Attrs{
				"id":   "UNAVAIL-" + tc.name,
				"from": sender,
				"t":    tc.timestamp.Unix(),
				"type": "text",
			}
			if tc.category != "" {
				attrs["category"] = tc.category
			}
			node := &waBinary.Node{
				Tag:     "message",
				Attrs:   attrs,
				Content: children,
			}
			info := &types.MessageInfo{
				MessageSource: types.MessageSource{Chat: sender, Sender: sender},
				ID:            "UNAVAIL-" + tc.name,
				Timestamp:     tc.timestamp,
				Category:      tc.category,
			}

			cli.decryptMessages(context.Background(), info, node)

			if len(got) != 1 || !got[0].IsUnavailable {
				t.Fatalf("UndecryptableMessage events = %+v, want 1 unavailable event", got)
			}
			if got[0].UnavailableType != tc.wantType {
				t.Fatalf("UnavailableType = %q, want %q", got[0].UnavailableType, tc.wantType)
			}
			if got[0].IsHostedUnavailable != tc.wantHosted {
				t.Fatalf("IsHostedUnavailable = %v, want %v", got[0].IsHostedUnavailable, tc.wantHosted)
			}
			if acks := countSentTag(sent, "ack"); acks != 1 {
				t.Fatalf("sent acks = %d, want 1", acks)
			}
			wantPeer := 0
			if tc.wantPeerReq {
				wantPeer = 1
			}
			if peerReqs := countPeerMessages(sent); peerReqs != wantPeer {
				t.Fatalf("peer placeholder resend requests = %d, want %d (tags: %v)", peerReqs, wantPeer, sent.tags())
			}
		})
	}
}

func TestRetryPlaceholderResendFiltering(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	sender := types.NewJID("15551234567", types.DefaultUserServer)

	cases := []struct {
		name         string
		encAttrs     waBinary.Attrs
		extraChild   *waBinary.Node
		category     string
		timestamp    time.Time
		serverOffset time.Duration
		wantPeerReq  bool
	}{
		{
			name:        "eligible_fresh_retry",
			encAttrs:    waBinary.Attrs{"type": "msg", "v": "2"},
			timestamp:   now.Add(-time.Hour),
			wantPeerReq: true,
		},
		{
			name:        "skip_older_than_14_days",
			encAttrs:    waBinary.Attrs{"type": "msg", "v": "2"},
			timestamp:   now.Add(-15 * 24 * time.Hour),
			wantPeerReq: false,
		},
		{
			name:         "skip_older_with_server_offset",
			encAttrs:     waBinary.Attrs{"type": "msg", "v": "2"},
			timestamp:    now.Add(-13 * 24 * time.Hour),
			serverOffset: 2 * 24 * time.Hour,
			wantPeerReq:  false,
		},
		{
			name:        "skip_peer_category",
			encAttrs:    waBinary.Attrs{"type": "msg", "v": "2"},
			category:    "peer",
			timestamp:   now.Add(-time.Hour),
			wantPeerReq: false,
		},
		{
			name:        "skip_decrypt_fail_hide_on_enc",
			encAttrs:    waBinary.Attrs{"type": "msg", "v": "2", "decrypt-fail": "hide"},
			timestamp:   now.Add(-time.Hour),
			wantPeerReq: false,
		},
		{
			name:        "skip_decrypt_fail_hide_on_meta",
			encAttrs:    waBinary.Attrs{"type": "msg", "v": "2"},
			extraChild:  &waBinary.Node{Tag: "meta", Attrs: waBinary.Attrs{"decrypt-fail": "hide"}},
			timestamp:   now.Add(-time.Hour),
			wantPeerReq: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cli, sent := newPlaceholderTestClient(t)
			cli.serverTimeOffset.Store(int64(tc.serverOffset))

			children := []waBinary.Node{{Tag: "enc", Attrs: tc.encAttrs}}
			if tc.extraChild != nil {
				children = append(children, *tc.extraChild)
			}
			attrs := waBinary.Attrs{
				"id":   "RETRY-" + tc.name,
				"from": sender,
				"t":    tc.timestamp.Unix(),
				"type": "text",
			}
			if tc.category != "" {
				attrs["category"] = tc.category
			}
			node := &waBinary.Node{
				Tag:     "message",
				Attrs:   attrs,
				Content: children,
			}
			info := &types.MessageInfo{
				MessageSource: types.MessageSource{Chat: sender, Sender: sender},
				ID:            "RETRY-" + tc.name,
				Timestamp:     tc.timestamp,
				Category:      tc.category,
			}

			cli.sendRetryReceipt(context.Background(), node, info, false)

			if receipts := countSentTag(sent, "receipt"); receipts != 1 {
				t.Fatalf("sent retry receipts = %d, want 1", receipts)
			}
			wantPeer := 0
			if tc.wantPeerReq {
				wantPeer = 1
			}
			if peerReqs := countPeerMessages(sent); peerReqs != wantPeer {
				t.Fatalf("peer placeholder resend requests = %d, want %d (tags: %v)", peerReqs, wantPeer, sent.tags())
			}
		})
	}
}
