// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/polymorfa/libsignal-protocol-go/protocol"
	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

// Use local Signal sessions for both sides of the send and capture the binary
// relay stanza before returning a synthetic server acknowledgment.
type interactiveRelay struct {
	cli   *Client
	chat  types.JID
	peers map[types.JID]*signalTestPeer
	last  *waBinary.Node
}

func newInteractiveRelay(t *testing.T, allDevices, bot bool) *interactiveRelay {
	t.Helper()
	device, _ := newSignalTestDevice(types.JID{User: "15550000000", Device: 7, Server: types.DefaultUserServer}, &store.NoopStore{})
	device.LID = types.JID{User: "100000000000000", Device: 7, Server: types.HiddenUserServer}
	cli := NewClient(device, waLog.Noop)
	cli.SendReportingTokens = false
	cli.SynchronousAck = true
	cli.lastTCTokenDBPrune = time.Now()
	chat := types.NewJID("200000000000000", types.HiddenUserServer)
	cli.setTCTokenSenderTS(chat, time.Now())
	r := &interactiveRelay{cli: cli, chat: chat, peers: make(map[types.JID]*signalTestPeer)}
	own := device.LID.ToNonAD()
	cli.userDevicesCache = map[types.JID]deviceCache{
		own:  {devices: []types.JID{device.LID}},
		chat: {devices: []types.JID{chat}},
	}
	devices := []types.JID{chat}
	if allDevices {
		other, linked := own, chat
		other.Device, linked.Device = 2, 3
		devices = append(devices, linked, own, other)
		cli.userDevicesCache[own] = deviceCache{devices: []types.JID{device.LID, own, other}}
		cli.userDevicesCache[chat] = deviceCache{devices: []types.JID{chat, linked}}
	}
	if bot {
		devices = append(devices, types.NewMetaAIJID)
	}
	for _, jid := range devices {
		peer := newSignalTestPeer(t, device, jid)
		r.peers[jid] = peer
		_, payload := peer.encrypt(t, "setup")
		_, _, err := cli.decryptDM(t.Context(), &waBinary.Node{Attrs: waBinary.Attrs{"v": "2"}, Content: payload}, jid, true, time.Now())
		if err != nil {
			t.Fatal(err)
		}
	}
	cli.testSendHook = func(payload []byte) error {
		var sent sentNodes
		if err := sent.hook(payload); err != nil {
			return err
		}
		node := sent.nodes[0]
		if node.Tag == "message" {
			r.last = node
			cli.receiveResponse(t.Context(), &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"id": node.Attrs["id"], "t": "1700000000"}})
		}
		return nil
	}
	return r
}

func (r *interactiveRelay) send(t *testing.T, msg *waE2E.Message, extra SendRequestExtra) *waBinary.Node {
	t.Helper()
	extra.Timeout = time.Second
	r.last = nil
	if _, err := r.cli.SendMessage(t.Context(), r.chat, msg, extra); err != nil {
		t.Fatal(err)
	}
	if r.last == nil {
		t.Fatal("missing message stanza")
	}
	return r.last
}

func (r *interactiveRelay) decrypt(t *testing.T, jid types.JID, enc waBinary.Node) *waE2E.Message {
	t.Helper()
	if r.peers[jid] == nil || enc.Attrs["type"] != "msg" {
		t.Fatalf("unexpected encryption for %s: %v", jid, enc.Attrs)
	}
	ciphertext, err := protocol.NewSignalMessageFromBytes(enc.Content.([]byte), pbSerializer.SignalMessage)
	if err != nil {
		t.Fatal(err)
	}
	padded, err := r.peers[jid].cipher.Decrypt(t.Context(), ciphertext)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := unpadMessage(padded, 2)
	if err != nil {
		t.Fatal(err)
	}
	var result waE2E.Message
	if err = proto.Unmarshal(raw, &result); err != nil {
		t.Fatal(err)
	}
	return &result
}

func copyCodeFixture(t *testing.T) *waE2E.Message {
	t.Helper()
	msg, err := BuildBusinessNativeFlowButtonsMessage(BusinessNativeFlowButtonsMessageParams{
		Body: "Code", Footer: "Footer", ContextInfo: &waE2E.ContextInfo{StanzaID: new("quoted")},
		Buttons: []BusinessNativeFlowButton{{Name: "cta_copy", ParamsJSON: `{"display_text":"Copy","copy_code":"123"}`}},
	})
	if err != nil {
		t.Fatal(err)
	}
	msg.MessageContextInfo = &waE2E.MessageContextInfo{MessageSecret: bytes.Repeat([]byte{5}, 32)}
	return msg
}

func checkNativeBiz(t *testing.T, node *waBinary.Node, name string) {
	t.Helper()
	want := waBinary.Node{Tag: "biz", Content: []waBinary.Node{{
		Tag: "interactive", Attrs: waBinary.Attrs{"type": "native_flow", "v": "1"},
		Content: []waBinary.Node{{Tag: "native_flow", Attrs: waBinary.Attrs{"name": name, "v": "9"}}},
	}}}
	biz := node.GetChildByTag("biz")
	if len(biz.Attrs) != 0 || !reflect.DeepEqual(biz.Content, want.Content) {
		t.Fatalf("unexpected business envelope: %v", biz)
	}
}

func TestCopyCodeFanoutAndRetry(t *testing.T) {
	for _, tc := range []struct {
		mode                  CTACopyMode
		media, business       bool
		primary, linked, flow string
	}{
		{CTACopyModeAuto, false, false, "buttons", "interactive", "mixed"},
		{"auto", true, false, "wrapped", "interactive", "mixed"},
		{CTACopyModeButtons, false, false, "buttons", "buttons", "cta_copy"},
		{CTACopyModeButtons, false, true, "buttons", "buttons", "mixed"},
		{CTACopyModeWrapped, false, false, "wrapped", "wrapped", "mixed"},
		{CTACopyModeInteractive, false, false, "interactive", "interactive", "mixed"},
	} {
		t.Run(string(tc.mode)+"/"+tc.flow, func(t *testing.T) {
			r := newInteractiveRelay(t, true, false)
			if tc.business {
				r.cli.Store.Platform = "smba"
			}
			msg := copyCodeFixture(t)
			if tc.media {
				msg.InteractiveMessage.Header = &waE2E.InteractiveMessage_Header{Media: &waE2E.InteractiveMessage_Header_ImageMessage{ImageMessage: &waE2E.ImageMessage{DirectPath: new("/fixture")}}}
			}
			original := proto.Clone(msg)
			node := r.send(t, msg, SendRequestExtra{ID: "copy", CTACopyMode: tc.mode})
			checkNativeBiz(t, node, tc.flow)
			if !proto.Equal(msg, original) {
				t.Fatal("send modified the caller's message")
			}
			seen := make(map[types.JID]bool)
			participants := node.GetChildByTag("participants")
			for _, target := range participants.GetChildren() {
				jid := target.AttrGetter().JID("jid")
				seen[jid] = true
				wire := r.decrypt(t, jid, target.GetChildByTag("enc"))
				got := wire
				own := jid.ToNonAD() == r.cli.getOwnLID().ToNonAD()
				if own {
					if wire.GetDeviceSentMessage().GetDestinationJID() != r.chat.String() || !proto.Equal(wire.MessageContextInfo, msg.MessageContextInfo) {
						t.Fatalf("invalid device-sent envelope for %s", jid)
					}
					got = wire.DeviceSentMessage.Message
				}
				if !proto.Equal(got.GetMessageContextInfo(), msg.MessageContextInfo) {
					t.Fatalf("lost context for %s", jid)
				}
				want := tc.linked
				if jid.Device == 0 {
					want = tc.primary
				}
				switch want {
				case "interactive":
					if !proto.Equal(got, msg) {
						t.Fatalf("interactive payload changed for %s", jid)
					}
				case "wrapped":
					inner := got.GetDocumentWithCaptionMessage().GetMessage()
					if !proto.Equal(inner, &waE2E.Message{InteractiveMessage: msg.InteractiveMessage}) || got.InteractiveMessage != nil {
						t.Fatalf("invalid wrapper for %s", jid)
					}
				case "buttons":
					b := got.GetButtonsMessage()
					if !isCopyButtons(b) || b.GetHeaderType() != waE2E.ButtonsMessage_EMPTY || b.GetContentText() != "Code" || b.GetFooterText() != "Footer" ||
						!proto.Equal(b.GetContextInfo(), msg.InteractiveMessage.ContextInfo) || b.Buttons[0].NativeFlowInfo.GetParamsJSON() != msg.InteractiveMessage.GetNativeFlowMessage().Buttons[0].GetButtonParamsJSON() || got.InteractiveMessage != nil {
						t.Fatalf("invalid copy button for %s: %v", jid, b)
					}
				}
				receipt := &events.Receipt{MessageSource: types.MessageSource{Chat: r.chat, Sender: jid, IsFromMe: own}}
				retry := &waBinary.Node{Tag: "receipt", Attrs: waBinary.Attrs{"from": jid}, Content: []waBinary.Node{{
					Tag: "retry", Attrs: waBinary.Attrs{"count": "1", "id": "copy", "t": "1700000100"},
				}}}
				if err := r.cli.handleRetryReceipt(t.Context(), receipt, retry); err != nil {
					t.Fatal(err)
				}
				checkNativeBiz(t, r.last, tc.flow)
				resent := r.decrypt(t, jid, r.last.GetChildByTag("enc"))
				if !proto.Equal(wire, resent) {
					t.Fatalf("retry changed payload for %s", jid)
				}
			}
			if len(seen) != 4 {
				t.Fatalf("got %d devices", len(seen))
			}
			cached := r.cli.getRecentMessage(r.chat, "copy")
			if cached.ctaCopyMode != tc.mode || !proto.Equal(cached.wa, original) {
				t.Fatal("retry changed cached message or override")
			}
		})
	}
}

func TestCopyCodeRichContentAndExclusions(t *testing.T) {
	chat := types.NewJID("100", types.DefaultUserServer)
	group := types.NewJID("123", types.GroupServer)
	for name, mutate := range map[string]func(*waE2E.InteractiveMessage){
		"subtitle": func(m *waE2E.InteractiveMessage) {
			m.Header = &waE2E.InteractiveMessage_Header{Subtitle: new("Details")}
		},
		"thumbnail": func(m *waE2E.InteractiveMessage) {
			m.Header = &waE2E.InteractiveMessage_Header{Media: &waE2E.InteractiveMessage_Header_JPEGThumbnail{JPEGThumbnail: []byte{1}}}
		},
		"attachment flag": func(m *waE2E.InteractiveMessage) {
			m.Header = &waE2E.InteractiveMessage_Header{HasMediaAttachment: new(true)}
		},
		"parameters": func(m *waE2E.InteractiveMessage) { m.GetNativeFlowMessage().MessageParamsJSON = new("{}") },
		"multiple": func(m *waE2E.InteractiveMessage) {
			f := m.GetNativeFlowMessage()
			f.Buttons = append([]*waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{{Name: new("cta_url")}}, f.Buttons...)
		},
	} {
		t.Run(name, func(t *testing.T) {
			msg := copyCodeFixture(t)
			mutate(msg.InteractiveMessage)
			primary, linked := copyCodeMessages(chat, msg, CTACopyModeAuto)
			if !proto.Equal(primary.GetDocumentWithCaptionMessage().GetMessage().GetInteractiveMessage(), msg.InteractiveMessage) || linked != msg {
				t.Fatal("rich content lost")
			}
			a, b := copyCodeMessages(chat, msg, CTACopyModeButtons)
			if !proto.Equal(a, primary) || a != b {
				t.Fatal("buttons override lost rich content")
			}
		})
	}
	msg := copyCodeFixture(t)
	carousel := &waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{
		InteractiveMessage: &waE2E.InteractiveMessage_CarouselMessage_{CarouselMessage: &waE2E.InteractiveMessage_CarouselMessage{Cards: []*waE2E.InteractiveMessage{msg.InteractiveMessage}}},
	}}
	for _, mode := range []CTACopyMode{CTACopyModeAuto, CTACopyModeButtons, CTACopyModeWrapped, CTACopyModeInteractive} {
		if a, b := copyCodeMessages(group, msg, mode); a != msg || b != msg {
			t.Fatal("changed group content")
		}
		if a, b := copyCodeMessages(chat, carousel, mode); a != carousel || b != carousel {
			t.Fatal("changed carousel")
		}
	}
	r := newInteractiveRelay(t, false, false)
	for _, m := range []*waE2E.Message{carousel, {ListMessage: &waE2E.ListMessage{ListType: waE2E.ListMessage_SINGLE_SELECT.Enum()}}} {
		node := r.send(t, m, SendRequestExtra{CTACopyMode: CTACopyModeWrapped})
		if m.ListMessage != nil {
			biz := node.GetChildByTag("biz")
			if len(biz.Attrs) != 0 || !reflect.DeepEqual(biz.Content, []waBinary.Node{{Tag: "list", Attrs: waBinary.Attrs{"type": "product_list", "v": "2"}}}) {
				t.Fatalf("list envelope: %v", biz)
			}
		} else {
			checkNativeBiz(t, node, "mixed")
		}
		if !proto.Equal(m, r.decrypt(t, r.chat, node.GetChildByTag("participants", "to", "enc"))) {
			t.Fatal("changed message content")
		}
	}
}

func TestRawCopyButtonAdmission(t *testing.T) {
	r := newInteractiveRelay(t, false, false)
	msg, _ := copyCodeMessages(r.chat, copyCodeFixture(t), CTACopyModeButtons)
	node := r.send(t, msg, SendRequestExtra{})
	checkNativeBiz(t, node, "cta_copy")
	b := msg.ButtonsMessage.Buttons[0]
	for _, buttons := range [][]*waE2E.ButtonsMessage_Button{
		{}, {nil}, {b, {Type: waE2E.ButtonsMessage_Button_RESPONSE.Enum()}},
		{{Type: waE2E.ButtonsMessage_Button_RESPONSE.Enum(), NativeFlowInfo: b.NativeFlowInfo}},
		{{Type: waE2E.ButtonsMessage_Button_NATIVE_FLOW.Enum(), NativeFlowInfo: &waE2E.ButtonsMessage_Button_NativeFlowInfo{Name: new("cta_url")}}},
	} {
		msg.ButtonsMessage.Buttons = buttons
		if _, err := r.cli.SendMessage(t.Context(), r.chat, msg); !errors.Is(err, ErrButtonsMessageUnsupported) {
			t.Fatalf("invalid buttons accepted: %v", err)
		}
	}
}

type copyRetryStore struct {
	store.NoopStore
	format  string
	payload []byte
}

func (s *copyRetryStore) AddOutgoingEvent(_ context.Context, _ types.JID, _ types.MessageID, format string, payload []byte) error {
	s.format, s.payload = format, payload
	return nil
}

func (s *copyRetryStore) GetOutgoingEvent(context.Context, types.JID, types.JID, types.MessageID) (string, []byte, error) {
	return s.format, s.payload, nil
}

func TestCopyCodePersistentRetry(t *testing.T) {
	r := newInteractiveRelay(t, false, false)
	r.cli.UseRetryMessageStore = true
	r.cli.Store.EventBuffer = &copyRetryStore{}
	msg := copyCodeFixture(t)
	r.send(t, msg, SendRequestExtra{ID: "copy", CTACopyMode: CTACopyModeInteractive})
	r.cli.recentMessagesMap = nil
	msg.InteractiveMessage.Body.Text = new("changed")
	receipt := &events.Receipt{MessageSource: types.MessageSource{Chat: r.chat, Sender: r.chat}}
	got, err := r.cli.getMessageForRetry(t.Context(), receipt, "copy")
	if err != nil || got == nil || got.ctaCopyMode != CTACopyModeInteractive || !proto.Equal(got.wa, copyCodeFixture(t)) {
		t.Fatalf("failed to restore original send: %v", err)
	}
}
