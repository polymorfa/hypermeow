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

func checkCopyFanoutAndRetry(t *testing.T, mode CTACopyMode, msg, primary, linked *waE2E.Message) {
	t.Helper()
	r := newInteractiveRelay(t, true, false)
	original := proto.Clone(msg)
	node := r.send(t, msg, SendRequestExtra{ID: "copy", CTACopyMode: mode})
	checkNativeBiz(t, node, "mixed")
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
		want := linked
		if jid.Device == 0 {
			want = primary
		}
		if !proto.Equal(got, want) {
			t.Fatalf("payload for %s = %v, want %v", jid, got, want)
		}
		receipt := &events.Receipt{MessageSource: types.MessageSource{Chat: r.chat, Sender: jid, IsFromMe: own}}
		retry := &waBinary.Node{Tag: "receipt", Attrs: waBinary.Attrs{"from": jid}, Content: []waBinary.Node{{
			Tag: "retry", Attrs: waBinary.Attrs{"count": "1", "id": "copy", "t": "1700000100"},
		}}}
		if err := r.cli.handleRetryReceipt(t.Context(), receipt, retry); err != nil {
			t.Fatal(err)
		}
		checkNativeBiz(t, r.last, "mixed")
		resent := r.decrypt(t, jid, r.last.GetChildByTag("enc"))
		if !proto.Equal(wire, resent) {
			t.Fatalf("retry changed payload for %s", jid)
		}
	}
	if len(seen) != 4 {
		t.Fatalf("got %d devices", len(seen))
	}
	cached := r.cli.getRecentMessage(r.chat, "copy")
	if cached.ctaCopyMode != mode || !proto.Equal(cached.wa, original) {
		t.Fatal("retry changed cached message or override")
	}
}

func wantWrappedCopy(msg *waE2E.Message) *waE2E.Message {
	return &waE2E.Message{
		MessageContextInfo:         msg.MessageContextInfo,
		DocumentWithCaptionMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{InteractiveMessage: msg.InteractiveMessage}},
	}
}

func TestCopyCodeFanoutAndRetry(t *testing.T) {
	msg := copyCodeFixture(t)
	offer := proto.CloneOf(msg)
	flow := offer.InteractiveMessage.GetNativeFlowMessage()
	flow.MessageParamsJSON = new(`{"limited_time_offer":{"text":"Copy","url":"","copy_code":"123"}}`)
	flow.Buttons = nil
	wrapped := wantWrappedCopy(msg)
	media := proto.CloneOf(msg)
	media.InteractiveMessage.Header = &waE2E.InteractiveMessage_Header{Media: &waE2E.InteractiveMessage_Header_ImageMessage{ImageMessage: &waE2E.ImageMessage{DirectPath: new("/fixture")}}}
	wrappedMedia := wantWrappedCopy(media)
	for _, tc := range []struct {
		name                    string
		mode                    CTACopyMode
		source, primary, linked *waE2E.Message
	}{
		{"default", CTACopyModeAuto, msg, offer, msg},
		{"auto", "auto", msg, offer, msg},
		{"offer", CTACopyModeOffer, msg, offer, offer},
		{"wrapped", CTACopyModeWrapped, msg, wrapped, wrapped},
		{"interactive", CTACopyModeInteractive, msg, msg, msg},
		{"media auto", CTACopyModeAuto, media, wrappedMedia, media},
		{"media offer", CTACopyModeOffer, media, wrappedMedia, wrappedMedia},
	} {
		t.Run(tc.name, func(t *testing.T) { checkCopyFanoutAndRetry(t, tc.mode, tc.source, tc.primary, tc.linked) })
	}
}

func TestCopyCodePreservesOtherButtonsAndParams(t *testing.T) {
	msg := copyCodeFixture(t)
	msg.InteractiveMessage.Header = &waE2E.InteractiveMessage_Header{Subtitle: new("Details")}
	flow := msg.InteractiveMessage.GetNativeFlowMessage()
	flow.MessageParamsJSON = new(`{"tracking":{"id":9007199254740993}}`)
	flow.Buttons[0].ButtonParamsJSON = new(`{"copy_code":"SAVE"}`)
	flow.Buttons = []*waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{
		{Name: new("cta_url"), ButtonParamsJSON: new(`{"url":"https://example.com"}`)},
		flow.Buttons[0],
		{Name: new("cta_call"), ButtonParamsJSON: new(`{"phone_number":"15550000000"}`)},
	}
	primary := proto.CloneOf(msg)
	want := primary.InteractiveMessage.GetNativeFlowMessage()
	want.MessageParamsJSON = new(`{"limited_time_offer":{"text":"SAVE","url":"","copy_code":"SAVE"},"tracking":{"id":9007199254740993}}`)
	want.Buttons = append(want.Buttons[:1], want.Buttons[2])
	checkCopyFanoutAndRetry(t, CTACopyModeAuto, msg, primary, msg)
}

func TestLimitedTimeOfferFanoutAndRetry(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offer  BusinessLimitedTimeOffer
		button BusinessNativeFlowButton
	}{
		{"copy", BusinessLimitedTimeOffer{Text: "Save", CopyCode: "SAVE", URL: "https://example.com", ExpirationTime: 1700000000},
			BusinessNativeFlowButton{Name: "cta_copy", ParamsJSON: `{"display_text":"Save","copy_code":"SAVE"}`}},
		{"url", BusinessLimitedTimeOffer{Text: "View", URL: "https://example.com"},
			BusinessNativeFlowButton{Name: "cta_url", ParamsJSON: `{"display_text":"View","url":"https://example.com"}`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg, err := BuildBusinessNativeFlowButtonsMessage(BusinessNativeFlowButtonsMessageParams{
				Body: "Offer", LimitedTimeOffer: &tc.offer,
				Buttons: []BusinessNativeFlowButton{{Name: "cta_call", ParamsJSON: `{"display_text":"Call","phone_number":"15550000000"}`}},
			})
			if err != nil {
				t.Fatal(err)
			}
			msg.MessageContextInfo = &waE2E.MessageContextInfo{MessageSecret: bytes.Repeat([]byte{6}, 32)}
			fallback := proto.CloneOf(msg)
			flow := fallback.InteractiveMessage.GetNativeFlowMessage()
			flow.Buttons = append(flow.Buttons, &waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{
				Name: &tc.button.Name, ButtonParamsJSON: &tc.button.ParamsJSON,
			})
			wrapped := wantWrappedCopy(msg)
			for _, mode := range []CTACopyMode{CTACopyModeAuto, "auto", CTACopyModeOffer, CTACopyModeWrapped, CTACopyModeInteractive} {
				t.Run(string(mode), func(t *testing.T) {
					switch mode {
					case CTACopyModeWrapped:
						checkCopyFanoutAndRetry(t, mode, msg, wrapped, wrapped)
					case CTACopyModeOffer, CTACopyModeInteractive:
						checkCopyFanoutAndRetry(t, mode, msg, msg, msg)
					default:
						checkCopyFanoutAndRetry(t, mode, msg, msg, fallback)
					}
				})
			}
		})
	}
}

func TestLimitedTimeOfferFallbackLabels(t *testing.T) {
	for _, tc := range []struct {
		params, name, button string
	}{
		{`{"limited_time_offer":{"copy_code":"SAVE"}}`, "cta_copy", `{"display_text":"SAVE","copy_code":"SAVE"}`},
		{`{"limited_time_offer":{"url":"https://example.com"}}`, "cta_url", `{"display_text":"https://example.com","url":"https://example.com"}`},
		{`{"limited_time_offer":{"text":"Today"}}`, "", ""},
	} {
		msg := copyCodeFixture(t)
		flow := msg.InteractiveMessage.GetNativeFlowMessage()
		flow.MessageParamsJSON = &tc.params
		flow.Buttons = nil
		linked := proto.CloneOf(msg)
		if tc.name != "" {
			linked.InteractiveMessage.GetNativeFlowMessage().Buttons = []*waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{
				{Name: &tc.name, ButtonParamsJSON: &tc.button},
			}
		}
		t.Run(tc.name, func(t *testing.T) { checkCopyFanoutAndRetry(t, CTACopyModeAuto, msg, msg, linked) })
	}
}

func TestCopyCodeRichContentAndExclusions(t *testing.T) {
	chat := types.NewJID("100", types.DefaultUserServer)
	group := types.NewJID("123", types.GroupServer)
	for name, mutate := range map[string]func(*waE2E.InteractiveMessage){
		"video": func(m *waE2E.InteractiveMessage) {
			m.Header = &waE2E.InteractiveMessage_Header{Media: &waE2E.InteractiveMessage_Header_VideoMessage{VideoMessage: &waE2E.VideoMessage{}}}
		},
		"document": func(m *waE2E.InteractiveMessage) {
			m.Header = &waE2E.InteractiveMessage_Header{Media: &waE2E.InteractiveMessage_Header_DocumentMessage{DocumentMessage: &waE2E.DocumentMessage{}}}
		},
		"thumbnail": func(m *waE2E.InteractiveMessage) {
			m.Header = &waE2E.InteractiveMessage_Header{Media: &waE2E.InteractiveMessage_Header_JPEGThumbnail{JPEGThumbnail: []byte{1}}}
		},
		"attachment flag": func(m *waE2E.InteractiveMessage) {
			m.Header = &waE2E.InteractiveMessage_Header{HasMediaAttachment: new(true)}
		},
		"existing offer": func(m *waE2E.InteractiveMessage) {
			m.GetNativeFlowMessage().MessageParamsJSON = new(`{"limited_time_offer":{"text":"Other"}}`)
		},
		"malformed params": func(m *waE2E.InteractiveMessage) { m.GetNativeFlowMessage().MessageParamsJSON = new("{") },
		"missing code":     func(m *waE2E.InteractiveMessage) { m.GetNativeFlowMessage().Buttons[0].ButtonParamsJSON = new("{}") },
		"blank code": func(m *waE2E.InteractiveMessage) {
			m.GetNativeFlowMessage().Buttons[0].ButtonParamsJSON = new(`{"copy_code":" "}`)
		},
		"invalid button": func(m *waE2E.InteractiveMessage) { m.GetNativeFlowMessage().Buttons[0].ButtonParamsJSON = new("{") },
	} {
		t.Run(name, func(t *testing.T) {
			msg := copyCodeFixture(t)
			mutate(msg.InteractiveMessage)
			for _, mode := range []CTACopyMode{CTACopyModeAuto, CTACopyModeOffer, CTACopyModeWrapped} {
				primary, linked := copyCodeMessages(chat, msg, mode)
				if !proto.Equal(primary, wantWrappedCopy(msg)) || mode == CTACopyModeAuto && linked != msg || mode != CTACopyModeAuto && primary != linked {
					t.Fatalf("unexpected fallback for mode %q", mode)
				}
			}
		})
	}
	msg := copyCodeFixture(t)
	carousel := &waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{
		InteractiveMessage: &waE2E.InteractiveMessage_CarouselMessage_{CarouselMessage: &waE2E.InteractiveMessage_CarouselMessage{Cards: []*waE2E.InteractiveMessage{msg.InteractiveMessage}}},
	}}
	for _, mode := range []CTACopyMode{CTACopyModeAuto, CTACopyModeOffer, CTACopyModeWrapped, CTACopyModeInteractive} {
		for _, to := range []types.JID{group, types.MetaAIJID, types.NewMetaAIJID} {
			if a, b := copyCodeMessages(to, msg, mode); a != msg || b != msg {
				t.Fatalf("changed content for %v", to)
			}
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
	copyButton := &waE2E.ButtonsMessage_Button{
		Type: waE2E.ButtonsMessage_Button_NATIVE_FLOW.Enum(),
		NativeFlowInfo: &waE2E.ButtonsMessage_Button_NativeFlowInfo{
			Name:       new("cta_copy"),
			ParamsJSON: new(`{"display_text":"Copy","copy_code":"SAVE20"}`),
		},
	}
	msg := &waE2E.Message{ButtonsMessage: &waE2E.ButtonsMessage{
		HeaderType:  waE2E.ButtonsMessage_EMPTY.Enum(),
		ContentText: new("Code"),
	}}
	for _, buttons := range [][]*waE2E.ButtonsMessage_Button{
		{copyButton}, {}, {nil}, {copyButton, {Type: waE2E.ButtonsMessage_Button_RESPONSE.Enum()}},
		{{Type: waE2E.ButtonsMessage_Button_RESPONSE.Enum(), NativeFlowInfo: copyButton.NativeFlowInfo}},
		{{Type: waE2E.ButtonsMessage_Button_NATIVE_FLOW.Enum(), NativeFlowInfo: &waE2E.ButtonsMessage_Button_NativeFlowInfo{Name: new("cta_url")}}},
	} {
		msg.ButtonsMessage.Buttons = buttons
		if _, err := r.cli.SendMessage(t.Context(), r.chat, msg); !errors.Is(err, ErrButtonsMessageUnsupported) {
			t.Fatalf("buttonsMessage accepted: %v", err)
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
	offer, err := BuildBusinessNativeFlowButtonsMessage(BusinessNativeFlowButtonsMessageParams{
		Body: "Offer", LimitedTimeOffer: &BusinessLimitedTimeOffer{Text: "Save", CopyCode: "SAVE"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		mode CTACopyMode
		msg  *waE2E.Message
	}{
		{CTACopyModeInteractive, copyCodeFixture(t)},
		{CTACopyModeOffer, copyCodeFixture(t)},
		{CTACopyModeWrapped, offer},
		{"auto", offer},
	} {
		t.Run(string(tc.mode), func(t *testing.T) {
			r := newInteractiveRelay(t, false, false)
			r.cli.UseRetryMessageStore = true
			r.cli.Store.EventBuffer = &copyRetryStore{}
			msg := proto.CloneOf(tc.msg)
			r.send(t, msg, SendRequestExtra{ID: "copy", CTACopyMode: tc.mode})
			r.cli.recentMessagesMap = nil
			msg.InteractiveMessage.Body.Text = new("changed")
			receipt := &events.Receipt{MessageSource: types.MessageSource{Chat: r.chat, Sender: r.chat}}
			got, err := r.cli.getMessageForRetry(t.Context(), receipt, "copy")
			if err != nil || got == nil || got.ctaCopyMode != tc.mode || !proto.Equal(got.wa, tc.msg) {
				t.Fatalf("failed to restore original send: %v", err)
			}
		})
	}
}
