// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

func TestPinUpdates(t *testing.T) {
	cli := &Client{}
	target := messageFixture(nil).Info
	msg, err := BuildPin(&target, waE2E.PinInChatMessage_PIN_FOR_ALL, 0)
	if err != nil || msg.GetMessageContextInfo().GetMessageAddOnDurationInSecs() != 604800 || msg.PinInChatMessage.Key.GetParticipant() != "2@s.whatsapp.net" || getEditAttribute(msg) != types.EditAttributePinInChat {
		t.Fatal(msg, err)
	}
	evt := messageFixture(msg)
	evt.Info.Sender = types.NewJID("4", types.HiddenUserServer)
	if _, err = cli.ParsePinUpdate(evt); err == nil {
		t.Fatal("missing edit attribute")
	}
	evt.Info.Edit = types.EditAttributePinInChat
	p, err := cli.ParsePinUpdate(evt)
	if err != nil || p.Target.ID != target.ID || p.Target.Sender != target.Sender.ToNonAD() || p.Actor != evt.Info.Sender || p.Duration != DefaultPinDuration || p.Timestamp.UnixMilli() != msg.PinInChatMessage.GetSenderTimestampMS() {
		t.Fatal(p, err)
	}
	for _, mutate := range []func(*waE2E.Message){
		func(m *waE2E.Message) { m.PinInChatMessage.Type = waE2E.PinInChatMessage_Type(99).Enum() },
		func(m *waE2E.Message) { m.PinInChatMessage.SenderTimestampMS = nil },
		func(m *waE2E.Message) { m.PinInChatMessage.Key = nil },
		func(m *waE2E.Message) { m.PinInChatMessage.Key.RemoteJID = new("12@g.us") },
		func(m *waE2E.Message) { m.MessageContextInfo = nil },
		func(m *waE2E.Message) { m.MessageContextInfo.MessageAddOnDurationInSecs = new(uint32(0)) },
	} {
		evt.Message = proto.CloneOf(msg)
		mutate(evt.Message)
		if _, err = cli.ParsePinUpdate(evt); err == nil {
			t.Fatal("accepted malformed pin", evt.Message)
		}
	}
	evt.Message, err = BuildPin(&target, waE2E.PinInChatMessage_UNPIN_FOR_ALL, 0)
	if err != nil {
		t.Fatal(err)
	}
	p, err = cli.ParsePinUpdate(evt)
	if err != nil || p.Duration != 0 || p.Action != waE2E.PinInChatMessage_UNPIN_FOR_ALL {
		t.Fatal(p, err)
	}
	if _, err = BuildPin(&target, waE2E.PinInChatMessage_PIN_FOR_ALL, time.Minute*2); err == nil {
		t.Fatal("accepted unsupported duration")
	}
}

func TestKeepUpdates(t *testing.T) {
	me := types.NewJID("5", types.HiddenUserServer)
	cli := &Client{Store: &store.Device{LID: me}}
	target := messageFixture(nil).Info
	target.IsFromMe = true
	msg, err := BuildKeepInChat(&target, waE2E.KeepType_UNDO_KEEP_FOR_ALL)
	if err != nil || getEditAttribute(msg) != types.EditAttributeSenderRevoke {
		t.Fatal(msg, err)
	}
	evt := messageFixture(msg)
	k, err := cli.ParseKeepInChatUpdate(evt)
	if err != nil || !k.SenderUndo || k.Target.IsFromMe || k.Target.Sender != evt.Info.Sender.ToNonAD() || k.Timestamp.UnixMilli() != msg.KeepInChatMessage.GetTimestampMS() {
		t.Fatal(k, err)
	}
	target.Chat = me
	target.IsFromMe = false
	target.Sender = me
	evt.Message, err = BuildKeepInChat(&target, waE2E.KeepType_KEEP_FOR_ALL)
	if err != nil {
		t.Fatal(err)
	}
	evt.Info.Chat = evt.Info.Sender.ToNonAD()
	evt.Info.IsGroup = false
	k, err = cli.ParseKeepInChatUpdate(evt)
	if err != nil || k.SenderUndo || !k.Target.IsFromMe || k.Target.Chat != evt.Info.Chat || k.Target.Sender != me {
		t.Fatal(k, err)
	}
	evt.Message.KeepInChatMessage.KeepType = waE2E.KeepType(99).Enum()
	if _, err = cli.ParseKeepInChatUpdate(evt); err == nil {
		t.Fatal("invalid keep type")
	}
}
