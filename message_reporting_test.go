// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"testing"
	"time"

	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
)

func TestReportingExclusions(t *testing.T) {
	own := types.NewJID("1", types.DefaultUserServer)
	device, _ := newSignalTestDevice(own, &lidStub{})
	device.LID = types.NewJID("2", types.HiddenUserServer)
	cli := NewClient(device, nil)
	cli.SendReportingTokens = true
	chat := types.NewJID("3", types.GroupServer)
	for _, msg := range []*waE2E.Message{
		cli.BuildRevoke(chat, own, "id"), cli.BuildRevoke(chat, types.NewJID("4", types.HiddenUserServer), "id"),
		{PinInChatMessage: &waE2E.PinInChatMessage{}},
		{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_GROUP_MEMBER_LABEL_CHANGE.Enum()}},
	} {
		if cli.shouldIncludeReportingToken(msg) {
			t.Errorf("unexpected reporting token for %v", msg)
		}
	}
	for _, msg := range []*waE2E.Message{
		{Conversation: new("text")}, {KeepInChatMessage: &waE2E.KeepInChatMessage{}},
		cli.BuildEdit(chat, "id", &waE2E.Message{Conversation: new("edited")}),
		{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum()}},
	} {
		if !cli.shouldIncludeReportingToken(msg) {
			t.Errorf("missing reporting token for %v", msg)
		}
	}
}

func TestReportingSelfChat(t *testing.T) {
	own := types.NewJID("1", types.DefaultUserServer)
	device, _ := newSignalTestDevice(own, &lidStub{})
	device.LID = types.NewJID("2", types.HiddenUserServer)
	cli := NewClient(device, nil)
	cli.SendReportingTokens = true
	cli.lastTCTokenDBPrune = time.Now()
	sent := &sentNodes{}
	cli.testSendHook = sent.hook
	for _, self := range []types.JID{own, device.LID} {
		ensureMap(&cli.userDevicesCache)[self] = deviceCache{devices: []types.JID{own}}
		cli.setTCTokenSenderTS(self, time.Now())
		msg := &waE2E.Message{Conversation: new("note"), MessageContextInfo: &waE2E.MessageContextInfo{MessageSecret: make([]byte, 32)}}
		if _, _, err := cli.sendDM(t.Context(), self, self, "id", msg, &MessageDebugTimings{}, nodeExtraParams{}); err != nil {
			t.Fatal(err)
		}
		if _, ok := sent.nodes[len(sent.nodes)-1].GetOptionalChildByTag("reporting"); ok {
			t.Error("sent self reporting token")
		}
		if len(msg.GetMessageContextInfo().GetMessageSecret()) != 32 {
			t.Error("removed message secret")
		}
	}
}

func BenchmarkMessageReportingDecision(b *testing.B) {
	cli := &Client{SendReportingTokens: true}
	msg := &waE2E.Message{Conversation: new("text")}
	b.ReportAllocs()
	for b.Loop() {
		cli.shouldIncludeReportingToken(msg)
	}
}
