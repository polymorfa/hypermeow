// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/proto/waWeb"
	"github.com/polymorfa/hypermeow/types"
)

func TestForwardScore(t *testing.T) {
	for _, tc := range []struct {
		self, flag bool
		score      *uint32
		want       uint32
	}{
		{true, false, nil, 0},
		{false, false, nil, 1},
		{true, true, nil, 2},
		{true, true, new(uint32(0)), 1},
		{true, true, new(uint32(4)), 127},
		{false, true, new(uint32(5)), 127},
		{false, true, new(uint32(127)), 127},
		{false, true, new(^uint32(0)), 127},
	} {
		old := &waE2E.ContextInfo{IsForwarded: new(tc.flag), ForwardingScore: tc.score, Expiration: new(uint32(1)), StanzaID: new("old")}
		evt := messageFixture(&waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: new("text"), ContextInfo: old}, MessageContextInfo: &waE2E.MessageContextInfo{MessageSecret: []byte{1}}})
		evt.Info.IsFromMe = tc.self
		f, err := BuildForward(evt, nil)
		ctx := f.GetExtendedTextMessage().GetContextInfo()
		if err != nil || ctx.GetForwardingScore() != tc.want || ctx.GetIsForwarded() != (tc.want != 0) || ctx.Expiration != nil || ctx.StanzaID != nil || f.MessageContextInfo != nil || old.StanzaID == nil {
			t.Fatal(tc, err, f)
		}
	}
}

func TestForwardDestination(t *testing.T) {
	evt := messageFixture(&waE2E.Message{Conversation: new("from channel")})
	evt.Info.IsFromMe = true
	evt.Info.Chat = types.NewJID("4", types.NewsletterServer)
	evt.Info.ServerID = 42
	mode := &waE2E.DisappearingMode{Initiator: waE2E.DisappearingMode_CHANGED_IN_CHAT.Enum(), Trigger: waE2E.DisappearingMode_CHAT_SETTING.Enum(), InitiatedByMe: new(false)}
	setting := DisappearingSetting{Duration: DisappearingTimer24Hours, UpdatedAt: time.Unix(123, 0), Mode: mode}
	out, err := BuildForward(evt, &setting)
	ctx := out.GetExtendedTextMessage().GetContextInfo()
	if err != nil || ctx.GetForwardingScore() != 1 || ctx.GetForwardedNewsletterMessageInfo().GetServerMessageID() != 42 || ctx.GetExpiration() != 86400 || ctx.GetEphemeralSettingTimestamp() != 123 || !proto.Equal(ctx.DisappearingMode, mode) {
		t.Fatal(err, out)
	}
	off, err := WithDisappearingSetting(ctx, DisappearingSetting{UpdatedAt: time.Unix(456, 0)})
	if err != nil || off.Expiration != nil || off.DisappearingMode != nil || off.GetEphemeralSettingTimestamp() != 456 || ctx.GetExpiration() != 86400 {
		t.Fatal(off, err)
	}
	for _, d := range []time.Duration{-1, 1, time.Duration(1<<32) * time.Second} {
		if _, err = WithDisappearingSetting(ctx, DisappearingSetting{Duration: d}); err == nil {
			t.Fatal(d)
		}
	}
	evt.Info.Chat = types.NewJID("1", types.GroupServer)
	evt.Message = &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: new("@bot"), ContextInfo: &waE2E.ContextInfo{MentionedJID: []string{"7@bot"}}}}
	out, err = BuildForward(evt, nil)
	if err != nil || !out.GetExtendedTextMessage().GetContextInfo().GetIsForwarded() {
		t.Fatal(out, err)
	}
}

func TestForwardEligibility(t *testing.T) {
	image := &waE2E.ImageMessage{DirectPath: new("/path"), MediaKey: make([]byte, 32)}
	for _, msg := range []*waE2E.Message{
		nil, {},
		{ViewOnceMessageV2Extension: &waE2E.FutureProofMessage{Message: &waE2E.Message{ImageMessage: image}}},
		{ImageMessage: &waE2E.ImageMessage{ViewOnce: new(true), DirectPath: image.DirectPath, MediaKey: image.MediaKey}},
		{PollCreationMessage: &waE2E.PollCreationMessage{}},
		{PtvMessage: &waE2E.VideoMessage{DirectPath: image.DirectPath, MediaKey: image.MediaKey}},
		{ImageMessage: &waE2E.ImageMessage{}},
		{ImageMessage: image, MessageContextInfo: &waE2E.MessageContextInfo{MessageAssociation: &waE2E.MessageAssociation{AssociationType: waE2E.MessageAssociation_MEDIA_POLL.Enum()}}},
		{InteractiveMessage: &waE2E.InteractiveMessage{}},
		{Conversation: new("ambiguous"), ImageMessage: image},
	} {
		evt := messageFixture(msg)
		if _, err := BuildForward(evt, nil); err == nil || CanForwardMessage(evt) {
			t.Fatal("accepted invalid message", msg)
		}
	}
	evt := messageFixture(&waE2E.Message{ImageMessage: image})
	evt.Info.IsFromMe = true
	evt.SourceWebMsg = &waWeb.WebMessageInfo{Status: waWeb.WebMessageInfo_PENDING.Enum()}
	if CanForwardMessage(evt) {
		t.Fatal("pending upload")
	}
	evt.SourceWebMsg.Status = waWeb.WebMessageInfo_SERVER_ACK.Enum()
	out, err := BuildForward(evt, nil)
	if err != nil || !CanForwardMessage(evt) {
		t.Fatal(err)
	}
	out.ImageMessage.MediaKey[0] = 1
	if image.MediaKey[0] != 0 {
		t.Fatal("modified source")
	}
}

func TestForwardInvalidMetadata(t *testing.T) {
	evt := messageFixture(&waE2E.Message{ImageMessage: &waE2E.ImageMessage{DirectPath: new("/file"), MediaKey: make([]byte, 32)}})
	evt.Info.IsFromMe = true
	evt.SourceWebMsg = &waWeb.WebMessageInfo{Status: waWeb.WebMessageInfo_Status(100).Enum()}
	if CanForwardMessage(evt) {
		t.Fatal("unknown upload status")
	}
	evt.Message = &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: new("x"), ContextInfo: &waE2E.ContextInfo{ForwardedNewsletterMessageInfo: &waE2E.ContextInfo_ForwardedNewsletterMessageInfo{NewsletterJID: new("bad")}}}}
	if CanForwardMessage(evt) {
		t.Fatal("invalid channel origin")
	}
	if _, err := WithDisappearingSetting(nil, DisappearingSetting{Mode: &waE2E.DisappearingMode{Trigger: waE2E.DisappearingMode_Trigger(120).Enum()}}); err == nil {
		t.Fatal("unknown timer trigger")
	}
}
