// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

func messageFixture(msg *waE2E.Message) *events.Message {
	return &events.Message{Info: types.MessageInfo{ID: "parent", MessageSource: types.MessageSource{
		Chat: types.NewJID("10", types.GroupServer), Sender: types.JID{User: "2", Device: 3, Server: types.DefaultUserServer}, SenderAlt: types.NewJID("3", types.HiddenUserServer), IsGroup: true,
	}}, Message: msg}
}

func TestQuoteAndGroupMentions(t *testing.T) {
	group := &waE2E.GroupMention{GroupJID: new("11@g.us"), GroupSubject: new("another group")}
	orig := &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{Caption: new("caption"), MediaKey: []byte{1}, ContextInfo: &waE2E.ContextInfo{
		MentionedJID: []string{"4@lid"}, GroupMentions: []*waE2E.GroupMention{group}, StanzaID: new("older"), QuotedMessage: &waE2E.Message{Conversation: new("older")}, IsForwarded: new(true),
	}}, MessageContextInfo: &waE2E.MessageContextInfo{MessageSecret: []byte{2}}}
	wrapped, err := WrapMessage(orig)
	if err != nil {
		t.Fatal(err)
	}
	inner := wrapped.GetGroupMentionedMessage().GetMessage().GetDocumentWithCaptionMessage().GetMessage()
	if inner.GetDocumentMessage() == nil || inner.MessageContextInfo != nil || !proto.Equal(wrapped.MessageContextInfo, orig.MessageContextInfo) || getTypeFromMessage(wrapped) != "media" || getMediaTypeFromMessage(wrapped) != "document" {
		t.Fatal(wrapped)
	}
	evt := messageFixture(wrapped)
	evt.Info.AddressingMode = types.AddressingModeLID
	cli := &Client{}
	ctx, err := cli.BuildQuoteContext(evt.Info.Chat, evt)
	if err != nil {
		t.Fatal(err)
	}
	want := &waE2E.ContextInfo{Participant: new("3@lid"), StanzaID: new("parent"), QuotedMessage: &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{Caption: new("caption"), MediaKey: []byte{1}, ContextInfo: &waE2E.ContextInfo{MentionedJID: []string{"4@lid"}, GroupMentions: []*waE2E.GroupMention{group}}}}}
	if !proto.Equal(ctx, want) {
		t.Fatalf("quote %v, want %v", ctx, want)
	}
	ctx.QuotedMessage.DocumentMessage.MediaKey[0] = 9
	if inner.DocumentMessage.MediaKey[0] != 1 || orig.DocumentMessage.MediaKey[0] != 1 {
		t.Fatal("aliased quote")
	}
}

func TestQuoteAddressAndProjection(t *testing.T) {
	cli := &Client{}
	evt := messageFixture(&waE2E.Message{ImageMessage: &waE2E.ImageMessage{QrURL: new("private"), Caption: new("hello")}})
	to := types.NewJID("9", types.HiddenUserServer)
	q, err := cli.BuildQuoteContext(to, evt)
	if err != nil || q.GetRemoteJID() != "10@g.us" || q.GetParticipant() != "2@s.whatsapp.net" || q.GetQuotedMessage().GetImageMessage().GetQrURL() != "" || q.GetQuotedMessage().GetImageMessage().GetCaption() != "hello" {
		t.Fatal(q, err)
	}
	evt.Info.Chat = types.NewJID("12", types.NewsletterServer)
	evt.Message = &waE2E.Message{PollCreationMessageV3: &waE2E.PollCreationMessage{Name: new("question"), Options: []*waE2E.PollCreationMessage_Option{{OptionName: new("one")}}, EncKey: []byte{1}}}
	q, err = cli.BuildQuoteContext(to, evt)
	if err != nil || q.GetParticipant() != "12@newsletter" || !proto.Equal(q.GetQuotedMessage().GetPollCreationMessageV3(), &waE2E.PollCreationMessage{Name: new("question")}) {
		t.Fatal(q, err)
	}
	evt.Info.Chat = types.NewJID("8", types.DefaultUserServer)
	evt.Info.IsFromMe = true
	evt.Info.RecipientAlt = to
	evt.Message = &waE2E.Message{Conversation: new("hello")}
	q, err = cli.BuildQuoteContext(to, evt)
	if err != nil || q.RemoteJID != nil || q.GetParticipant() != "3@lid" || !proto.Equal(q.QuotedMessage, evt.Message) {
		t.Fatal(q, err)
	}
}

func TestWrapViewOnceVoice(t *testing.T) {
	orig := &waE2E.Message{AudioMessage: &waE2E.AudioMessage{PTT: new(true), ViewOnce: new(true), StreamingSidecar: []byte{1}}, MessageContextInfo: &waE2E.MessageContextInfo{MessageSecret: []byte{2}}}
	w, err := WrapMessage(orig)
	if err != nil || !proto.Equal(w.GetViewOnceMessageV2Extension().GetMessage().GetAudioMessage(), orig.AudioMessage) || w.GetViewOnceMessageV2Extension().GetMessage().MessageContextInfo != nil || !proto.Equal(w.MessageContextInfo, orig.MessageContextInfo) || getMediaTypeFromMessage(w) != "ptt" {
		t.Fatal(w, err)
	}
	orig.AudioMessage.PTT = new(false)
	if _, err = WrapMessage(orig); err == nil {
		t.Fatal("accepted regular view-once audio")
	}
}

func TestQuoteInvalid(t *testing.T) {
	cli := &Client{}
	for _, msg := range []*waE2E.Message{
		nil, {},
		{GroupMentionedMessage: &waE2E.FutureProofMessage{}},
		{ImageMessage: &waE2E.ImageMessage{ViewOnce: new(true)}},
		{ImageMessage: &waE2E.ImageMessage{}, Conversation: new("mixed")},
		{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: new("x"), ContextInfo: &waE2E.ContextInfo{GroupMentions: []*waE2E.GroupMention{nil}}}},
		{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: new("x"), ContextInfo: &waE2E.ContextInfo{MentionedJID: make([]string, 2001)}}},
	} {
		evt := messageFixture(msg)
		if _, err := cli.BuildQuoteContext(evt.Info.Chat, evt); err == nil {
			t.Fatal("invalid quote accepted")
		}
	}
}

func TestViewOnceImageDoesNotExposeThumbnail(t *testing.T) {
	msg := &waE2E.Message{ImageMessage: &waE2E.ImageMessage{ViewOnce: new(true), JPEGThumbnail: []byte{1}}}
	out, err := WrapMessage(msg)
	image := out.GetViewOnceMessage().GetMessage().GetImageMessage()
	if err != nil || !image.GetViewOnce() || image.JPEGThumbnail != nil || len(msg.ImageMessage.JPEGThumbnail) != 1 {
		t.Fatal(out, err)
	}
}
