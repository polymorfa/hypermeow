// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
)

func TestCaptionEdit(t *testing.T) {
	cli := &Client{}
	for _, media := range []MediaType{MediaImage, MediaVideo, MediaDocument} {
		original := messageFixture(&waE2E.Message{})
		path := new("/original")
		old := &waE2E.ContextInfo{MentionedJID: []string{"2@lid"}, Expiration: new(uint32(99))}
		switch media {
		case MediaImage:
			original.Message.ImageMessage = &waE2E.ImageMessage{Caption: new("old"), DirectPath: path, ContextInfo: old}
		case MediaVideo:
			original.Message.VideoMessage = &waE2E.VideoMessage{Caption: new("old"), DirectPath: path, ContextInfo: old}
		case MediaDocument:
			original.Message.DocumentMessage = &waE2E.DocumentMessage{Caption: new("old"), DirectPath: path, ContextInfo: old}
		}
		original.Message, _ = WrapMessage(original.Message)
		before := proto.CloneOf(original.Message)
		ctx := &waE2E.ContextInfo{MentionedJID: []string{"5@lid"}, Expiration: new(uint32(2))}
		edit, err := cli.BuildCaptionEdit(original.Info.Chat, original.Info.ID, media, "new", ctx)
		if err != nil || getEditAttribute(edit) != types.EditAttributeMessageEdit {
			t.Fatal(edit, err)
		}
		protocol := edit.EditedMessage.Message.ProtocolMessage
		if media == MediaDocument && protocol.EditedMessage.DocumentWithCaptionMessage == nil {
			t.Fatal("missing document wrapper")
		}
		protocol.TimestampMS = new(int64(123456))
		update := messageFixture(edit)
		merged, at, err := ApplyMessageEdit(original, update, time.UnixMilli(123455))
		if err != nil || at.UnixMilli() != 123456 || !proto.Equal(original.Message, before) {
			t.Fatal(merged, at, err)
		}
		want := messageBody(before)
		switch media {
		case MediaImage:
			want.ImageMessage.Caption = new("new")
		case MediaVideo:
			want.VideoMessage.Caption = new("new")
		case MediaDocument:
			want.DocumentMessage.Caption = new("new")
		}
		(*contentContext(want)).MentionedJID = ctx.MentionedJID
		if !proto.Equal(merged, before) {
			t.Fatalf("got %v, want %v", merged, before)
		}
		*contentContext(want) = &waE2E.ContextInfo{MentionedJID: ctx.MentionedJID}
		switch media {
		case MediaImage:
			want.ImageMessage.DirectPath = nil
		case MediaVideo:
			want.VideoMessage.DirectPath = nil
		case MediaDocument:
			want.DocumentMessage.DirectPath = nil
		}
		if !proto.Equal(protocol.EditedMessage, before) {
			t.Fatal(protocol.EditedMessage)
		}
		if _, _, err = ApplyMessageEdit(original, update, at.Add(time.Millisecond)); err == nil {
			t.Fatal("accepted stale edit")
		}
	}
}

func TestApplyMessageEdit(t *testing.T) {
	cli := &Client{}
	original := messageFixture(&waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: new("before"), Title: new("old preview"), ContextInfo: &waE2E.ContextInfo{StanzaID: new("quote"), MentionedJID: []string{"3@lid"}}}})
	update := messageFixture(cli.BuildEdit(original.Info.Chat, original.Info.ID, &waE2E.Message{Conversation: new("after")}).EditedMessage.Message)
	merged, _, err := ApplyMessageEdit(original, update, time.Time{})
	text := merged.GetExtendedTextMessage()
	if err != nil || text.GetText() != "after" || text.Title != nil || text.ContextInfo.GetStanzaID() != "quote" || len(text.ContextInfo.MentionedJID) > 0 {
		t.Fatal(merged, err)
	}
	update.Info.Sender = types.NewJID("6", types.HiddenUserServer)
	if _, _, err = ApplyMessageEdit(original, update, time.Time{}); err == nil {
		t.Fatal("wrong author")
	}
	update.Info = original.Info
	update.Message.ProtocolMessage.Key.ID = new("wrong")
	if _, _, err = ApplyMessageEdit(original, update, time.Time{}); err == nil {
		t.Fatal("wrong target")
	}
	if _, err = cli.BuildCaptionEdit(original.Info.Chat, original.Info.ID, MediaImage, "", nil); err == nil {
		t.Fatal("empty caption")
	}
}

func TestEditRejectsInvalidKeyAndTime(t *testing.T) {
	cli := &Client{}
	original := messageFixture(&waE2E.Message{Conversation: new("old")})
	update := messageFixture(cli.BuildEdit(original.Info.Chat, original.Info.ID, &waE2E.Message{Conversation: new("new")}))
	original.Info.Timestamp = time.Unix(123, 0)
	update.Info.Timestamp = original.Info.Timestamp.Add(EditWindow)
	if _, _, err := ApplyMessageEdit(original, update, time.Time{}); err == nil {
		t.Fatal("late edit")
	}
	update.Info.Timestamp = original.Info.Timestamp.Add(time.Minute)
	p := update.Message.EditedMessage.Message.ProtocolMessage
	p.Key.Participant = new("5@lid")
	if _, _, err := ApplyMessageEdit(original, update, time.Time{}); err == nil {
		t.Fatal("wrong participant")
	}
	p.Key.Participant = nil
	p.TimestampMS = nil
	if _, _, err := ApplyMessageEdit(original, update, time.Time{}); err == nil {
		t.Fatal("absent edit timestamp")
	}
}
