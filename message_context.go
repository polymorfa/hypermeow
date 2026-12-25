// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"errors"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

// A Message isn't a protobuf oneof. Don't pick an arbitrary payload from an
// ambiguous envelope or silently discard an unknown future message type.
func singlePayload(msg *waE2E.Message) bool {
	if msg == nil || len(msg.ProtoReflect().GetUnknown()) != 0 {
		return false
	}
	count := 0
	msg.ProtoReflect().Range(func(f protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		if f.Name() != "messageContextInfo" {
			count++
		}
		return count < 2
	})
	return count == 1
}

func messageBody(msg *waE2E.Message) *waE2E.Message {
	for range 4 {
		if !singlePayload(msg) {
			return nil
		}
		switch {
		case msg.EphemeralMessage != nil:
			msg = msg.EphemeralMessage.Message
		case msg.GroupMentionedMessage != nil:
			msg = msg.GroupMentionedMessage.Message
		case msg.DocumentWithCaptionMessage != nil:
			msg = msg.DocumentWithCaptionMessage.Message
			if msg.GetDocumentMessage() == nil {
				return nil
			}
		default:
			return msg
		}
	}
	return nil
}

func contentContext(msg *waE2E.Message) **waE2E.ContextInfo {
	switch {
	case msg == nil:
		return nil
	case msg.ExtendedTextMessage != nil:
		return &msg.ExtendedTextMessage.ContextInfo
	case msg.ImageMessage != nil:
		return &msg.ImageMessage.ContextInfo
	case msg.VideoMessage != nil:
		return &msg.VideoMessage.ContextInfo
	case msg.PtvMessage != nil:
		return &msg.PtvMessage.ContextInfo
	case msg.AudioMessage != nil:
		return &msg.AudioMessage.ContextInfo
	case msg.DocumentMessage != nil:
		return &msg.DocumentMessage.ContextInfo
	case msg.ContactMessage != nil:
		return &msg.ContactMessage.ContextInfo
	case msg.LocationMessage != nil:
		return &msg.LocationMessage.ContextInfo
	case msg.PollCreationMessage != nil:
		return &msg.PollCreationMessage.ContextInfo
	case msg.PollCreationMessageV2 != nil:
		return &msg.PollCreationMessageV2.ContextInfo
	case msg.PollCreationMessageV3 != nil:
		return &msg.PollCreationMessageV3.ContextInfo
	case msg.PollCreationMessageV6 != nil:
		return &msg.PollCreationMessageV6.ContextInfo
	default:
		return nil
	}
}

func validStanzaID(id string) bool {
	return id != "" && !strings.ContainsAny(id, "\x00 \t\r\n")
}

func validMessageUser(j types.JID) bool {
	return validMessageJID(j) && (j.Server == types.HiddenUserServer || j.Server == types.DefaultUserServer)
}

func validMessageJID(j types.JID) bool {
	switch j.Server {
	case types.GroupServer, types.HiddenUserServer, types.DefaultUserServer, types.NewsletterServer, types.BroadcastServer, types.BotServer:
		return validStanzaID(j.User) && !strings.ContainsAny(j.User, "@:")
	default:
		return false
	}
}

func validMentions(ctx *waE2E.ContextInfo) bool {
	if len(ctx.GetGroupMentions()) > 2000 || len(ctx.GetMentionedJID()) > 2000 {
		return false
	}
	for _, m := range ctx.GetGroupMentions() {
		j, err := types.ParseJID(m.GetGroupJID())
		if err != nil || !validMessageJID(j) || j.Server != types.GroupServer || j.ToNonAD().String() != m.GetGroupJID() || m.GetGroupSubject() == "" {
			return false
		}
	}
	for _, raw := range ctx.GetMentionedJID() {
		j, err := types.ParseJID(raw)
		if err != nil || !validMessageJID(j) || j.ToNonAD().String() != raw || (j.Server != types.DefaultUserServer && j.Server != types.HiddenUserServer && !j.IsBot()) {
			return false
		}
	}
	return true
}

// WrapMessage copies a single unwrapped payload, adding the Web envelopes for
// view-once media, captioned documents and ContextInfo.GroupMentions.
// MessageContextInfo stays outside the wrappers.
func WrapMessage(msg *waE2E.Message) (*waE2E.Message, error) {
	if !singlePayload(msg) {
		return nil, errors.New("expected one message payload")
	}
	ctx := contentContext(msg)
	if ctx == nil || !validMentions(*ctx) {
		return nil, errors.New("unsupported payload or invalid mentions")
	}
	if msg.PtvMessage.GetViewOnce() || msg.ExtendedTextMessage.GetViewOnce() {
		return nil, errors.New("unsupported view-once message")
	}
	if msg.AudioMessage.GetViewOnce() && !msg.AudioMessage.GetPTT() {
		return nil, errors.New("view-once audio must be a voice note")
	}
	return wrapContent(proto.CloneOf(msg), len((*ctx).GetGroupMentions()) > 0), nil
}

func wrapContent(msg *waE2E.Message, groups bool) *waE2E.Message {
	outer := msg.MessageContextInfo
	msg.MessageContextInfo = nil
	if msg.ImageMessage.GetViewOnce() {
		msg.ImageMessage.JPEGThumbnail = nil
	}
	if msg.VideoMessage.GetViewOnce() {
		msg.VideoMessage.JPEGThumbnail = nil
	}
	switch {
	case msg.AudioMessage.GetViewOnce():
		msg = &waE2E.Message{ViewOnceMessageV2Extension: &waE2E.FutureProofMessage{Message: msg}}
	case msg.ImageMessage.GetViewOnce() || msg.VideoMessage.GetViewOnce():
		msg = &waE2E.Message{ViewOnceMessage: &waE2E.FutureProofMessage{Message: msg}}
	case msg.DocumentMessage.GetCaption() != "":
		msg = &waE2E.Message{DocumentWithCaptionMessage: &waE2E.FutureProofMessage{Message: msg}}
	}
	if groups {
		msg = &waE2E.Message{GroupMentionedMessage: &waE2E.FutureProofMessage{Message: msg}}
	}
	msg.MessageContextInfo = outer
	return msg
}

// BuildQuoteContext builds a reply to a text, media, location, contact or poll
// message. Mentions in the original belong only to the quoted payload.
func (cli *Client) BuildQuoteContext(to types.JID, source *events.Message) (*waE2E.ContextInfo, error) {
	if source == nil || !validStanzaID(source.Info.ID) || !validMessageJID(to) || !validMessageJID(source.Info.Chat) || source.IsViewOnce {
		return nil, errors.New("invalid quote source or destination")
	}
	info := &source.Info
	chat, sender := info.Chat.ToNonAD(), info.Sender.ToNonAD()
	to = to.ToNonAD()
	same := chat == to
	if chat.Server == types.DefaultUserServer || chat.Server == types.HiddenUserServer {
		alt := info.SenderAlt
		if info.IsFromMe {
			alt = info.RecipientAlt
		}
		same = same || to == alt.ToNonAD()
	}
	if chat.Server == types.NewsletterServer {
		sender = chat
	} else {
		want := chat.Server
		if same {
			want = to.Server
		}
		if chat.Server == types.GroupServer {
			switch info.AddressingMode {
			case types.AddressingModeLID:
				want = types.HiddenUserServer
			case types.AddressingModePN:
				want = types.DefaultUserServer
			}
		}
		if want != sender.Server && (want == types.HiddenUserServer || want == types.DefaultUserServer) {
			if info.SenderAlt.Server == want {
				sender = info.SenderAlt.ToNonAD()
			} else if info.IsFromMe && cli != nil && cli.Store != nil {
				own := cli.getOwnLID()
				if want == types.DefaultUserServer {
					own = cli.getOwnID()
				}
				if !own.IsEmpty() {
					sender = own.ToNonAD()
				}
			}
		}
	}
	if !validMessageJID(sender) || chat.Server != types.NewsletterServer && !validMessageUser(sender) && !sender.IsBot() {
		return nil, errors.New("missing quote participant")
	}
	quoted, err := quotedContent(messageBody(source.Message))
	if err != nil {
		return nil, err
	}
	result := &waE2E.ContextInfo{StanzaID: new(info.ID), Participant: new(sender.String()), QuotedMessage: quoted}
	if !same {
		result.RemoteJID = new(chat.String())
	}
	return result, nil
}

func quotedContent(msg *waE2E.Message) (*waE2E.Message, error) {
	if msg.GetConversation() != "" {
		return &waE2E.Message{Conversation: new(msg.GetConversation())}, nil
	}
	src := contentContext(msg)
	if src == nil || !validMentions(*src) || isViewOnceContent(msg) {
		return nil, errors.New("unsupported quote or invalid mentions")
	}
	var ctx *waE2E.ContextInfo
	if len((*src).GetMentionedJID()) > 0 || len((*src).GetGroupMentions()) > 0 {
		ctx = &waE2E.ContextInfo{MentionedJID: (*src).MentionedJID, GroupMentions: (*src).GroupMentions}
	}
	q := &waE2E.Message{}
	switch {
	case msg.ExtendedTextMessage != nil:
		t := msg.ExtendedTextMessage
		if t.GetText() == "" {
			return nil, errors.New("empty quote text")
		}
		if ctx == nil && t.GetMatchedText() == "" && t.BackgroundArgb == nil {
			q.Conversation = t.Text
			break
		}
		q.ExtendedTextMessage = &waE2E.ExtendedTextMessage{
			Text: t.Text, MatchedText: t.MatchedText, Description: t.Description,
			Title: t.Title, JPEGThumbnail: t.JPEGThumbnail, PreviewType: t.PreviewType,
			MediaKey: t.MediaKey, MediaKeyTimestamp: t.MediaKeyTimestamp, ThumbnailDirectPath: t.ThumbnailDirectPath,
			ThumbnailSHA256: t.ThumbnailSHA256, ThumbnailEncSHA256: t.ThumbnailEncSHA256, ThumbnailWidth: t.ThumbnailWidth,
			ThumbnailHeight: t.ThumbnailHeight, BackgroundArgb: t.BackgroundArgb, Font: t.Font,
			ContextInfo: ctx,
		}
	case msg.ImageMessage != nil:
		i := msg.ImageMessage
		q.ImageMessage = &waE2E.ImageMessage{
			URL: i.URL, Mimetype: i.Mimetype, Caption: i.Caption,
			DirectPath: i.DirectPath, FileSHA256: i.FileSHA256, FileEncSHA256: i.FileEncSHA256,
			Height: i.Height, Width: i.Width, FileLength: i.FileLength,
			MediaKey: i.MediaKey, MediaKeyTimestamp: i.MediaKeyTimestamp, JPEGThumbnail: i.JPEGThumbnail,
			Annotations: i.Annotations, ContextInfo: ctx,
		}
	case msg.VideoMessage != nil || msg.PtvMessage != nil:
		v := msg.VideoMessage
		if v == nil {
			v = msg.PtvMessage
		}
		video := &waE2E.VideoMessage{
			URL: v.URL, Mimetype: v.Mimetype, Caption: v.Caption,
			DirectPath: v.DirectPath, FileSHA256: v.FileSHA256, FileEncSHA256: v.FileEncSHA256,
			Height: v.Height, Width: v.Width, FileLength: v.FileLength,
			MediaKey: v.MediaKey, MediaKeyTimestamp: v.MediaKeyTimestamp, JPEGThumbnail: v.JPEGThumbnail,
			Annotations: v.Annotations, Seconds: v.Seconds, GifPlayback: v.GifPlayback,
			GifAttribution: v.GifAttribution, AccessibilityLabel: v.AccessibilityLabel, StreamingSidecar: v.StreamingSidecar,
			ContextInfo: ctx,
		}
		if msg.VideoMessage != nil {
			q.VideoMessage = video
		} else {
			q.PtvMessage = video
		}
	case msg.AudioMessage != nil:
		a := msg.AudioMessage
		q.AudioMessage = &waE2E.AudioMessage{
			URL: a.URL, Mimetype: a.Mimetype, DirectPath: a.DirectPath,
			FileSHA256: a.FileSHA256, FileEncSHA256: a.FileEncSHA256, FileLength: a.FileLength,
			MediaKey: a.MediaKey, MediaKeyTimestamp: a.MediaKeyTimestamp, Seconds: a.Seconds,
			PTT: a.PTT, StreamingSidecar: a.StreamingSidecar,
			ContextInfo: ctx,
		}
		if len(a.Waveform) >= 64 && len(a.Waveform) <= 192 {
			q.AudioMessage.Waveform = a.Waveform
		}
	case msg.DocumentMessage != nil:
		d := msg.DocumentMessage
		q.DocumentMessage = &waE2E.DocumentMessage{
			URL: d.URL, Mimetype: d.Mimetype, DirectPath: d.DirectPath,
			FileSHA256: d.FileSHA256, FileEncSHA256: d.FileEncSHA256, FileLength: d.FileLength,
			MediaKey: d.MediaKey, MediaKeyTimestamp: d.MediaKeyTimestamp, Caption: d.Caption,
			PageCount: d.PageCount, ContactVcard: d.ContactVcard, JPEGThumbnail: d.JPEGThumbnail,
			ContextInfo: ctx,
		}
	case msg.LocationMessage != nil:
		l := msg.LocationMessage
		q.LocationMessage = &waE2E.LocationMessage{
			DegreesLatitude: l.DegreesLatitude, DegreesLongitude: l.DegreesLongitude, Name: l.Name,
			Address: l.Address, URL: l.URL, JPEGThumbnail: l.JPEGThumbnail,
			ContextInfo: ctx,
		}
	case msg.ContactMessage != nil:
		c := msg.ContactMessage
		q.ContactMessage = &waE2E.ContactMessage{DisplayName: c.DisplayName, Vcard: c.Vcard, ContextInfo: ctx}
	default:
		for _, pair := range []struct {
			src *waE2E.PollCreationMessage
			dst **waE2E.PollCreationMessage
		}{
			{msg.PollCreationMessage, &q.PollCreationMessage},
			{msg.PollCreationMessageV2, &q.PollCreationMessageV2},
			{msg.PollCreationMessageV3, &q.PollCreationMessageV3},
			{msg.PollCreationMessageV6, &q.PollCreationMessageV6},
		} {
			if pair.src != nil && pair.src.GetName() != "" {
				*pair.dst = &waE2E.PollCreationMessage{Name: pair.src.Name, ContextInfo: ctx}
				break
			}
		}
		if !singlePayload(q) {
			return nil, errors.New("invalid quoted poll")
		}
	}
	return proto.CloneOf(q), nil
}

func isViewOnceContent(msg *waE2E.Message) bool {
	return msg.GetImageMessage().GetViewOnce() || msg.GetVideoMessage().GetViewOnce() || msg.GetPtvMessage().GetViewOnce() || msg.GetAudioMessage().GetViewOnce() || msg.GetExtendedTextMessage().GetViewOnce()
}
