// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"errors"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

// BuildCaptionEdit replaces an existing caption without uploading the media
// again. Only mentions from ctx are included.
func (cli *Client) BuildCaptionEdit(chat types.JID, id types.MessageID, media MediaType, caption string, ctx *waE2E.ContextInfo) (*waE2E.Message, error) {
	if (!validMessageUser(chat) && (chat.Server != types.GroupServer || !validMessageJID(chat))) || !validStanzaID(id) || caption == "" || !validMentions(ctx) {
		return nil, errors.New("invalid caption edit")
	}
	mentions := editMentions(ctx)
	msg := &waE2E.Message{}
	switch media {
	case MediaImage:
		msg.ImageMessage = &waE2E.ImageMessage{Caption: new(caption), ContextInfo: mentions}
	case MediaVideo:
		msg.VideoMessage = &waE2E.VideoMessage{Caption: new(caption), ContextInfo: mentions}
	case MediaDocument:
		msg.DocumentMessage = &waE2E.DocumentMessage{Caption: new(caption), ContextInfo: mentions}
	default:
		return nil, errors.New("unsupported caption edit type")
	}
	return cli.BuildEdit(chat.ToNonAD(), id, wrapContent(msg, len(mentions.GetGroupMentions()) > 0)), nil
}

func editMentions(ctx *waE2E.ContextInfo) *waE2E.ContextInfo {
	if len(ctx.GetMentionedJID()) == 0 && len(ctx.GetGroupMentions()) == 0 {
		return nil
	}
	return proto.CloneOf(&waE2E.ContextInfo{MentionedJID: ctx.MentionedJID, GroupMentions: ctx.GroupMentions})
}

// ApplyMessageEdit applies an ordinary text or caption edit to a copy of the
// original message. Keep the returned edit time for the next call. Use a zero
// time for the first edit. Both events must have their sender and chat set.
func ApplyMessageEdit(original, update *events.Message, latest time.Time) (*waE2E.Message, time.Time, error) {
	if original == nil || update == nil || original.IsViewOnce || !validStanzaID(original.Info.ID) || !validMessageJID(original.Info.Chat) ||
		original.Info.Chat.ToNonAD() != update.Info.Chat.ToNonAD() || !sameEditAuthor(original.Info.MessageSource, update.Info.MessageSource) {
		return nil, latest, errors.New("invalid edit source")
	}
	envelope := update.Message
	if singlePayload(envelope) && envelope.EditedMessage != nil {
		envelope = envelope.EditedMessage.Message
	}
	p := envelope.GetProtocolMessage()
	if !singlePayload(envelope) || p.GetType() != waE2E.ProtocolMessage_MESSAGE_EDIT || p.GetKey().GetID() != original.Info.ID || !p.GetKey().GetFromMe() || p.GetTimestampMS() <= 0 || p.GetTimestampMS() > 1<<53-1 {
		return nil, latest, errors.New("invalid message edit")
	}
	// A received direct message key names the recipient from the author's perspective.
	remote, err := types.ParseJID(p.Key.GetRemoteJID())
	if err != nil || !validMessageJID(remote) || remote.ToNonAD().String() != p.Key.GetRemoteJID() {
		return nil, latest, errors.New("invalid edit target chat")
	}
	if original.Info.Chat.Server == types.GroupServer || update.Info.IsFromMe {
		if remote != original.Info.Chat.ToNonAD() && remote != original.Info.RecipientAlt.ToNonAD() {
			return nil, latest, errors.New("wrong edit target chat")
		}
	} else if !validMessageUser(remote) {
		return nil, latest, errors.New("wrong edit target chat")
	}
	if participant := p.Key.GetParticipant(); participant != "" && participant != update.Info.Sender.ToNonAD().String() && participant != update.Info.SenderAlt.ToNonAD().String() {
		return nil, latest, errors.New("wrong edit target participant")
	}
	at := time.UnixMilli(p.GetTimestampMS())
	if at.Before(latest) {
		return nil, latest, errors.New("stale message edit")
	}
	if !original.Info.Timestamp.IsZero() && !update.Info.Timestamp.IsZero() && update.Info.Timestamp.Sub(original.Info.Timestamp) >= EditWindow {
		return nil, latest, errors.New("edit outside processing window")
	}
	parent, change := messageBody(original.Message), messageBody(p.EditedMessage)
	if parent == nil || change == nil || isViewOnceContent(parent) || isViewOnceContent(change) {
		return nil, latest, errors.New("invalid edit body")
	}
	var old, next *waE2E.ContextInfo
	if c := contentContext(parent); c != nil {
		old = *c
	}
	if c := contentContext(change); c != nil {
		next = *c
	}
	if old.GetIsForwarded() || !validMentions(next) {
		return nil, latest, errors.New("invalid edit context")
	}
	out := proto.CloneOf(original.Message)
	body := messageBody(out)
	switch {
	case (body.Conversation != nil || body.ExtendedTextMessage != nil) && (change.GetConversation() != "" || change.ExtendedTextMessage.GetText() != ""):
		body.Conversation = nil
		body.ExtendedTextMessage = proto.CloneOf(change.ExtendedTextMessage)
		if body.ExtendedTextMessage == nil {
			if old == nil {
				body.Conversation = new(change.GetConversation())
				return out, at, nil
			}
			body.ExtendedTextMessage = &waE2E.ExtendedTextMessage{Text: new(change.GetConversation())}
		}
	case body.ImageMessage != nil && change.ImageMessage.GetCaption() != "":
		body.ImageMessage.Caption = new(change.ImageMessage.GetCaption())
	case body.VideoMessage != nil && change.VideoMessage.GetCaption() != "":
		body.VideoMessage.Caption = new(change.VideoMessage.GetCaption())
	case body.DocumentMessage != nil && change.DocumentMessage.GetCaption() != "":
		body.DocumentMessage.Caption = new(change.DocumentMessage.GetCaption())
	default:
		return nil, latest, errors.New("edit does not match original message")
	}
	ctx := proto.CloneOf(old)
	mentions := editMentions(next)
	if ctx == nil {
		ctx = mentions
	} else {
		ctx.MentionedJID = mentions.GetMentionedJID()
		ctx.GroupMentions = mentions.GetGroupMentions()
	}
	*contentContext(body) = ctx
	return out, at, nil
}

func sameEditAuthor(a, b types.MessageSource) bool {
	if a.IsFromMe != b.IsFromMe || !validMessageUser(a.Sender) || !validMessageUser(b.Sender) {
		return false
	}
	return a.Sender.ToNonAD() == b.Sender.ToNonAD() || a.Sender.ToNonAD() == b.SenderAlt.ToNonAD() || a.SenderAlt.ToNonAD() == b.Sender.ToNonAD()
}
