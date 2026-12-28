// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"errors"
	"math"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/proto/waWeb"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

// DisappearingSetting describes the destination chat's current setting.
// A zero duration turns the timer off. UpdatedAt and Mode are optional.
type DisappearingSetting struct {
	Duration  time.Duration
	UpdatedAt time.Time
	Mode      *waE2E.DisappearingMode
}

// WithDisappearingSetting returns a copy of ctx with the supplied timer and
// provenance. A disabled timer can still have a setting timestamp.
func WithDisappearingSetting(ctx *waE2E.ContextInfo, setting DisappearingSetting) (*waE2E.ContextInfo, error) {
	if setting.Duration < 0 || setting.Duration%time.Second != 0 || setting.Duration/time.Second > math.MaxUint32 || (!setting.UpdatedAt.IsZero() && setting.UpdatedAt.Unix() <= 0) {
		return nil, errors.New("invalid disappearing setting")
	}
	if mode := setting.Mode; mode != nil {
		_, initOK := waE2E.DisappearingMode_Initiator_name[int32(mode.GetInitiator())]
		_, triggerOK := waE2E.DisappearingMode_Trigger_name[int32(mode.GetTrigger())]
		if !initOK || !triggerOK || mode.Initiator == nil && mode.Trigger == nil {
			return nil, errors.New("invalid disappearing mode")
		}
	}
	out := proto.CloneOf(ctx)
	if out == nil {
		out = &waE2E.ContextInfo{}
	}
	out.Expiration = nil
	out.AfterReadDuration = nil
	out.EphemeralSettingTimestamp = nil
	out.EphemeralSharedSecret = nil
	out.DisappearingMode = proto.CloneOf(setting.Mode)
	if setting.Duration > 0 {
		out.Expiration = new(uint32(setting.Duration / time.Second))
	}
	if !setting.UpdatedAt.IsZero() {
		out.EphemeralSettingTimestamp = new(setting.UpdatedAt.Unix())
	}
	return out, nil
}

// CanForwardMessage checks the source fields available in an event. It supports
// text, uploaded chat media, contacts and static locations. The caller still
// needs to check chat permissions and media availability.
func CanForwardMessage(source *events.Message) bool {
	return forwardableBody(source) != nil
}

func forwardableBody(source *events.Message) *waE2E.Message {
	if source == nil || source.IsViewOnce || source.IsAssociatedChild || source.IsEdit || source.IsBotInvoke ||
		!validMessageJID(source.Info.Chat) || source.Info.Chat.Server == types.BroadcastServer || source.Info.IsGroupStatus || source.Info.IsNewsletterStatus ||
		source.Message.GetMessageContextInfo().GetMessageAssociation() != nil {
		return nil
	}
	msg := messageBody(source.Message)
	if msg == nil || isViewOnceContent(msg) || msg.GetMessageContextInfo().GetMessageAssociation() != nil {
		return nil
	}
	if source.Info.Chat.Server == types.NewsletterServer && (source.Info.ServerID < 0 || source.Info.ServerID > math.MaxInt32) {
		return nil
	}
	if msg.GetConversation() != "" {
		return msg
	}
	ctx := contentContext(msg)
	if ctx == nil || !validMentions(*ctx) || (*ctx).GetIsQuestion() || (*ctx).GetQuestionReplyQuotedMessage() != nil || (*ctx).GetExternalAdReply() != nil {
		return nil
	}
	if n := (*ctx).GetForwardedNewsletterMessageInfo(); n != nil {
		jid, err := types.ParseJID(n.GetNewsletterJID())
		if err != nil || jid.Server != types.NewsletterServer || !validMessageJID(jid) || jid.ToNonAD().String() != n.GetNewsletterJID() || n.GetServerMessageID() < 0 {
			return nil
		}
	}
	switch {
	case msg.ExtendedTextMessage.GetText() != "", msg.ContactMessage.GetVcard() != "":
		return msg
	case msg.LocationMessage != nil:
		l := msg.LocationMessage
		if !l.GetIsLive() && l.DegreesLatitude != nil && l.DegreesLongitude != nil && math.Abs(l.GetDegreesLatitude()) <= 90 && math.Abs(l.GetDegreesLongitude()) <= 180 {
			return msg
		}
		return nil
	}
	// Channel media needs a new encrypted upload. A pending outgoing upload
	// cannot be reused, even if it already has a direct path.
	if source.Info.Chat.Server == types.NewsletterServer {
		return nil
	}
	if web := source.SourceWebMsg; source.Info.IsFromMe && web != nil && web.Status != nil {
		if web.GetStatus() < waWeb.WebMessageInfo_SERVER_ACK || web.GetStatus() > waWeb.WebMessageInfo_PLAYED {
			return nil
		}
	}
	var media interface {
		GetDirectPath() string
		GetURL() string
		GetMediaKey() []byte
	}
	switch {
	case msg.ImageMessage != nil:
		media = msg.ImageMessage
	case msg.VideoMessage != nil:
		media = msg.VideoMessage
	case msg.PtvMessage != nil && source.Info.IsFromMe:
		media = msg.PtvMessage
	case msg.AudioMessage != nil:
		media = msg.AudioMessage
	case msg.DocumentMessage != nil:
		media = msg.DocumentMessage
	default:
		return nil
	}
	if len(media.GetMediaKey()) != 32 || media.GetDirectPath() == "" && media.GetURL() == "" {
		return nil
	}
	return msg
}

// BuildForward makes an independent copy for an ordinary chat, dropping the
// original reply, message secret and timer. Pass nil for an unset timer.
func BuildForward(source *events.Message, setting *DisappearingSetting) (*waE2E.Message, error) {
	msg := forwardableBody(source)
	if msg == nil {
		return nil, errors.New("message cannot be forwarded")
	}
	var old *waE2E.ContextInfo
	if p := contentContext(msg); p != nil {
		old = *p
	}
	ctx := &waE2E.ContextInfo{}
	if setting != nil {
		var err error
		ctx, err = WithDisappearingSetting(nil, *setting)
		if err != nil {
			return nil, err
		}
	}
	ctx.ForwardedNewsletterMessageInfo = proto.CloneOf(old.GetForwardedNewsletterMessageInfo())
	if source.Info.Chat.Server == types.NewsletterServer && ctx.ForwardedNewsletterMessageInfo == nil {
		n := &waE2E.ContextInfo_ForwardedNewsletterMessageInfo{NewsletterJID: new(source.Info.Chat.String())}
		if id := source.Info.ServerID; id > 0 && id <= math.MaxInt32 {
			n.ServerMessageID = new(int32(id))
		}
		ctx.ForwardedNewsletterMessageInfo = n
	}
	display := !source.Info.IsFromMe || old.GetIsForwarded() || ctx.ForwardedNewsletterMessageInfo != nil
	for _, jid := range old.GetMentionedJID() {
		j, _ := types.ParseJID(jid)
		if j.IsBot() {
			display = true
			break
		}
	}
	score := old.GetForwardingScore()
	if old.GetIsForwarded() && old.ForwardingScore == nil {
		score = 1
	}
	if display {
		ctx.IsForwarded = new(true)
		if score < 5 {
			score++
		}
	}
	if score >= 5 {
		score = 127
	}
	if score > 0 {
		ctx.ForwardingScore = new(score)
	}
	if msg.Conversation != nil {
		if proto.Size(ctx) == 0 {
			return &waE2E.Message{Conversation: new(msg.GetConversation())}, nil
		}
		return &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: new(msg.GetConversation()), ContextInfo: ctx}}, nil
	}
	out := proto.CloneOf(msg)
	out.MessageContextInfo = nil
	dest := contentContext(out)
	if *dest != nil {
		ctx.MentionedJID = (*dest).MentionedJID
		ctx.GroupMentions = (*dest).GroupMentions
	}
	*dest = ctx
	return wrapContent(out, len(ctx.GroupMentions) > 0), nil
}
