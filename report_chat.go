// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

// MaxChatReportMessages is the number of messages that WhatsApp Web includes in a chat report.
const MaxChatReportMessages = 5

// ErrInvalidChatReport is returned by Client.ReportChat, before anything is sent, if the report can't be made.
var ErrInvalidChatReport = errors.New("invalid chat report")

// ChatReport is the input of Client.ReportChat.
type ChatReport struct {
	Chat    types.JID // The user or group to report.
	Subject string    // The name of the group. Required for groups, unused for users.

	// The messages to show to WhatsApp, at most MaxChatReportMessages. They must be in the chat and from someone else.
	// Can be empty.
	Messages []*events.Message
}

// ReportChat reports a user or group to WhatsApp and returns the ID of the report, which is empty if the server doesn't
// send one.
//
// The contents of the given messages are sent to WhatsApp without end-to-end encryption. No other messages are included.
// This doesn't block the user, leave the group or delete the chat.
func (cli *Client) ReportChat(ctx context.Context, report ChatReport) (string, error) {
	chat := report.Chat.ToNonAD()
	attrs := waBinary.Attrs{"jid": chat, "spam_flow": "overflow_menu_report"}
	switch chat.Server {
	case types.DefaultUserServer, types.HiddenUserServer:
	case types.GroupServer:
		if report.Subject == "" {
			return "", fmt.Errorf("%w: missing group subject", ErrInvalidChatReport)
		}
		attrs["subject"] = report.Subject
	default:
		return "", fmt.Errorf("%w: %s is not a user or group", ErrInvalidChatReport, chat)
	}
	if len(report.Messages) > MaxChatReportMessages {
		return "", fmt.Errorf("%w: more than %d messages", ErrInvalidChatReport, MaxChatReportMessages)
	}
	messages := make([]waBinary.Node, len(report.Messages))
	for i, msg := range report.Messages {
		var err error
		messages[i], err = buildReportedMessage(chat, msg)
		if err != nil {
			return "", err
		}
	}
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "spam",
		Type:      iqSet,
		To:        types.ServerJID,
		Content:   []waBinary.Node{{Tag: "spam_list", Attrs: attrs, Content: messages}},
	})
	if err != nil {
		return "", err
	}
	node, ok := resp.GetOptionalChildByTag("report")
	if !ok {
		return "", nil
	}
	return node.AttrGetter().OptionalString("id"), nil
}

func buildReportedMessage(chat types.JID, msg *events.Message) (waBinary.Node, error) {
	if msg == nil || msg.Message == nil {
		return waBinary.Node{}, fmt.Errorf("%w: missing message", ErrInvalidChatReport)
	}
	isGroup := chat.Server == types.GroupServer
	if msg.Info.IsFromMe {
		return waBinary.Node{}, fmt.Errorf("%w: message %s is from the current user", ErrInvalidChatReport, msg.Info.ID)
	} else if msg.Info.Chat.ToNonAD() != chat && (isGroup || msg.Info.IsGroup || msg.Info.SenderAlt.ToNonAD() != chat) {
		return waBinary.Node{}, fmt.Errorf("%w: message %s is not in %s", ErrInvalidChatReport, msg.Info.ID, chat)
	}
	localType, stanzaType, mediaType := getReportTypes(msg.Message)
	if localType == 0 {
		return waBinary.Node{}, fmt.Errorf("%w: message %s has an unsupported type", ErrInvalidChatReport, msg.Info.ID)
	}

	content := proto.Clone(msg.Message).(*waE2E.Message)
	// These are keys, not content. WhatsApp Web doesn't include them either.
	content.SenderKeyDistributionMessage = nil
	content.FastRatchetKeySenderKeyDistributionMessage = nil
	if content.MessageContextInfo != nil {
		content.MessageContextInfo.MessageSecret = nil
	}
	plaintext, err := proto.Marshal(content)
	if err != nil {
		return waBinary.Node{}, fmt.Errorf("failed to marshal message %s: %w", msg.Info.ID, err)
	}

	attrs := waBinary.Attrs{
		"from": msg.Info.Chat.ToNonAD(),
		"id":   msg.Info.ID,
		"t":    msg.Info.Timestamp.Unix(),
		"type": stanzaType,
	}
	if isGroup {
		attrs["participant"] = msg.Info.Sender.ToNonAD()
		attrs["participant_type"] = "original_sender"
	}
	rawAttrs := waBinary.Attrs{"v": 2, "local_message_type": localType}
	if mediaType != "" {
		rawAttrs["mediatype"] = mediaType
	}
	children := []waBinary.Node{{Tag: "raw", Attrs: rawAttrs, Content: plaintext}}
	if poll := getPollCreation(msg.Message); poll != nil {
		contentType := "text"
		if poll.GetPollContentType() == waE2E.PollContentType_IMAGE {
			contentType = "image"
		}
		children = append(children, waBinary.Node{Tag: "meta", Attrs: waBinary.Attrs{"polltype": "creation", "contenttype": contentType}})
	}
	return waBinary.Node{Tag: "message", Attrs: attrs, Content: children}, nil
}

// getReportTypes returns the local_message_type, stanza type and mediatype that WhatsApp Web uses in a report.
// The local type is zero if the message can't be reported.
func getReportTypes(msg *waE2E.Message) (localType int, stanzaType, mediaType string) {
	switch {
	case msg.ExtendedTextMessage != nil && strings.TrimSpace(msg.ExtendedTextMessage.GetMatchedText()) != "":
		return 8, "media", "url"
	case msg.Conversation != nil, msg.ExtendedTextMessage != nil:
		return 8, "text", ""
	case msg.InteractiveMessage != nil:
		return 24, "text", ""
	case getPollCreation(msg) != nil:
		return 42, "poll", ""
	case msg.EventMessage != nil:
		return 15, "media", ""
	case msg.LocationMessage != nil:
		if msg.LocationMessage.GetIsLive() {
			return 29, "media", "livelocation"
		}
		return 29, "media", "location"
	case msg.PtvMessage != nil:
		return 48, "media", "ptv"
	}
	mediaType = getMediaTypeFromMessage(msg)
	switch mediaType {
	case "image":
		localType = 23
	case "video", "gif":
		localType = 61
	case "audio":
		localType = 1
	case "ptt":
		localType = 47
	case "document":
		localType = 13
	case "sticker":
		localType = 56
	case "sticker_pack":
		localType = 57
	case "vcard":
		localType = 60
	case "list":
		localType = 27
	case "list_response":
		localType = 28
	case "buttons_response":
		localType = 6
	}
	return localType, "media", mediaType
}

func getPollCreation(msg *waE2E.Message) *waE2E.PollCreationMessage {
	for _, poll := range []*waE2E.PollCreationMessage{
		msg.PollCreationMessage, msg.PollCreationMessageV2, msg.PollCreationMessageV3, msg.PollCreationMessageV5, msg.PollCreationMessageV6,
	} {
		if poll != nil {
			return poll
		}
	}
	return nil
}
