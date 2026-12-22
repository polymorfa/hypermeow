// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	cryptoRand "crypto/rand"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/util/gcmutil"
)

const (
	scheduledMsgMetaType      = "scheduled_message"
	scheduledRevealKeyBytes   = 32
	scheduledRevealIVBytes    = 12
	scheduledMsgSecretBytes   = 32
	scheduledMsgLimitNackCode = 419
)

type preparedScheduledMessage struct {
	wrapped        *waE2E.Message
	innerPlaintext []byte
	revealKeyID    string
	revealKey      []byte
	stanzaType     string
	mediaType      string
}

type unscheduleSendParams struct {
	targetID    types.MessageID
	revealKeyID string
}

func validateScheduledChat(to types.JID) error {
	if to.Device > 0 {
		return ErrRecipientADJID
	}
	if (to.Server != types.DefaultUserServer && to.Server != types.HiddenUserServer && to.Server != types.GroupServer) || to.IsBot() {
		return fmt.Errorf("%w: only individual and group chats are supported", ErrScheduledMessageUnsupported)
	}
	return nil
}

func singleContentField(msg *waE2E.Message) (protoreflect.FieldDescriptor, error) {
	var found protoreflect.FieldDescriptor
	count := 0
	msg.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		if fd.Name() == "messageContextInfo" {
			return true
		}
		found = fd
		count++
		return count <= 1
	})
	if count != 1 {
		return nil, fmt.Errorf("%w: only text, image or video messages can be scheduled", ErrScheduledMessageUnsupported)
	}
	return found, nil
}

func validateSchedulableMessage(msg *waE2E.Message) error {
	if msg == nil {
		return fmt.Errorf("%w: message is empty", ErrScheduledMessageUnsupported)
	}
	if msg.ViewOnceMessage != nil || msg.ViewOnceMessageV2 != nil || msg.ViewOnceMessageV2Extension != nil {
		return fmt.Errorf("%w: view-once media cannot be scheduled", ErrScheduledMessageUnsupported)
	}
	fd, err := singleContentField(msg)
	if err != nil {
		return err
	}
	leaf := msg
	if fd.Name() == "ephemeralMessage" {
		inner := msg.GetEphemeralMessage().GetMessage()
		if inner == nil {
			return fmt.Errorf("%w: message is empty", ErrScheduledMessageUnsupported)
		}
		if inner.ViewOnceMessage != nil || inner.ViewOnceMessageV2 != nil || inner.ViewOnceMessageV2Extension != nil {
			return fmt.Errorf("%w: view-once media cannot be scheduled", ErrScheduledMessageUnsupported)
		}
		fd, err = singleContentField(inner)
		if err != nil {
			return err
		}
		leaf = inner
	}
	switch fd.Name() {
	case "conversation":
		if strings.TrimSpace(leaf.GetConversation()) == "" {
			return fmt.Errorf("%w: scheduled text cannot be empty", ErrScheduledMessageUnsupported)
		}
		return nil
	case "extendedTextMessage":
		if strings.TrimSpace(leaf.GetExtendedTextMessage().GetText()) == "" {
			return fmt.Errorf("%w: scheduled text cannot be empty", ErrScheduledMessageUnsupported)
		}
		return nil
	case "imageMessage":
		if leaf.GetImageMessage().GetViewOnce() {
			return fmt.Errorf("%w: view-once media cannot be scheduled", ErrScheduledMessageUnsupported)
		}
		return nil
	case "videoMessage":
		if leaf.GetVideoMessage().GetViewOnce() {
			return fmt.Errorf("%w: view-once media cannot be scheduled", ErrScheduledMessageUnsupported)
		}
		return nil
	default:
		return fmt.Errorf("%w: only text, image or video messages can be scheduled", ErrScheduledMessageUnsupported)
	}
}

func prepareScheduledMessage(original *waE2E.Message, revealKeyID string) (*preparedScheduledMessage, error) {
	stanzaType := getTypeFromMessage(original)
	mediaType := getMediaTypeFromMessage(original)

	inner := proto.Clone(original).(*waE2E.Message)
	var secret []byte
	if existing := inner.GetMessageContextInfo().GetMessageSecret(); len(existing) > 0 {
		secret = bytes.Clone(existing)
	} else {
		secret = make([]byte, scheduledMsgSecretBytes)
		if _, err := io.ReadFull(cryptoRand.Reader, secret); err != nil {
			return nil, fmt.Errorf("failed to generate scheduled message secret: %w", err)
		}
	}
	if inner.MessageContextInfo == nil {
		inner.MessageContextInfo = &waE2E.MessageContextInfo{}
	}
	inner.MessageContextInfo.MessageSecret = secret

	innerPlaintext, err := proto.Marshal(inner)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal scheduled message: %w", err)
	}

	revealKey := make([]byte, scheduledRevealKeyBytes)
	if _, err = io.ReadFull(cryptoRand.Reader, revealKey); err != nil {
		return nil, fmt.Errorf("failed to generate reveal key: %w", err)
	}
	encIV := make([]byte, scheduledRevealIVBytes)
	if _, err = io.ReadFull(cryptoRand.Reader, encIV); err != nil {
		clear(revealKey)
		return nil, fmt.Errorf("failed to generate reveal IV: %w", err)
	}

	encPayload, err := gcmutil.Encrypt(revealKey, encIV, innerPlaintext, nil)
	if err != nil {
		clear(revealKey)
		return nil, fmt.Errorf("failed to encrypt scheduled message: %w", err)
	}

	if revealKeyID == "" {
		revealKeyID = uuid.NewString()
	}
	wrapped := &waE2E.Message{
		ConditionalRevealMessage: &waE2E.ConditionalRevealMessage{
			EncPayload:                   encPayload,
			EncIV:                        encIV,
			ConditionalRevealMessageType: waE2E.ConditionalRevealMessage_SCHEDULED_MESSAGE.Enum(),
			RevealKeyID:                  proto.String(revealKeyID),
		},
		MessageContextInfo: &waE2E.MessageContextInfo{
			MessageSecret: bytes.Clone(secret),
		},
	}

	return &preparedScheduledMessage{
		wrapped:        wrapped,
		innerPlaintext: innerPlaintext,
		revealKeyID:    revealKeyID,
		revealKey:      revealKey,
		stanzaType:     stanzaType,
		mediaType:      mediaType,
	}, nil
}

func mergeScheduledMetaNode(metaNode *waBinary.Node, revealKeyID string, scheduledAt time.Time, revealKey []byte) *waBinary.Node {
	if metaNode == nil {
		metaNode = &waBinary.Node{
			Tag:   "meta",
			Attrs: waBinary.Attrs{},
		}
	} else if metaNode.Attrs == nil {
		metaNode.Attrs = waBinary.Attrs{}
	}
	metaNode.Attrs["type"] = scheduledMsgMetaType
	if !scheduledAt.IsZero() {
		metaNode.Attrs["st"] = strconv.FormatInt(scheduledAt.Unix(), 10)
	}
	keyNode := waBinary.Node{
		Tag:   "key",
		Attrs: waBinary.Attrs{"rkid": revealKeyID},
	}
	if len(revealKey) > 0 {
		keyNode.Content = revealKey
	}
	metaNode.Content = append(metaNode.GetChildren(), keyNode)
	return metaNode
}

func buildUnscheduleMessage(chat, ownID types.JID, targetID types.MessageID) *waE2E.Message {
	key := &waCommon.MessageKey{
		RemoteJID: proto.String(chat.String()),
		FromMe:    proto.Bool(true),
		ID:        proto.String(targetID),
	}
	if chat.Server == types.GroupServer {
		key.Participant = proto.String(ownID.ToNonAD().String())
	}
	return &waE2E.Message{
		ProtocolMessage: &waE2E.ProtocolMessage{
			Key:  key,
			Type: waE2E.ProtocolMessage_MESSAGE_UNSCHEDULE.Enum(),
		},
	}
}

// UnscheduleMessage cancels a previously scheduled message before it is revealed.
//
// chat is the individual or group chat where the message was scheduled, messageID is
// the original scheduled message's ID, and revealKeyID is the RevealKeyID returned by
// SendMessage when scheduling it.
func (cli *Client) UnscheduleMessage(
	ctx context.Context,
	chat types.JID,
	messageID types.MessageID,
	revealKeyID string,
	extra ...SendRequestExtra,
) (SendResponse, error) {
	if cli == nil {
		return SendResponse{}, ErrClientIsNil
	}
	if cli.isRemoteSignal() {
		return SendResponse{}, fmt.Errorf("UnscheduleMessage: %w; use SendPrebuiltStanza", ErrRemoteSignalUnsupported)
	}
	var req SendRequestExtra
	if len(extra) > 1 {
		return SendResponse{}, errors.New("only one extra parameter may be provided to UnscheduleMessage")
	} else if len(extra) == 1 {
		req = extra[0]
	}
	if messageID == "" {
		return SendResponse{}, fmt.Errorf("%w: scheduled message ID is required", ErrScheduledMessageUnsupported)
	}
	if strings.TrimSpace(revealKeyID) == "" {
		return SendResponse{}, fmt.Errorf("%w: reveal key ID is required", ErrScheduledMessageUnsupported)
	}
	if err := validateScheduledChat(chat); err != nil {
		return SendResponse{}, err
	}
	if !req.ScheduledAt.IsZero() || req.RevealKeyID != "" || req.Peer || !req.InlineBotJID.IsEmpty() || req.GuardedSend != nil || req.MediaHandle != "" {
		return SendResponse{}, fmt.Errorf("%w: incompatible send options for unscheduling", ErrScheduledMessageUnsupported)
	}
	if req.ID == messageID {
		return SendResponse{}, fmt.Errorf("%w: unschedule stanza ID must differ from scheduled message ID", ErrScheduledMessageUnsupported)
	}
	return cli.sendMessage(ctx, chat, nil, req, &unscheduleSendParams{
		targetID:    messageID,
		revealKeyID: revealKeyID,
	})
}
