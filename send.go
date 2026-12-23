// Copyright (c) 2022 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/polymorfa/libsignal-protocol-go/groups"
	"github.com/polymorfa/libsignal-protocol-go/keys/prekey"
	"github.com/polymorfa/libsignal-protocol-go/protocol"
	"github.com/polymorfa/libsignal-protocol-go/session"
	"github.com/polymorfa/libsignal-protocol-go/signalerror"
	"github.com/rs/zerolog"
	"go.mau.fi/util/random"
	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waAICommon"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

const WebMessageIDPrefix = "3EB0"

// GenerateMessageID generates a random string that can be used as a message ID on WhatsApp.
//
//	msgID := cli.GenerateMessageID()
//	cli.SendMessage(context.Background(), targetJID, &waE2E.Message{...}, whatsmeow.SendRequestExtra{ID: msgID})
func (cli *Client) GenerateMessageID() types.MessageID {
	if cli != nil && cli.MessengerConfig != nil {
		return types.MessageID(strconv.FormatInt(GenerateFacebookMessageID(), 10))
	}
	data := make([]byte, 8, 8+20+16)
	binary.BigEndian.PutUint64(data, uint64(time.Now().Unix()))
	ownID := cli.getOwnID()
	if !ownID.IsEmpty() {
		data = append(data, []byte(ownID.User)...)
		data = append(data, []byte("@c.us")...)
	}
	data = append(data, random.Bytes(16)...)
	hash := sha256.Sum256(data)
	return WebMessageIDPrefix + strings.ToUpper(hex.EncodeToString(hash[:9]))
}

func GenerateFacebookMessageID() int64 {
	const randomMask = (1 << 22) - 1
	return (time.Now().UnixMilli() << 22) | (int64(binary.BigEndian.Uint32(random.Bytes(4))) & randomMask)
}

// GenerateMessageID generates a random string that can be used as a message ID on WhatsApp.
//
//	msgID := whatsmeow.GenerateMessageID()
//	cli.SendMessage(context.Background(), targetJID, &waE2E.Message{...}, whatsmeow.SendRequestExtra{ID: msgID})
//
// Deprecated: WhatsApp web has switched to using a hash of the current timestamp, user id and random bytes. Use Client.GenerateMessageID instead.
func GenerateMessageID() types.MessageID {
	return WebMessageIDPrefix + strings.ToUpper(hex.EncodeToString(random.Bytes(8)))
}

type MessageDebugTimings struct {
	LIDFetch time.Duration
	Queue    time.Duration

	Marshal         time.Duration
	GetParticipants time.Duration
	GetDevices      time.Duration
	GroupEncrypt    time.Duration
	PeerEncrypt     time.Duration

	Send  time.Duration
	Resp  time.Duration
	Retry time.Duration
}

func (mdt MessageDebugTimings) MarshalZerologObject(evt *zerolog.Event) {
	if mdt.LIDFetch != 0 {
		evt.Dur("lid_fetch", mdt.LIDFetch)
	}
	evt.Dur("queue", mdt.Queue)
	evt.Dur("marshal", mdt.Marshal)
	if mdt.GetParticipants != 0 {
		evt.Dur("get_participants", mdt.GetParticipants)
	}
	evt.Dur("get_devices", mdt.GetDevices)
	if mdt.GroupEncrypt != 0 {
		evt.Dur("group_encrypt", mdt.GroupEncrypt)
	}
	evt.Dur("peer_encrypt", mdt.PeerEncrypt)
	evt.Dur("send", mdt.Send)
	evt.Dur("resp", mdt.Resp)
	if mdt.Retry != 0 {
		evt.Dur("retry", mdt.Retry)
	}
}

type SendResponse struct {
	// The message timestamp returned by the server
	Timestamp time.Time

	// The ID of the sent message
	ID types.MessageID

	// The server-specified ID of the sent message. Only present for newsletter messages.
	ServerID types.MessageServerID

	// Message handling duration, used for debugging
	DebugTimings MessageDebugTimings

	// The identity the message was sent with (LID or PN)
	// This is currently not reliable in all cases.
	Sender types.JID

	// PHashMismatch indicates the server acknowledged a different participant list hash.
	PHashMismatch bool

	// The chat JID the message was actually sent to.
	Chat types.JID

	// RevealKeyID identifies the reveal key for a scheduled message.
	// It is set only when SendRequestExtra.ScheduledAt was provided, and is
	// required by UnscheduleMessage to cancel the scheduled message.
	RevealKeyID string
}

func setParticipantHashMismatch(resp *SendResponse, sent, acknowledged string) bool {
	resp.PHashMismatch = acknowledged != "" && sent != acknowledged
	return resp.PHashMismatch
}

// SendRequestExtra contains the optional parameters for SendMessage.
//
// By default, optional parameters don't have to be provided at all, e.g.
//
//	cli.SendMessage(ctx, to, message)
//
// When providing optional parameters, add a single instance of this struct as the last parameter:
//
//	cli.SendMessage(ctx, to, message, whatsmeow.SendRequestExtra{...})
//
// Trying to add multiple extra parameters will return an error.
type SendRequestExtra struct {
	// GuardedSend is an optional process-local admission at the message-node handoff. It is
	// supported only for a preallocated-ID ordinary one-to-one text send. Nil keeps the
	// existing send path. See GuardedSendHooks.
	GuardedSend *GuardedSendHooks
	// The message ID to use when sending. If this is not provided, a random message ID will be generated
	ID types.MessageID
	// JID of the bot to be invoked (optional)
	InlineBotJID types.JID
	// Should the message be sent as a peer message (protocol messages to your own devices, e.g. app state key requests)
	Peer bool
	// A timeout for the send request. Unlike timeouts using the context parameter, this only applies
	// to the actual response waiting and not preparing/encrypting the message.
	// Defaults to 75 seconds. The timeout can be disabled by using a negative value.
	Timeout time.Duration
	// When sending media to newsletters, the Handle field returned by the file upload.
	MediaHandle string
	// NewsletterAIContent adds <meta><ai_content/></meta> when publishing a channel message.
	NewsletterAIContent bool

	Meta *types.MsgMetaInfo
	// use this only if you know what you are doing
	AdditionalNodes *[]waBinary.Node

	CheckPermissions bool

	// ScheduledAt schedules the message to be revealed at the given future time.
	// Only text, image and video messages (not view-once) in individual chats and
	// non-announcement groups can be scheduled.
	ScheduledAt time.Time

	// RevealKeyID sets the ID of the reveal key of a scheduled message, so that
	// it can be stored before sending. Use a new ID, such as a random UUID, for
	// each message. When empty, one is generated and returned in
	// SendResponse.RevealKeyID. It requires ScheduledAt.
	RevealKeyID string
}

// SendMessage sends the given message.
//
// This method will wait for the server to acknowledge the message before returning.
// The return value is the timestamp of the message from the server.
//
// Optional parameters like the message ID can be specified with the SendRequestExtra struct.
// Only one extra parameter is allowed, put all necessary parameters in the same struct.
//
// The message itself can contain anything you want (within the protobuf schema).
// e.g. for a simple text message, use the Conversation field:
//
//	cli.SendMessage(context.Background(), targetJID, &waE2E.Message{
//		Conversation: proto.String("Hello, World!"),
//	})
//
// Things like replies, mentioning users and the "forwarded" flag are stored in ContextInfo,
// which can be put in ExtendedTextMessage and any of the media message types.
//
// For uploading and sending media/attachments, see the Upload method.
//
// For other message types, you'll have to figure it out yourself. Looking at the protobuf schema
// in binary/proto/def.proto may be useful to find out all the allowed fields. Printing the RawMessage
// field in incoming message events to figure out what it contains is also a good way to learn how to
// send the same kind of message.
func (cli *Client) SendMessage(ctx context.Context, to types.JID, message *waE2E.Message, extra ...SendRequestExtra) (resp SendResponse, err error) {
	if cli == nil {
		err = ErrClientIsNil
		return
	}
	if cli.isRemoteSignal() {
		// The remote Signal store builds and encrypts outgoing stanzas; this
		// client only transmits them.
		err = fmt.Errorf("SendMessage: %w; use SendPrebuiltStanza", ErrRemoteSignalUnsupported)
		return
	}
	var req SendRequestExtra
	if len(extra) > 1 {
		err = errors.New("only one extra parameter may be provided to SendMessage")
		return
	} else if len(extra) == 1 {
		req = extra[0]
	}
	return cli.sendMessage(ctx, to, message, req, nil)
}

func (cli *Client) sendMessage(ctx context.Context, to types.JID, message *waE2E.Message, req SendRequestExtra, unschedule *unscheduleSendParams) (resp SendResponse, err error) {
	isScheduled := !req.ScheduledAt.IsZero()
	if req.GuardedSend != nil {
		if req.ID == "" || req.Timeout < 0 || req.GuardedSend.Admit == nil || req.GuardedSend.Entered == nil || req.Peer || !req.InlineBotJID.IsEmpty() ||
			isScheduled || unschedule != nil ||
			(to.Server != types.DefaultUserServer && to.Server != types.HiddenUserServer) || to.IsBot() ||
			!validGuardedText(message) || req.Meta != nil || req.AdditionalNodes != nil || req.MediaHandle != "" {
			err = ErrGuardedSendUnsupported
			return
		}
		hooks := *req.GuardedSend
		req.GuardedSend = &hooks
		// Library metadata (message secret, reporting token) must not leak into the caller's
		// message, or a retry after refusal would fail validGuardedText.
		message = proto.Clone(message).(*waE2E.Message)
	}
	if to.Device > 0 && !req.Peer {
		err = ErrRecipientADJID
		return
	}
	if unschedule == nil && unwrapBusinessMessage(message).GetButtonsMessage() != nil {
		err = ErrButtonsMessageUnsupported
		return
	}
	if req.RevealKeyID != "" && (!isScheduled || strings.TrimSpace(req.RevealKeyID) != req.RevealKeyID) {
		err = fmt.Errorf("%w: invalid reveal key ID", ErrScheduledMessageUnsupported)
		return
	}
	if isScheduled {
		if req.ScheduledAt.Unix() <= time.Now().Unix() {
			err = ErrScheduledTimeNotInFuture
			return
		}
		if req.Peer || !req.InlineBotJID.IsEmpty() || req.MediaHandle != "" {
			err = fmt.Errorf("%w: incompatible send options for scheduling", ErrScheduledMessageUnsupported)
			return
		}
		if err = validateScheduledChat(to); err != nil {
			return
		}
		if err = validateSchedulableMessage(message); err != nil {
			return
		}
	}
	ownID := cli.getOwnID()
	if ownID.IsEmpty() {
		err = ErrNotLoggedIn
		return
	}

	if req.Timeout == 0 {
		req.Timeout = defaultRequestTimeout
	}
	if len(req.ID) == 0 {
		req.ID = cli.GenerateMessageID()
	}
	if to.Server == types.NewsletterServer {
		// TODO somehow deduplicate this with the code in sendNewsletter?
		if message.EditedMessage != nil {
			req.ID = types.MessageID(message.GetEditedMessage().GetMessage().GetProtocolMessage().GetKey().GetID())
		} else if message.ProtocolMessage != nil && message.ProtocolMessage.GetType() == waE2E.ProtocolMessage_REVOKE {
			req.ID = types.MessageID(message.GetProtocolMessage().GetKey().GetID())
		}
	}
	resp.ID = req.ID

	isInlineBotMode := false

	if !req.InlineBotJID.IsEmpty() {
		if !req.InlineBotJID.IsBot() {
			err = ErrInvalidInlineBotID
			return
		}
		isInlineBotMode = true
	}

	isBotMode := isInlineBotMode || to.IsBot()
	needsMessageSecret := !isScheduled && unschedule == nil && (isBotMode || cli.shouldIncludeReportingToken(message) || getEventTypeFromMessage(message) == "creation")
	var extraParams nodeExtraParams
	extraParams.guardedSend = req.GuardedSend

	if needsMessageSecret {
		if message.MessageContextInfo == nil {
			message.MessageContextInfo = &waE2E.MessageContextInfo{}
		}
		if message.MessageContextInfo.MessageSecret == nil {
			message.MessageContextInfo.MessageSecret = random.Bytes(32)
		}
	}

	if isBotMode {
		if message.MessageContextInfo.BotMetadata == nil {
			personaID := "867051314767696$760019659443059"
			if to == types.MuseJID {
				personaID = "1807055946647697$1"
			}
			message.MessageContextInfo.BotMetadata = &waAICommon.BotMetadata{
				PersonaID: new(personaID),
			}
		}

		if isInlineBotMode {
			// inline mode specific code
			messageSecret := message.GetMessageContextInfo().GetMessageSecret()
			message = &waE2E.Message{
				BotInvokeMessage: &waE2E.FutureProofMessage{
					Message: &waE2E.Message{
						ExtendedTextMessage: message.ExtendedTextMessage,
						MessageContextInfo: &waE2E.MessageContextInfo{
							BotMetadata: message.MessageContextInfo.BotMetadata,
						},
					},
				},
				MessageContextInfo: message.MessageContextInfo,
			}

			botMessage := &waE2E.Message{
				BotInvokeMessage: message.BotInvokeMessage,
				MessageContextInfo: &waE2E.MessageContextInfo{
					BotMetadata:      message.MessageContextInfo.BotMetadata,
					BotMessageSecret: applyBotMessageHKDF(messageSecret),
				},
			}

			messagePlaintext, _, marshalErr := marshalMessage(req.InlineBotJID, botMessage)
			if marshalErr != nil {
				err = marshalErr
				return
			}

			var participantNodes []waBinary.Node
			participantNodes, _, err = cli.encryptMessageForDevices(ctx, []types.JID{req.InlineBotJID}, resp.ID, messagePlaintext, nil, waBinary.Attrs{})
			if err != nil {
				return
			}
			extraParams.botNode = &waBinary.Node{
				Tag:     "bot",
				Attrs:   nil,
				Content: participantNodes,
			}
		}
	}

	var groupParticipants []types.JID
	var cachedData *groupMetaCache
	if to.Server == types.GroupServer || to.Server == types.BroadcastServer {
		start := time.Now()
		if to.Server == types.GroupServer {
			cachedData, err = cli.getCachedGroupData(ctx, to)
			if err != nil {
				err = fmt.Errorf("failed to get group members: %w", err)
				return
			}
			if isScheduled && cachedData.CommunityAnnouncementGroup {
				err = fmt.Errorf("%w: announcement groups cannot schedule messages", ErrScheduledMessageUnsupported)
				return
			}
			groupParticipants = cachedData.Members
			// TODO this is fairly hacky, is there a proper way to determine which identity the message is sent with?
			if cachedData.AddressingMode == types.AddressingModeLID {
				ownID = cli.getOwnLID()
				extraParams.addressingMode = types.AddressingModeLID
			} else if cachedData.CommunityAnnouncementGroup && req.Meta != nil {
				ownID = cli.getOwnLID()
				// Why is this set to PN?
				extraParams.addressingMode = types.AddressingModePN
			}
		} else if isStatusReaction(to, message) {
			groupParticipants, ownID, err = cli.getStatusReactionRecipients(ctx, message)
			if err != nil {
				return
			}
		} else {
			groupParticipants, err = cli.getBroadcastListParticipants(ctx, to)
			if err != nil {
				err = fmt.Errorf("failed to get broadcast list members: %w", err)
				return
			}
		}
		resp.DebugTimings.GetParticipants = time.Since(start)
	} else if to.Server == types.HiddenUserServer {
		ownID = cli.getOwnLID()
		extraParams.peerRecipientPN, err = cli.Store.LIDs.GetPNForLID(ctx, to)
		if err != nil {
			cli.Log.Warnf("Failed to get peer recipient PN for %s: %v", to, err)
		}
	} else if to.Server == types.BotServer {
		ownID = cli.getOwnLID()
	} else if to.Server == types.DefaultUserServer && !req.Peer {
		start := time.Now()
		var toLID types.JID
		toLID, err = cli.ResolveLID(ctx, to)
		if err != nil {
			err = fmt.Errorf("failed to resolve LID for PN %s: %w", to, err)
			return
		}
		resp.DebugTimings.LIDFetch = time.Since(start)
		if req.GuardedSend != nil && (toLID.Server != types.HiddenUserServer || toLID.IsBot()) {
			err = fmt.Errorf("%w: resolved recipient %s", ErrGuardedSendUnsupported, toLID.Server)
			return
		}
		if (isScheduled || unschedule != nil) && (toLID.Server != types.HiddenUserServer || toLID.IsBot()) {
			err = fmt.Errorf("%w: resolved recipient %s", ErrScheduledMessageUnsupported, toLID.Server)
			return
		}
		cli.Log.Debugf("Replacing SendMessage destination with LID %s -> %s", to, toLID)
		extraParams.peerRecipientPN = to
		to = toLID
		ownID = cli.getOwnLID()
	}
	if req.Meta != nil {
		extraParams.metaNode = &waBinary.Node{
			Tag:   "meta",
			Attrs: waBinary.Attrs{},
		}
		if req.Meta.DeprecatedLIDSession != nil {
			extraParams.metaNode.Attrs["deprecated_lid_session"] = *req.Meta.DeprecatedLIDSession
		}
		if req.Meta.ThreadMessageID != "" {
			extraParams.metaNode.Attrs["thread_msg_id"] = req.Meta.ThreadMessageID
			extraParams.metaNode.Attrs["thread_msg_sender_jid"] = req.Meta.ThreadMessageSenderJID
		}
	}

	if unschedule != nil {
		message = buildUnscheduleMessage(to, ownID, unschedule.targetID)
		extraParams.metaNode = mergeScheduledMetaNode(extraParams.metaNode, unschedule.revealKeyID, time.Time{}, nil)
	} else if isScheduled {
		var prepared *preparedScheduledMessage
		prepared, err = prepareScheduledMessage(message, req.RevealKeyID)
		if err != nil {
			return
		}
		defer clear(prepared.revealKey)
		message = prepared.wrapped
		extraParams.stanzaType = prepared.stanzaType
		extraParams.mediaType = prepared.mediaType
		extraParams.reportingPlaintext = prepared.innerPlaintext
		extraParams.metaNode = mergeScheduledMetaNode(extraParams.metaNode, prepared.revealKeyID, req.ScheduledAt, prepared.revealKey)
		resp.RevealKeyID = prepared.revealKeyID
	}

	if req.AdditionalNodes != nil {
		extraParams.additionalNodes = req.AdditionalNodes
	}

	resp.Sender = ownID
	resp.Chat = to

	start := time.Now()
	// Sending multiple messages at a time can cause weird issues and makes it harder to retry safely
	// This is also required for the session prefetching that makes group sends faster
	// (everything will explode if you send a message to the same user twice in parallel)
	cli.messageSendLock.Lock()
	resp.DebugTimings.Queue = time.Since(start)
	defer cli.messageSendLock.Unlock()

	// Peer message retries aren't implemented yet. Guarded sends are never cached for retry.
	if !req.Peer && req.GuardedSend == nil {
		err = cli.addRecentMessage(ctx, to, req.ID, message, nil)
		if err != nil {
			return
		}
	}

	if message.GetMessageContextInfo().GetMessageSecret() != nil {
		err = cli.Store.MsgSecrets.PutMessageSecret(ctx, to, ownID, req.ID, message.GetMessageContextInfo().GetMessageSecret())
		if err != nil {
			cli.Log.Warnf("Failed to store message secret key for outgoing message %s: %v", req.ID, err)
		} else {
			cli.Log.Debugf("Stored message secret key for outgoing message %s", req.ID)
		}
	}

	if req.CheckPermissions && !cachedData.CanSend(ownID, message) {
		return resp, ErrNoPermissionInGroup
	}

	// Revalidate after LID resolution: a guarded send may reach only sendDM, where admission
	// runs. Any other resolved destination would bypass Admit and Entered.
	if req.GuardedSend != nil && ((to.Server != types.DefaultUserServer && to.Server != types.HiddenUserServer) || to.IsBot() || to.Device > 0) {
		err = fmt.Errorf("%w: resolved recipient %s", ErrGuardedSendUnsupported, to.Server)
		return
	}
	respChan := cli.waitResponse(req.ID)
	var phash string
	var data []byte
	switch to.Server {
	case types.GroupServer, types.BroadcastServer:
		if isStatusReaction(to, message) {
			phash, data, err = cli.sendStatusDirect(ctx, ownID, to, groupParticipants, req.ID, message, &resp.DebugTimings, extraParams)
		} else {
			phash, data, err = cli.sendGroup(ctx, ownID, to, groupParticipants, req.ID, message, &resp.DebugTimings, extraParams)
		}
	case types.DefaultUserServer, types.BotServer, types.HiddenUserServer:
		if req.Peer {
			data, err = cli.sendPeerMessage(ctx, to, req.ID, message, &resp.DebugTimings)
		} else {
			phash, data, err = cli.sendDM(ctx, ownID, to, req.ID, message, &resp.DebugTimings, extraParams)
		}
	case types.NewsletterServer:
		data, err = cli.sendNewsletterWithAIContent(ctx, to, req.ID, message, req.MediaHandle, req.NewsletterAIContent, &resp.DebugTimings)
	default:
		err = fmt.Errorf("%w %s", ErrUnknownServer, to.Server)
	}
	start = time.Now()
	if err != nil {
		cli.cancelResponse(req.ID, respChan)
		return
	}
	var respNode *waBinary.Node
	var timeoutChan <-chan time.Time
	if req.Timeout > 0 {
		timeoutChan = time.After(req.Timeout)
	} else {
		timeoutChan = make(<-chan time.Time)
	}
	select {
	case respNode = <-respChan:
	case <-timeoutChan:
		cli.cancelResponse(req.ID, respChan)
		err = ErrMessageTimedOut
		if req.GuardedSend != nil {
			err = fmt.Errorf("%w: %w", ErrGuardedSendUncertain, err)
		}
		return
	case <-ctx.Done():
		cli.cancelResponse(req.ID, respChan)
		err = ctx.Err()
		if req.GuardedSend != nil {
			err = fmt.Errorf("%w: %w", ErrGuardedSendUncertain, err)
		}
		return
	}
	resp.DebugTimings.Resp = time.Since(start)
	if isDisconnectNode(respNode) && req.GuardedSend != nil {
		// A guarded send is never resent; its outcome is uncertain.
		err = fmt.Errorf("%w: %w", ErrGuardedSendUncertain, &DisconnectedError{Action: "guarded message send"})
		return
	}
	if isDisconnectNode(respNode) {
		start = time.Now()
		respNode, err = cli.retryFrame(ctx, "message send", req.ID, data, respNode, 0)
		resp.DebugTimings.Retry = time.Since(start)
		if err != nil {
			return
		}
	}
	ag := respNode.AttrGetter()
	resp.ServerID = types.MessageServerID(ag.OptionalInt("server_id"))
	resp.Timestamp = ag.UnixTime("t")
	if errorCode := ag.Int("error"); errorCode != 0 {
		err = fmt.Errorf("%w %d", ErrServerReturnedError, errorCode)
		if isScheduled && errorCode == scheduledMsgLimitNackCode {
			err = fmt.Errorf("%w: %w", ErrScheduledMessageLimitReached, err)
		}
		if req.GuardedSend != nil {
			err = fmt.Errorf("%w: %w", ErrGuardedSendUncertain, err)
		}
	}
	expectedPHash := ag.OptionalString("phash")
	if setParticipantHashMismatch(&resp, phash, expectedPHash) {
		cli.Log.Warnf("Server returned different participant list hash (%s != %s) when sending to %s. Some devices may not have received the message.", phash, expectedPHash, to)
		cli.invalidateParticipantHashCaches(to)
	}
	return
}

func (cli *Client) SendPeerMessage(ctx context.Context, message *waE2E.Message) (SendResponse, error) {
	ownID := cli.getOwnID().ToNonAD()
	if ownID.IsEmpty() {
		return SendResponse{}, ErrNotLoggedIn
	}
	return cli.SendMessage(ctx, ownID, message, SendRequestExtra{Peer: true})
}

// RevokeMessage deletes the given message from everyone in the chat.
//
// This method will wait for the server to acknowledge the revocation message before returning.
// The return value is the timestamp of the message from the server.
//
// Deprecated: This method is deprecated in favor of BuildRevoke
func (cli *Client) RevokeMessage(ctx context.Context, chat types.JID, id types.MessageID) (SendResponse, error) {
	return cli.SendMessage(ctx, chat, cli.BuildRevoke(chat, types.EmptyJID, id))
}

// BuildMessageKey builds a MessageKey object, which is used to refer to previous messages
// for things such as replies, revocations and reactions.
func (cli *Client) BuildMessageKey(chat, sender types.JID, id types.MessageID) *waCommon.MessageKey {
	key := &waCommon.MessageKey{
		FromMe:    new(true),
		ID:        new(id),
		RemoteJID: new(chat.String()),
	}
	if !sender.IsEmpty() && sender.User != cli.getOwnID().User && sender.User != cli.getOwnLID().User {
		key.FromMe = new(false)
		if chat.Server != types.DefaultUserServer && chat.Server != types.HiddenUserServer && chat.Server != types.MessengerServer {
			key.Participant = new(sender.ToNonAD().String())
		}
	}
	return key
}

// BuildRevoke builds a message revocation message using the given variables.
// The built message can be sent normally using Client.SendMessage.
//
// To revoke your own messages, pass your JID or an empty JID as the second parameter (sender).
//
//	resp, err := cli.SendMessage(context.Background(), chat, cli.BuildRevoke(chat, types.EmptyJID, originalMessageID)
//
// To revoke someone else's messages when you are group admin, pass the message sender's JID as the second parameter.
//
//	resp, err := cli.SendMessage(context.Background(), chat, cli.BuildRevoke(chat, senderJID, originalMessageID)
func (cli *Client) BuildRevoke(chat, sender types.JID, id types.MessageID) *waE2E.Message {
	return &waE2E.Message{
		ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_REVOKE.Enum(),
			Key:  cli.BuildMessageKey(chat, sender, id),
		},
	}
}

// BuildReaction builds a message reaction message using the given variables.
// The built message can be sent normally using Client.SendMessage.
//
//	resp, err := cli.SendMessage(context.Background(), chat, cli.BuildReaction(chat, senderJID, targetMessageID, "🐈️")
//
// Note that for newsletter messages, you need to use NewsletterSendReaction instead of BuildReaction + SendMessage.
func (cli *Client) BuildReaction(chat, sender types.JID, id types.MessageID, reaction string) *waE2E.Message {
	return &waE2E.Message{
		ReactionMessage: &waE2E.ReactionMessage{
			Key:               cli.BuildMessageKey(chat, sender, id),
			Text:              new(reaction),
			SenderTimestampMS: new(time.Now().UnixMilli()),
		},
	}
}

// BuildUnavailableMessageRequest builds a message to request the user's primary device to send
// the copy of a message that this client was unable to decrypt.
//
// The built message can be sent using Client.SendPeerMessage.
// The full response will come as a ProtocolMessage with type `PEER_DATA_OPERATION_REQUEST_RESPONSE_MESSAGE`.
// The response events will also be dispatched as normal *events.Message's with UnavailableRequestID set to the request message ID.
func (cli *Client) BuildUnavailableMessageRequest(chat, sender types.JID, id string) *waE2E.Message {
	return &waE2E.Message{
		ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_PEER_DATA_OPERATION_REQUEST_MESSAGE.Enum(),
			PeerDataOperationRequestMessage: &waE2E.PeerDataOperationRequestMessage{
				PeerDataOperationRequestType: waE2E.PeerDataOperationRequestType_PLACEHOLDER_MESSAGE_RESEND.Enum(),
				PlaceholderMessageResendRequest: []*waE2E.PeerDataOperationRequestMessage_PlaceholderMessageResendRequest{{
					MessageKey: cli.BuildMessageKey(chat, sender, id),
				}},
			},
		},
	}
}

// BuildHistorySyncRequest builds a message to request additional history from the user's primary device.
//
// The built message can be sent using Client.SendPeerMessage.
// The response will come as an *events.HistorySync with type `ON_DEMAND`.
//
// The response will contain to `count` messages immediately before the given message.
// The recommended number of messages to request at a time is 50.
func (cli *Client) BuildHistorySyncRequest(lastKnownMessageInfo *types.MessageInfo, count int) *waE2E.Message {
	return &waE2E.Message{
		ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_PEER_DATA_OPERATION_REQUEST_MESSAGE.Enum(),
			PeerDataOperationRequestMessage: &waE2E.PeerDataOperationRequestMessage{
				PeerDataOperationRequestType: waE2E.PeerDataOperationRequestType_HISTORY_SYNC_ON_DEMAND.Enum(),
				HistorySyncOnDemandRequest: &waE2E.PeerDataOperationRequestMessage_HistorySyncOnDemandRequest{
					ChatJID:          new(lastKnownMessageInfo.Chat.String()),
					OldestMsgID:      new(lastKnownMessageInfo.ID),
					OldestMsgFromMe:  new(lastKnownMessageInfo.IsFromMe),
					OnDemandMsgCount: new(int32(count)),
					// Despite the field name saying "MS", this is actually supposed to contain seconds
					OldestMsgTimestampMS: new(lastKnownMessageInfo.Timestamp.Unix()),
				},
			},
		},
	}
}

// EditWindow specifies how long a message can be edited for after it was sent.
const EditWindow = 20 * time.Minute

// BuildEdit builds a message edit message using the given variables.
// The built message can be sent normally using Client.SendMessage.
//
//	resp, err := cli.SendMessage(context.Background(), chat, cli.BuildEdit(chat, originalMessageID, &waE2E.Message{
//		Conversation: proto.String("edited message"),
//	})
func (cli *Client) BuildEdit(chat types.JID, id types.MessageID, newContent *waE2E.Message) *waE2E.Message {
	return &waE2E.Message{
		EditedMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{
				ProtocolMessage: &waE2E.ProtocolMessage{
					Key: &waCommon.MessageKey{
						FromMe:    new(true),
						ID:        new(id),
						RemoteJID: new(chat.String()),
					},
					Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
					EditedMessage: newContent,
					TimestampMS:   new(time.Now().UnixMilli()),
				},
			},
		},
	}
}

const (
	DisappearingTimerOff     = time.Duration(0)
	DisappearingTimer24Hours = 24 * time.Hour
	DisappearingTimer7Days   = 7 * 24 * time.Hour
	DisappearingTimer90Days  = 90 * 24 * time.Hour
)

// ParseDisappearingTimerString parses common human-readable disappearing message timer strings into Duration values.
// If the string doesn't look like one of the allowed values (0, 24h, 7d, 90d), the second return value is false.
func ParseDisappearingTimerString(val string) (time.Duration, bool) {
	switch strings.ReplaceAll(strings.ToLower(val), " ", "") {
	case "0d", "0h", "0s", "0", "off":
		return DisappearingTimerOff, true
	case "1day", "day", "1d", "1", "24h", "24", "86400s", "86400":
		return DisappearingTimer24Hours, true
	case "1week", "week", "7d", "7", "168h", "168", "604800s", "604800":
		return DisappearingTimer7Days, true
	case "3months", "3m", "3mo", "90d", "90", "2160h", "2160", "7776000s", "7776000":
		return DisappearingTimer90Days, true
	default:
		return 0, false
	}
}

// SetDisappearingTimer sets the disappearing timer in a chat. Both private chats and groups are supported, but they're
// set with different methods.
//
// Note that while this function allows passing non-standard durations, official WhatsApp apps will ignore those,
// and in groups the server will just reject the change. You can use the DisappearingTimer<Duration> constants for convenience.
//
// In groups, the server will echo the change as a notification, so it'll show up as a *events.GroupInfo update.
func (cli *Client) SetDisappearingTimer(ctx context.Context, chat types.JID, timer time.Duration, settingTS time.Time) (err error) {
	switch chat.Server {
	case types.DefaultUserServer, types.HiddenUserServer:
		if settingTS.IsZero() {
			settingTS = time.Now()
		}
		_, err = cli.SendMessage(ctx, chat, &waE2E.Message{
			ProtocolMessage: &waE2E.ProtocolMessage{
				Type:                      waE2E.ProtocolMessage_EPHEMERAL_SETTING.Enum(),
				EphemeralExpiration:       new(uint32(timer.Seconds())),
				EphemeralSettingTimestamp: new(settingTS.Unix()),
			},
		})
	case types.GroupServer:
		if timer == 0 {
			_, err = cli.sendGroupIQ(ctx, iqSet, chat, waBinary.Node{Tag: "not_ephemeral"})
		} else {
			_, err = cli.sendGroupIQ(ctx, iqSet, chat, waBinary.Node{
				Tag: "ephemeral",
				Attrs: waBinary.Attrs{
					"expiration": strconv.Itoa(int(timer.Seconds())),
				},
			})
			if errors.Is(err, ErrIQBadRequest) {
				err = wrapIQError(ErrInvalidDisappearingTimer, err)
			}
		}
	default:
		err = fmt.Errorf("can't set disappearing time in a %s chat", chat.Server)
	}
	return
}

func participantListHashV2(participants []types.JID) string {
	participantsStrings := make([]string, len(participants))
	for i, part := range participants {
		participantsStrings[i] = part.ADString()
	}

	sort.Strings(participantsStrings)
	hash := sha256.Sum256([]byte(strings.Join(participantsStrings, "")))
	return fmt.Sprintf("2:%s", base64.RawStdEncoding.EncodeToString(hash[:6]))
}

func (cli *Client) sendNewsletter(
	ctx context.Context,
	to types.JID,
	id types.MessageID,
	message *waE2E.Message,
	mediaID string,
	timings *MessageDebugTimings,
) ([]byte, error) {
	return cli.sendNewsletterWithAIContent(ctx, to, id, message, mediaID, false, timings)
}

func (cli *Client) sendNewsletterWithAIContent(
	ctx context.Context,
	to types.JID,
	id types.MessageID,
	message *waE2E.Message,
	mediaID string,
	aiContent bool,
	timings *MessageDebugTimings,
) ([]byte, error) {
	attrs := waBinary.Attrs{
		"to":   to,
		"id":   id,
		"type": getTypeFromMessage(message),
	}
	if mediaID != "" {
		attrs["media_id"] = mediaID
	}
	if message.EditedMessage != nil {
		attrs["edit"] = string(types.EditAttributeAdminEdit)
		message = message.GetEditedMessage().GetMessage().GetProtocolMessage().GetEditedMessage()
	} else if message.ProtocolMessage != nil && message.ProtocolMessage.GetType() == waE2E.ProtocolMessage_REVOKE {
		attrs["edit"] = string(types.EditAttributeAdminRevoke)
		message = nil
	}
	start := time.Now()
	plaintext, _, err := marshalMessage(to, message)
	timings.Marshal = time.Since(start)
	if err != nil {
		return nil, err
	}
	plaintextNode := waBinary.Node{
		Tag:     "plaintext",
		Content: plaintext,
		Attrs:   waBinary.Attrs{},
	}
	if message != nil {
		if mediaType := getMediaTypeFromMessage(message); mediaType != "" {
			plaintextNode.Attrs["mediatype"] = mediaType
		}
	}
	content := []waBinary.Node{plaintextNode}
	// WhatsApp merges every meta attribute and child into one <meta>.
	var meta *waBinary.Node
	if _, isEdit := attrs["edit"]; !isEdit {
		if poll := GetPollCreation(message); poll != nil {
			pollMeta := newsletterPollMeta(poll)
			meta = &pollMeta
		}
	}
	if aiContent {
		if meta == nil {
			meta = &waBinary.Node{Tag: "meta"}
		}
		meta.Content = []waBinary.Node{{Tag: "ai_content"}}
	}
	if meta != nil {
		content = append(content, *meta)
	}
	node := waBinary.Node{
		Tag:     "message",
		Attrs:   attrs,
		Content: content,
	}
	start = time.Now()
	data, err := cli.sendNodeAndGetData(ctx, node)
	timings.Send = time.Since(start)
	if err != nil {
		return nil, fmt.Errorf("failed to send message node: %w", err)
	}
	return data, nil
}

// newsletterPollMeta describes a poll or quiz to the channel server, which can't
// tell them apart otherwise (WASmaxMessagePublishNewsletterRPC). Quizzes have
// their own polltype only in channels.
func newsletterPollMeta(poll *waE2E.PollCreationMessage) waBinary.Node {
	pollType, contentType := "creation", "text"
	if poll.GetPollType() == waE2E.PollType_QUIZ {
		pollType = "quiz_creation"
	}
	if poll.GetPollContentType() == waE2E.PollContentType_IMAGE {
		contentType = "image"
	}
	return waBinary.Node{Tag: "meta", Attrs: waBinary.Attrs{"polltype": pollType, "contenttype": contentType}}
}

type nodeExtraParams struct {
	guardedSend        *GuardedSendHooks
	botNode            *waBinary.Node
	metaNode           *waBinary.Node
	additionalNodes    *[]waBinary.Node
	addressingMode     types.AddressingMode
	peerRecipientPN    types.JID
	stanzaType         string
	mediaType          string
	reportingPlaintext []byte
}

func getStatusReactionKey(msg *waE2E.Message) (*waCommon.MessageKey, bool) {
	for range 4 {
		if msg == nil {
			return nil, false
		}
		switch {
		case msg.GetDeviceSentMessage().GetMessage() != nil:
			msg = msg.DeviceSentMessage.Message
		case msg.GetEphemeralMessage().GetMessage() != nil:
			msg = msg.EphemeralMessage.Message
		case msg.ReactionMessage != nil:
			return msg.ReactionMessage.GetKey(), true
		case msg.EncReactionMessage != nil:
			return msg.EncReactionMessage.GetTargetMessageKey(), true
		default:
			return nil, false
		}
	}
	return nil, false
}

func isStatusReaction(to types.JID, msg *waE2E.Message) bool {
	if to != types.StatusBroadcastJID {
		return false
	}
	_, ok := getStatusReactionKey(msg)
	return ok
}

// getStatusReactionRecipients returns the pairwise fanout targets for a status
// reaction (the status poster and own account, matching WAWebSendStatusReactionAction)
// and the sender identity to report.
func (cli *Client) getStatusReactionRecipients(ctx context.Context, message *waE2E.Message) ([]types.JID, types.JID, error) {
	ownPN := cli.getOwnID()
	ownLID := cli.getOwnLID()
	ownID := ownLID
	if ownID.IsEmpty() {
		ownID = ownPN
	}
	if ownID.IsEmpty() {
		return nil, types.EmptyJID, ErrNotLoggedIn
	}
	ownUser := ownID.ToNonAD()

	key, _ := getStatusReactionKey(message)
	if key == nil {
		return nil, types.EmptyJID, errors.New("status reaction message is missing reaction key")
	}

	var poster types.JID
	if rawParticipant := key.GetParticipant(); rawParticipant != "" {
		parsed, err := types.ParseJID(rawParticipant)
		if err != nil {
			return nil, types.EmptyJID, fmt.Errorf("invalid status reaction participant %q: %w", rawParticipant, err)
		}
		parsed = parsed.ToNonAD()
		if parsed.Server != types.DefaultUserServer && parsed.Server != types.HiddenUserServer {
			return nil, types.EmptyJID, fmt.Errorf("status reaction participant %s is not a user JID", parsed)
		}
		poster = parsed
	} else if !key.GetFromMe() {
		return nil, types.EmptyJID, errors.New("status reaction key is missing participant for non-self status")
	}

	// WAWebLidStatusMigrationUtils.matWidConvert: resolve PN to LID when mapped.
	if !poster.IsEmpty() && poster.Server == types.DefaultUserServer && cli.Store != nil && cli.Store.LIDs != nil {
		if lid, err := cli.Store.LIDs.GetLIDForPN(ctx, poster); err == nil && !lid.IsEmpty() {
			poster = lid.ToNonAD()
		}
	}

	isOwnPoster := poster.IsEmpty() ||
		(!ownPN.IsEmpty() && poster.User == ownPN.User && poster.Server == ownPN.Server) ||
		(!ownLID.IsEmpty() && poster.User == ownLID.User && poster.Server == ownLID.Server)
	if isOwnPoster {
		return []types.JID{ownUser}, ownID, nil
	}
	return []types.JID{poster, ownUser}, ownID, nil
}

// statusReactionMetaNode marks a status reaction as an add-on, keeping the attributes of extra.
func statusReactionMetaNode(extra *waBinary.Node) *waBinary.Node {
	meta := waBinary.Node{Tag: "meta", Attrs: waBinary.Attrs{}}
	if extra != nil {
		meta.Content = extra.Content
		maps.Copy(meta.Attrs, extra.Attrs)
	}
	meta.Attrs["content_type"] = "add_on"
	return &meta
}

// sendStatusDirect encrypts a status add-on pairwise to the target devices
// (WAWebEncryptAndSendStatusMsg.encryptAndSendStatusDirectMsg / FanoutType.GROUP_DIRECT)
// with an empty skmsg <enc> and no sender-key broadcast.
func (cli *Client) sendStatusDirect(
	ctx context.Context,
	ownID,
	to types.JID,
	participants []types.JID,
	id types.MessageID,
	message *waE2E.Message,
	timings *MessageDebugTimings,
	extraParams nodeExtraParams,
) (string, []byte, error) {
	start := time.Now()
	plaintext, dsmPlaintext, err := marshalMessage(to, message)
	timings.Marshal = time.Since(start)
	if err != nil {
		return "", nil, err
	}

	extraParams.metaNode = statusReactionMetaNode(extraParams.metaNode)
	node, allDevices, err := cli.prepareMessageNode(
		ctx, to, id, message, participants, plaintext, dsmPlaintext, timings, extraParams,
	)
	if err != nil {
		return "", nil, err
	}
	phash := participantListHashV2(allDevices)

	node.Content = append(node.GetChildren(), waBinary.Node{
		Tag:   "enc",
		Attrs: waBinary.Attrs{"v": "2", "type": "skmsg"},
	})
	if cli.shouldIncludeReportingToken(message) && message.GetMessageContextInfo().GetMessageSecret() != nil {
		node.Content = append(node.GetChildren(), cli.getMessageReportingToken(plaintext, message, ownID, to, id))
	}

	start = time.Now()
	data, err := cli.sendNodeAndGetData(ctx, *node)
	timings.Send = time.Since(start)
	if err != nil {
		return "", nil, fmt.Errorf("failed to send message node: %w", err)
	}
	return phash, data, nil
}

func (cli *Client) sendGroup(
	ctx context.Context,
	ownID,
	to types.JID,
	participants []types.JID,
	id types.MessageID,
	message *waE2E.Message,
	timings *MessageDebugTimings,
	extraParams nodeExtraParams,
) (string, []byte, error) {
	if cli.isShadow() {
		// A shadow would otherwise mint a sender key into the seeded snapshot.
		return "", nil, ErrShadowGroupUnsupported
	}
	start := time.Now()
	plaintext, _, err := marshalMessage(to, message)
	timings.Marshal = time.Since(start)
	if err != nil {
		return "", nil, err
	}

	start = time.Now()
	builder := groups.NewGroupSessionBuilder(cli.Store, pbSerializer)
	senderKeyName := protocol.NewSenderKeyName(to.String(), cli.getOwnLID().SignalAddress())
	signalSKDMessage, err := builder.Create(ctx, senderKeyName)
	if err != nil {
		return "", nil, fmt.Errorf("failed to create sender key distribution message to send %s to %s: %w", id, to, err)
	}
	skdMessage := &waE2E.Message{
		SenderKeyDistributionMessage: &waE2E.SenderKeyDistributionMessage{
			GroupID:                             new(to.String()),
			AxolotlSenderKeyDistributionMessage: signalSKDMessage.Serialize(),
		},
	}
	skdPlaintext, err := proto.Marshal(skdMessage)
	if err != nil {
		return "", nil, fmt.Errorf("failed to marshal sender key distribution message to send %s to %s: %w", id, to, err)
	}

	cipher := groups.NewGroupCipher(builder, senderKeyName, cli.Store)
	encrypted, err := cipher.Encrypt(ctx, padMessage(plaintext))
	if err != nil {
		return "", nil, fmt.Errorf("failed to encrypt group message to send %s to %s: %w", id, to, err)
	}
	ciphertext := encrypted.SignedSerialize()
	timings.GroupEncrypt = time.Since(start)

	node, allDevices, err := cli.prepareMessageNode(
		ctx, to, id, message, participants, skdPlaintext, nil, timings, extraParams,
	)
	if err != nil {
		return "", nil, err
	}

	phash := participantListHashV2(allDevices)
	node.Attrs["phash"] = phash
	skMsg := waBinary.Node{
		Tag:     "enc",
		Content: ciphertext,
		Attrs:   waBinary.Attrs{"v": "2", "type": "skmsg"},
	}
	mediaType := extraParams.mediaType
	if mediaType == "" {
		mediaType = getMediaTypeFromMessage(message)
	}
	if mediaType != "" {
		skMsg.Attrs["mediatype"] = mediaType
	}
	if shouldHideDecryptFail(message) {
		skMsg.Attrs["decrypt-fail"] = string(events.DecryptFailHide)
	}
	if message.GetConditionalRevealMessage() != nil || message.GetProtocolMessage().GetType() == waE2E.ProtocolMessage_MESSAGE_UNSCHEDULE {
		skMsg.Attrs["decrypt-fail"] = string(events.DecryptFailHide)
	}
	if isGroupMemberLabelChange(message) {
		skMsg.Attrs["decrypt-fail"] = string(events.DecryptFailHide)
	}
	node.Content = append(node.GetChildren(), skMsg)
	if cli.shouldIncludeReportingToken(message) && message.GetMessageContextInfo().GetMessageSecret() != nil {
		reportingPlaintext := plaintext
		if len(extraParams.reportingPlaintext) > 0 {
			reportingPlaintext = extraParams.reportingPlaintext
		}
		node.Content = append(node.GetChildren(), cli.getMessageReportingToken(reportingPlaintext, message, ownID, to, id))
	}

	start = time.Now()
	data, err := cli.sendNodeAndGetData(ctx, *node)
	timings.Send = time.Since(start)
	if err != nil {
		return "", nil, fmt.Errorf("failed to send message node: %w", err)
	}
	return phash, data, nil
}

func (cli *Client) sendPeerMessage(
	ctx context.Context,
	to types.JID,
	id types.MessageID,
	message *waE2E.Message,
	timings *MessageDebugTimings,
) ([]byte, error) {
	node, err := cli.preparePeerMessageNode(ctx, to, id, message, timings)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	data, err := cli.sendNodeAndGetData(ctx, *node)
	timings.Send = time.Since(start)
	if err != nil {
		return nil, fmt.Errorf("failed to send message node: %w", err)
	}
	return data, nil
}

func (cli *Client) sendDM(
	ctx context.Context,
	ownID,
	to types.JID,
	id types.MessageID,
	message *waE2E.Message,
	timings *MessageDebugTimings,
	extraParams nodeExtraParams,
) (string, []byte, error) {
	start := time.Now()
	messagePlaintext, deviceSentMessagePlaintext, err := marshalMessage(to, message)
	timings.Marshal = time.Since(start)
	if err != nil {
		return "", nil, err
	}

	recipientPlaintext := messagePlaintext
	if to == types.MuseJID {
		recipientPlaintext, err = cli.encryptWASAMessage(ctx, to, id, message)
		if err != nil {
			return "", nil, err
		}
	}
	node, allDevices, err := cli.prepareMessageNode(
		ctx, to, id, message, []types.JID{to, ownID.ToNonAD()},
		recipientPlaintext, deviceSentMessagePlaintext, timings, extraParams,
	)
	if err != nil {
		return "", nil, err
	}
	phash := participantListHashV2(allDevices)

	if cli.shouldIncludeReportingToken(message) && message.GetMessageContextInfo().GetMessageSecret() != nil {
		reportingPlaintext := messagePlaintext
		if len(extraParams.reportingPlaintext) > 0 {
			reportingPlaintext = extraParams.reportingPlaintext
		}
		node.Content = append(node.GetChildren(), cli.getMessageReportingToken(reportingPlaintext, message, ownID, to, id))
	}

	tcTokenBytes, tcErr := cli.ensureTCToken(ctx, to)
	if tcErr != nil {
		cli.Log.Warnf("Failed to get privacy token for %s: %v", to, tcErr)
	}
	if len(tcTokenBytes) > 0 {
		node.Content = append(node.GetChildren(), waBinary.Node{
			Tag:     "tctoken",
			Content: tcTokenBytes,
		})
	} else if csToken := cli.generateCsToken(ctx, to); len(csToken) > 0 {
		node.Content = append(node.GetChildren(), waBinary.Node{
			Tag:     "cstoken",
			Content: csToken,
		})
	}

	start = time.Now()
	data, err := cli.sendGuardedMessageNode(ctx, *node, id, extraParams.guardedSend)
	timings.Send = time.Since(start)
	if err != nil {
		return "", nil, fmt.Errorf("failed to send message node: %w", err)
	}

	storageJID := cli.resolveTCTokenStorageLID(ctx, to)
	if shouldSendTCTokenInChatAction(to) && shouldSendNewTCToken(cli.getTCTokenSenderTS(storageJID)) {
		go cli.issuePrivacyTokenAndSave(storageJID, time.Now())
	}

	return phash, data, nil
}

func getTypeFromMessage(msg *waE2E.Message) string {
	switch {
	case msg.GetDeviceSentMessage().GetMessage() != nil:
		return getTypeFromMessage(msg.DeviceSentMessage.Message)
	case msg.ViewOnceMessage != nil:
		return getTypeFromMessage(msg.ViewOnceMessage.Message)
	case msg.ViewOnceMessageV2 != nil:
		return getTypeFromMessage(msg.ViewOnceMessageV2.Message)
	case msg.ViewOnceMessageV2Extension != nil:
		return getTypeFromMessage(msg.ViewOnceMessageV2Extension.Message)
	case msg.LottieStickerMessage != nil:
		return getTypeFromMessage(msg.LottieStickerMessage.Message)
	case msg.EphemeralMessage != nil:
		return getTypeFromMessage(msg.EphemeralMessage.Message)
	case msg.DocumentWithCaptionMessage != nil:
		return getTypeFromMessage(msg.DocumentWithCaptionMessage.Message)
	case msg.GetAssociatedChildMessage().GetMessage() != nil:
		// WhatsApp Web derives the stanza type from the unwrapped child
		// (WAWebE2EProtoUtils typeAttributeFromProtobuf), so an HD dual-upload
		// image child is sent as media rather than text.
		return getTypeFromMessage(msg.AssociatedChildMessage.Message)
	case msg.ReactionMessage != nil, msg.EncReactionMessage != nil:
		return "reaction"
	case msg.EventMessage != nil,
		msg.EncEventResponseMessage != nil,
		msg.GetSecretEncryptedMessage().GetSecretEncType() == waE2E.SecretEncryptedMessage_EVENT_EDIT:
		return "event"
	case msg.PollCreationMessage != nil, msg.PollCreationMessageV2 != nil, msg.PollCreationMessageV3 != nil,
		msg.PollCreationMessageV5 != nil, msg.PollCreationMessageV6 != nil, msg.PollUpdateMessage != nil,
		msg.GetSecretEncryptedMessage().GetSecretEncType() == waE2E.SecretEncryptedMessage_POLL_EDIT,
		msg.GetSecretEncryptedMessage().GetSecretEncType() == waE2E.SecretEncryptedMessage_POLL_ADD_OPTION:
		// WAWebE2EProtoUtils types every poll creation version as a poll stanza
		return "poll"
	case getMediaTypeFromMessage(msg) != "":
		return "media"
	case msg.Conversation != nil, msg.ExtendedTextMessage != nil, msg.ProtocolMessage != nil:
		return "text"
	default:
		return "text"
	}
}

func getMediaTypeFromMessage(msg *waE2E.Message) string {
	switch {
	case msg.GetDeviceSentMessage().GetMessage() != nil:
		return getMediaTypeFromMessage(msg.DeviceSentMessage.Message)
	case msg.ViewOnceMessage != nil:
		return getMediaTypeFromMessage(msg.ViewOnceMessage.Message)
	case msg.ViewOnceMessageV2 != nil:
		return getMediaTypeFromMessage(msg.ViewOnceMessageV2.Message)
	case msg.ViewOnceMessageV2Extension != nil:
		return getMediaTypeFromMessage(msg.ViewOnceMessageV2Extension.Message)
	case msg.LottieStickerMessage != nil:
		return getMediaTypeFromMessage(msg.LottieStickerMessage.Message)
	case msg.EphemeralMessage != nil:
		return getMediaTypeFromMessage(msg.EphemeralMessage.Message)
	case msg.DocumentWithCaptionMessage != nil:
		return getMediaTypeFromMessage(msg.DocumentWithCaptionMessage.Message)
	case msg.GetAssociatedChildMessage().GetMessage() != nil:
		// WAWebBackendJobsCommon recurses into associatedChildMessage when
		// deriving the enc mediatype.
		return getMediaTypeFromMessage(msg.AssociatedChildMessage.Message)
	case msg.ExtendedTextMessage != nil && strings.TrimSpace(msg.ExtendedTextMessage.GetMatchedText()) != "":
		return "url"
	case msg.AlbumMessage != nil:
		return "collection"
	case msg.MusicMessage != nil:
		return "music"
	case msg.ImageMessage != nil:
		return "image"
	case msg.StickerMessage != nil:
		return "sticker"
	case msg.StickerPackMessage != nil:
		return "sticker_pack"
	case msg.DocumentMessage != nil:
		return "document"
	case msg.AudioMessage != nil:
		if msg.AudioMessage.GetPTT() {
			return "ptt"
		} else {
			return "audio"
		}
	case msg.VideoMessage != nil:
		if msg.VideoMessage.GetGifPlayback() {
			return "gif"
		} else {
			return "video"
		}
	case msg.ContactMessage != nil:
		return "vcard"
	case msg.ContactsArrayMessage != nil:
		return "contact_array"
	case msg.ListMessage != nil:
		return "list"
	case msg.ListResponseMessage != nil:
		return "list_response"
	case msg.ButtonsResponseMessage != nil:
		return "buttons_response"
	case msg.OrderMessage != nil:
		return "order"
	case msg.ProductMessage != nil:
		return "product"
	case msg.InteractiveResponseMessage != nil:
		return "native_flow_response"
	case msg.ProtocolMessage.GetType() == waE2E.ProtocolMessage_CHAT_THEME_SETTING:
		// Phones reject a theme without type="media" and this mediatype.
		return "chat_theme"
	default:
		return ""
	}
}

// getButtonTypeFromMessage selects relay business metadata after following
// ephemeral/view-once wrappers, or returns an empty string for other message forms.
func getButtonTypeFromMessage(msg *waE2E.Message) string {
	switch {
	case msg.ViewOnceMessage != nil:
		return getButtonTypeFromMessage(msg.ViewOnceMessage.Message)
	case msg.ViewOnceMessageV2 != nil:
		return getButtonTypeFromMessage(msg.ViewOnceMessageV2.Message)
	case msg.ViewOnceMessageV2Extension != nil:
		return getButtonTypeFromMessage(msg.ViewOnceMessageV2Extension.Message)
	case msg.EphemeralMessage != nil:
		return getButtonTypeFromMessage(msg.EphemeralMessage.Message)
	case msg.TemplateMessage != nil && msg.TemplateMessage.GetHydratedTemplate() != nil:
		return "template"
	case msg.ButtonsMessage != nil:
		// SendMessage refuses a new buttonsMessage. This only serves retry
		// receipts for one sent before that.
		return "buttons"
	case msg.ListMessage != nil:
		return "list"
	case msg.InteractiveMessage != nil && (msg.InteractiveMessage.GetNativeFlowMessage() != nil || msg.InteractiveMessage.GetCarouselMessage() != nil):
		return "native_flow"
	default:
		// Replies (buttons, list and interactive responses) carry no <biz> type node:
		// WhatsApp Web never sends one, and the server rejects it with ack 479.
		return ""
	}
}

// unwrapBusinessMessage follows the view-once and ephemeral wrappers that
// getButtonTypeFromMessage also follows.
func unwrapBusinessMessage(msg *waE2E.Message) *waE2E.Message {
	for {
		switch {
		case msg.GetViewOnceMessage() != nil:
			msg = msg.GetViewOnceMessage().GetMessage()
		case msg.GetViewOnceMessageV2() != nil:
			msg = msg.GetViewOnceMessageV2().GetMessage()
		case msg.GetViewOnceMessageV2Extension() != nil:
			msg = msg.GetViewOnceMessageV2Extension().GetMessage()
		case msg.GetEphemeralMessage() != nil:
			msg = msg.GetEphemeralMessage().GetMessage()
		default:
			return msg
		}
	}
}

// buildNativeFlowBizNode always names the flow "mixed". WhatsApp Web accepts
// "mixed" for any button set and still validates each flow from the buttons
// (WAWebE2EProtoUtils.isValidNativeFlowName). A button name is not always its
// flow name (review_and_pay is order_details), so copying it could fail that check.
func buildNativeFlowBizNode(nowUnix int64) waBinary.Node {
	return waBinary.Node{
		Tag: "biz",
		Attrs: waBinary.Attrs{
			"actual_actors":   "2",
			"host_storage":    "2",
			"privacy_mode_ts": strconv.FormatInt(nowUnix, 10),
		},
		Content: []waBinary.Node{
			{Tag: "interactive", Attrs: waBinary.Attrs{"type": "native_flow", "v": "1"}, Content: []waBinary.Node{{Tag: "native_flow", Attrs: waBinary.Attrs{"name": "mixed", "v": "9"}}}},
			{Tag: "quality_control", Attrs: waBinary.Attrs{"source_type": "third_party"}},
		},
	}
}

func getButtonAttributes(msg *waE2E.Message) waBinary.Attrs {
	switch {
	case msg.ViewOnceMessage != nil:
		return getButtonAttributes(msg.ViewOnceMessage.Message)
	case msg.ViewOnceMessageV2 != nil:
		return getButtonAttributes(msg.ViewOnceMessageV2.Message)
	case msg.ViewOnceMessageV2Extension != nil:
		return getButtonAttributes(msg.ViewOnceMessageV2Extension.Message)
	case msg.EphemeralMessage != nil:
		return getButtonAttributes(msg.EphemeralMessage.Message)
	case msg.TemplateMessage != nil:
		return waBinary.Attrs{}
	case msg.ListMessage != nil:
		return waBinary.Attrs{
			"v":    "2",
			"type": strings.ToLower(waE2E.ListMessage_ListType_name[int32(msg.ListMessage.GetListType())]),
		}
	default:
		return waBinary.Attrs{}
	}
}

// ProtocolMessage_Type values present in WhatsApp Web (WAWebProtobufsE2E.pb)
// that are not yet in the generated waE2E enum.
const (
	protocolMessageTypeGroupRootKeyRequest                      waE2E.ProtocolMessage_Type = 42
	protocolMessageTypeMembershipFormKeyFingerprintVerification waE2E.ProtocolMessage_Type = 43
	protocolMessageTypeGroupRootKeyShare                        waE2E.ProtocolMessage_Type = 44
)

func unwrapFutureProofForDecryptFail(msg *waE2E.Message) *waE2E.Message {
	for range 8 {
		if msg == nil {
			return nil
		}
		var inner *waE2E.Message
		switch {
		case msg.GetDeviceSentMessage().GetMessage() != nil:
			inner = msg.DeviceSentMessage.Message
		case msg.GetEphemeralMessage().GetMessage() != nil:
			inner = msg.EphemeralMessage.Message
		case msg.GetViewOnceMessage().GetMessage() != nil:
			inner = msg.ViewOnceMessage.Message
		case msg.GetViewOnceMessageV2().GetMessage() != nil:
			inner = msg.ViewOnceMessageV2.Message
		case msg.GetViewOnceMessageV2Extension().GetMessage() != nil:
			inner = msg.ViewOnceMessageV2Extension.Message
		case msg.GetDocumentWithCaptionMessage().GetMessage() != nil:
			inner = msg.DocumentWithCaptionMessage.Message
		case msg.GetGroupMentionedMessage().GetMessage() != nil:
			inner = msg.GroupMentionedMessage.Message
		case msg.GetBotInvokeMessage().GetMessage() != nil:
			inner = msg.BotInvokeMessage.Message
		case msg.GetBotForwardedMessage().GetMessage() != nil:
			inner = msg.BotForwardedMessage.Message
		case msg.GetAssociatedChildMessage().GetMessage() != nil:
			inner = msg.AssociatedChildMessage.Message
		case msg.GetGroupStatusMessage().GetMessage() != nil:
			inner = msg.GroupStatusMessage.Message
		case msg.GetGroupStatusMessageV2().GetMessage() != nil:
			inner = msg.GroupStatusMessageV2.Message
		case msg.GetStatusMentionMessage().GetMessage() != nil:
			inner = msg.StatusMentionMessage.Message
		case msg.GetGroupStatusMentionMessage().GetMessage() != nil:
			inner = msg.GroupStatusMentionMessage.Message
		case msg.GetStatusAddYours().GetMessage() != nil:
			inner = msg.StatusAddYours.Message
		case msg.GetLottieStickerMessage().GetMessage() != nil:
			inner = msg.LottieStickerMessage.Message
		case msg.GetAudioStickerMessage().GetMessage() != nil:
			inner = msg.AudioStickerMessage.Message
		case msg.GetSpoilerMessage().GetMessage() != nil:
			inner = msg.SpoilerMessage.Message
		case msg.GetLimitSharingMessage().GetMessage() != nil:
			inner = msg.LimitSharingMessage.Message
		case msg.GetQuestionMessage().GetMessage() != nil:
			inner = msg.QuestionMessage.Message
		case msg.GetQuestionReplyMessage().GetMessage() != nil:
			inner = msg.QuestionReplyMessage.Message
		case msg.GetPollCreationOptionImageMessage().GetMessage() != nil:
			inner = msg.PollCreationOptionImageMessage.Message
		case msg.GetPollCreationMessageV4().GetMessage() != nil:
			inner = msg.PollCreationMessageV4.Message
		case msg.GetEventCoverImage().GetMessage() != nil:
			inner = msg.EventCoverImage.Message
		case msg.GetBotTaskMessage().GetMessage() != nil:
			inner = msg.BotTaskMessage.Message
		case msg.GetBotGroupParticipantMessage().GetMessage() != nil:
			inner = msg.BotGroupParticipantMessage.Message
		case msg.GetBotPlatformRegistrationSuccessMessage().GetMessage() != nil:
			inner = msg.BotPlatformRegistrationSuccessMessage.Message
		case msg.GetNewsletterAdminProfileMessage().GetMessage() != nil:
			inner = msg.NewsletterAdminProfileMessage.Message
		case msg.GetNewsletterAdminProfileStatusMessage().GetMessage() != nil:
			inner = msg.NewsletterAdminProfileStatusMessage.Message
		case msg.GetNewsletterScheduledMessage().GetMessage() != nil:
			inner = msg.NewsletterScheduledMessage.Message
		case msg.GetAcp2SettingMessage().GetMessage() != nil:
			inner = msg.Acp2SettingMessage.Message
		default:
			return msg
		}
		msg = inner
	}
	return msg
}

// shouldHideDecryptFail reports whether a failed decryption should be hidden
// instead of shown as an undecryptable placeholder, matching
// WAWebE2EProtoUtils.decryptFailAttributeFromProtobuf.
func shouldHideDecryptFail(msg *waE2E.Message) bool {
	inner := unwrapFutureProofForDecryptFail(msg)
	if inner == nil {
		return false
	}
	if inner.ReactionMessage != nil ||
		inner.EncReactionMessage != nil ||
		inner.GetPollUpdateMessage().GetVote() != nil ||
		inner.KeepInChatMessage != nil ||
		inner.EditedMessage != nil ||
		inner.PinInChatMessage != nil ||
		inner.EncEventResponseMessage != nil ||
		inner.MessageHistoryNotice != nil ||
		inner.ConditionalRevealMessage != nil ||
		inner.StatusNotificationMessage != nil {
		return true
	}
	if sec := inner.SecretEncryptedMessage; sec != nil && sec.SecretEncType != nil {
		switch sec.GetSecretEncType() {
		case waE2E.SecretEncryptedMessage_EVENT_EDIT,
			waE2E.SecretEncryptedMessage_MESSAGE_EDIT,
			waE2E.SecretEncryptedMessage_POLL_ADD_OPTION,
			waE2E.SecretEncryptedMessage_POLL_EDIT:
			return true
		}
	}
	if protoMsg := inner.ProtocolMessage; protoMsg != nil {
		if protoMsg.EditedMessage != nil {
			return true
		}
		if protoMsg.Type != nil {
			switch protoMsg.GetType() {
			case waE2E.ProtocolMessage_EPHEMERAL_SYNC_RESPONSE,
				waE2E.ProtocolMessage_REQUEST_WELCOME_MESSAGE,
				waE2E.ProtocolMessage_GROUP_MEMBER_LABEL_CHANGE,
				waE2E.ProtocolMessage_MESSAGE_UNSCHEDULE,
				waE2E.ProtocolMessage_AI_METADATA_OPERATION,
				protocolMessageTypeGroupRootKeyRequest,
				protocolMessageTypeMembershipFormKeyFingerprintVerification,
				protocolMessageTypeGroupRootKeyShare:
				return true
			}
		}
	}
	return false
}

const RemoveReactionText = ""

func unwrapMessageForMeta(msg *waE2E.Message) *waE2E.Message {
	for msg != nil {
		switch {
		case msg.ViewOnceMessage != nil:
			msg = msg.ViewOnceMessage.Message
		case msg.ViewOnceMessageV2 != nil:
			msg = msg.ViewOnceMessageV2.Message
		case msg.ViewOnceMessageV2Extension != nil:
			msg = msg.ViewOnceMessageV2Extension.Message
		case msg.LottieStickerMessage != nil:
			msg = msg.LottieStickerMessage.Message
		case msg.EphemeralMessage != nil:
			msg = msg.EphemeralMessage.Message
		case msg.DocumentWithCaptionMessage != nil:
			msg = msg.DocumentWithCaptionMessage.Message
		case msg.GetAssociatedChildMessage().GetMessage() != nil:
			msg = msg.AssociatedChildMessage.Message
		default:
			return msg
		}
	}
	return nil
}

// getEventTypeFromMessage returns the <meta event_type="..."/> attribute value
// matching WAWebSendMsgMetaNode.
func getEventTypeFromMessage(msg *waE2E.Message) string {
	msg = unwrapMessageForMeta(msg)
	if msg == nil {
		return ""
	}
	switch {
	case msg.EventMessage != nil:
		return "creation"
	case msg.EncEventResponseMessage != nil:
		return "response"
	case msg.GetSecretEncryptedMessage().GetSecretEncType() == waE2E.SecretEncryptedMessage_EVENT_EDIT:
		return "edit"
	default:
		return ""
	}
}

func getEditAttribute(msg *waE2E.Message) types.EditAttribute {
	switch {
	case msg.EditedMessage != nil && msg.EditedMessage.Message != nil:
		return getEditAttribute(msg.EditedMessage.Message)
	case msg.EphemeralMessage != nil && msg.EphemeralMessage.Message != nil:
		return getEditAttribute(msg.EphemeralMessage.Message)
	case msg.ProtocolMessage != nil && msg.ProtocolMessage.GetKey() != nil:
		switch msg.ProtocolMessage.GetType() {
		case waE2E.ProtocolMessage_REVOKE:
			if msg.ProtocolMessage.GetKey().GetFromMe() {
				return types.EditAttributeSenderRevoke
			} else {
				return types.EditAttributeAdminRevoke
			}
		case waE2E.ProtocolMessage_MESSAGE_EDIT:
			if msg.ProtocolMessage.EditedMessage != nil {
				return types.EditAttributeMessageEdit
			}
		case waE2E.ProtocolMessage_MESSAGE_UNSCHEDULE:
			return types.EditAttributeSenderRevoke
		}
	case msg.GetSecretEncryptedMessage().GetSecretEncType() == waE2E.SecretEncryptedMessage_EVENT_EDIT:
		return types.EditAttributeMessageEdit
	case msg.ReactionMessage != nil && msg.ReactionMessage.GetText() == RemoveReactionText:
		return types.EditAttributeSenderRevoke
	case msg.KeepInChatMessage != nil && msg.KeepInChatMessage.GetKey().GetFromMe() && msg.KeepInChatMessage.GetKeepType() == waE2E.KeepType_UNDO_KEEP_FOR_ALL:
		return types.EditAttributeSenderRevoke
	case msg.PinInChatMessage != nil:
		return types.EditAttributePinInChat
	}
	return types.EditAttributeEmpty
}

func (cli *Client) preparePeerMessageNode(
	ctx context.Context,
	to types.JID,
	id types.MessageID,
	message *waE2E.Message,
	timings *MessageDebugTimings,
) (*waBinary.Node, error) {
	attrs := waBinary.Attrs{
		"id":       id,
		"type":     "text",
		"category": "peer",
		"to":       to,
	}
	if message.GetProtocolMessage().GetType() == waE2E.ProtocolMessage_APP_STATE_SYNC_KEY_REQUEST {
		attrs["push_priority"] = "high"
	} else if message.GetProtocolMessage().GetPeerDataOperationRequestMessage().GetPeerDataOperationRequestType() == waE2E.PeerDataOperationRequestType_HISTORY_SYNC_ON_DEMAND {
		attrs["push_priority"] = "high_force"
		attrs["privacy_sensitive"] = "1"
	}
	start := time.Now()
	plaintext, err := proto.Marshal(message)
	timings.Marshal = time.Since(start)
	if err != nil {
		err = fmt.Errorf("failed to marshal message: %w", err)
		return nil, err
	}
	encryptionIdentity := to
	if to.Server == types.DefaultUserServer {
		lidForPN, err := cli.Store.LIDs.GetLIDForPN(ctx, to)
		if err != nil {
			return nil, fmt.Errorf("failed to get LID for PN %s: %w", to, err)
		}
		if lidForPN.IsEmpty() && to.User == cli.getOwnID().User {
			if ownLID := cli.getOwnLID(); !ownLID.IsEmpty() {
				lidForPN = types.JID{User: ownLID.User, Device: to.Device, Server: ownLID.Server}
			}
		}
		if !lidForPN.IsEmpty() {
			cli.migrateSessionStore(ctx, to, lidForPN)
			encryptionIdentity = lidForPN
		}
	}
	var bundle *prekey.Bundle
	if !cli.isShadow() {
		hasSession, err := cli.Store.ContainsSession(ctx, encryptionIdentity.SignalAddress())
		if err != nil {
			return nil, fmt.Errorf("failed to check session for peer %s: %w", encryptionIdentity, err)
		}
		if !hasSession {
			keys, err := cli.fetchPreKeys(ctx, []types.JID{to})
			if err != nil {
				return nil, fmt.Errorf("failed to fetch prekeys for peer %s: %w", to, err)
			}
			resp := keys[to]
			if resp.err != nil {
				return nil, fmt.Errorf("failed to fetch prekey for peer %s: %w", to, resp.err)
			}
			if resp.bundle == nil {
				return nil, fmt.Errorf("didn't get prekey bundle for peer %s (response size: %d)", to, len(keys))
			}
			bundle = resp.bundle
		}
	}
	start = time.Now()
	encrypted, isPreKey, err := cli.encryptMessageForDevice(ctx, plaintext, encryptionIdentity, bundle, nil, nil)
	timings.PeerEncrypt = time.Since(start)
	if err != nil {
		return nil, fmt.Errorf("failed to encrypt peer message for %s: %v", to, err)
	}
	content := []waBinary.Node{{
		Tag: "meta",
		Attrs: waBinary.Attrs{
			"appdata": "default",
		},
	}, *encrypted}
	if isPreKey && cli.MessengerConfig == nil {
		content = append(content, cli.makeDeviceIdentityNode())
	}
	return &waBinary.Node{
		Tag:     "message",
		Attrs:   attrs,
		Content: content,
	}, nil
}

// isViewOnceMedia reports whether msg carries view-once media (image, video,
// PTV or audio) rather than a non-media message inside a view-once wrapper,
// matching WAWebSendMsgMetaNode (mediaData.isViewOnce).
func isViewOnceMedia(msg *waE2E.Message) bool {
	for range 4 {
		if msg == nil {
			return false
		}
		switch {
		case msg.GetDeviceSentMessage().GetMessage() != nil:
			msg = msg.DeviceSentMessage.Message
		case msg.GetEphemeralMessage().GetMessage() != nil:
			msg = msg.EphemeralMessage.Message
		default:
			goto unwrapped
		}
	}
unwrapped:
	if msg == nil {
		return false
	}
	var wrapped *waE2E.Message
	switch {
	case msg.GetViewOnceMessage().GetMessage() != nil:
		wrapped = msg.ViewOnceMessage.Message
	case msg.GetViewOnceMessageV2().GetMessage() != nil:
		wrapped = msg.ViewOnceMessageV2.Message
	case msg.GetViewOnceMessageV2Extension().GetMessage() != nil:
		wrapped = msg.ViewOnceMessageV2Extension.Message
	}
	if wrapped != nil {
		if wrapped.GetEphemeralMessage().GetMessage() != nil {
			wrapped = wrapped.EphemeralMessage.Message
		}
		return wrapped.ImageMessage != nil ||
			wrapped.VideoMessage != nil ||
			wrapped.PtvMessage != nil ||
			wrapped.AudioMessage != nil
	}
	return msg.GetImageMessage().GetViewOnce() ||
		msg.GetVideoMessage().GetViewOnce() ||
		msg.GetPtvMessage().GetViewOnce() ||
		msg.GetAudioMessage().GetViewOnce()
}

// getPollTypeFromMessage returns the polltype of <meta>, or an empty string for
// added options, which have none (WAWebSendMsgMetaNode).
func getPollTypeFromMessage(msg *waE2E.Message) string {
	switch {
	case msg.PollUpdateMessage != nil:
		return "vote"
	case msg.GetSecretEncryptedMessage().GetSecretEncType() == waE2E.SecretEncryptedMessage_POLL_EDIT:
		return "edit"
	case msg.GetSecretEncryptedMessage().GetSecretEncType() == waE2E.SecretEncryptedMessage_POLL_ADD_OPTION:
		return ""
	default:
		return "creation"
	}
}

// getNativeFlowResponseName returns the native_flow_name of <enc> for a response
// to a native flow button (WAWebSendMsgCreateFanoutStanza).
func getNativeFlowResponseName(msg *waE2E.Message) string {
	return unwrapBusinessMessage(msg).GetInteractiveResponseMessage().GetNativeFlowResponseMessage().GetName()
}

// getMessageContent retains the supplied encrypted node and appends optional
// device, poll, view-once, caller-supplied and business-format metadata for the relay.
func (cli *Client) getMessageContent(
	baseNode waBinary.Node,
	message *waE2E.Message,
	msgAttrs waBinary.Attrs,
	includeIdentity bool,
	extraParams nodeExtraParams,
) []waBinary.Node {
	if isGroupMemberLabelChange(message) {
		extraParams.metaNode = memberTagMetaNode(extraParams.metaNode, message)
	}
	content := []waBinary.Node{baseNode}
	if includeIdentity {
		content = append(content, cli.makeDeviceIdentityNode())
	}
	var metaAttrs waBinary.Attrs
	var metaContent any
	hasMeta := false
	if extraParams.metaNode != nil {
		hasMeta = true
		metaContent = extraParams.metaNode.Content
		if len(extraParams.metaNode.Attrs) > 0 {
			metaAttrs = maps.Clone(extraParams.metaNode.Attrs)
		}
	}
	if msgAttrs["type"] == "poll" {
		if pollType := getPollTypeFromMessage(message); pollType != "" {
			hasMeta = true
			if metaAttrs == nil {
				metaAttrs = waBinary.Attrs{}
			}
			metaAttrs["polltype"] = pollType
		}
	}
	if isViewOnceMedia(message) {
		hasMeta = true
		if metaAttrs == nil {
			metaAttrs = waBinary.Attrs{}
		}
		metaAttrs["view_once"] = "true"
	}
	if extraParams.botNode != nil {
		content = append(content, *extraParams.botNode)
	}
	if msgAttrs["type"] == "event" {
		if eventType := getEventTypeFromMessage(message); eventType != "" {
			hasMeta = true
			if metaAttrs == nil {
				metaAttrs = waBinary.Attrs{}
			}
			metaAttrs["event_type"] = eventType
		}
	}
	if hasMeta {
		content = append(content, waBinary.Node{
			Tag:     "meta",
			Attrs:   metaAttrs,
			Content: metaContent,
		})
	}
	if extraParams.additionalNodes != nil {
		content = append(content, *extraParams.additionalNodes...)
	}

	if buttonType := getButtonTypeFromMessage(message); buttonType != "" {
		if buttonType == "template" {
			// Format envelope only: no category, template ID, verified name or bot identity.
			// Never add an hsm node: it belongs to the business template publish schema,
			// and WhatsApp Web never sends one from a Linked Device.
			content = append(content, waBinary.Node{Tag: "biz"})
		} else if buttonType == "native_flow" {
			content = append(content, buildNativeFlowBizNode(time.Now().Unix()))
		} else {
			content = append(content, waBinary.Node{
				Tag: "biz",
				Content: []waBinary.Node{{
					Tag:   buttonType,
					Attrs: getButtonAttributes(message),
				}},
			})
		}
	}
	return content
}

func (cli *Client) prepareMessageNode(
	ctx context.Context,
	to types.JID,
	id types.MessageID,
	message *waE2E.Message,
	participants []types.JID,
	plaintext, dsmPlaintext []byte,
	timings *MessageDebugTimings,
	extraParams nodeExtraParams,
) (*waBinary.Node, []types.JID, error) {
	start := time.Now()
	allDevices, err := cli.GetUserDevices(ctx, participants)
	timings.GetDevices = time.Since(start)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get device list: %w", err)
	}

	if to.Server == types.GroupServer || to == types.StatusBroadcastJID {
		allDevices = slices.DeleteFunc(allDevices, func(jid types.JID) bool {
			return jid.Server == types.HostedServer || jid.Server == types.HostedLIDServer || jid.Device == HostedDeviceID
		})
	}

	msgType := extraParams.stanzaType
	if msgType == "" {
		msgType = getTypeFromMessage(message)
	}
	encAttrs := waBinary.Attrs{}
	// Only include encMediaType for 1:1 messages (groups don't have a device-sent message plaintext)
	encMediaType := extraParams.mediaType
	if encMediaType == "" {
		encMediaType = getMediaTypeFromMessage(message)
	}
	if dsmPlaintext != nil && encMediaType != "" {
		encAttrs["mediatype"] = encMediaType
	}
	if name := getNativeFlowResponseName(message); dsmPlaintext != nil && name != "" {
		encAttrs["native_flow_name"] = name
	}
	attrs := waBinary.Attrs{
		"id":   id,
		"type": msgType,
		"to":   to,
	}
	if !extraParams.peerRecipientPN.IsEmpty() {
		attrs["peer_recipient_pn"] = extraParams.peerRecipientPN
	}
	// TODO this is a very hacky hack for announcement group messages, why is it pn anyway?
	if extraParams.addressingMode != "" {
		attrs["addressing_mode"] = string(extraParams.addressingMode)
	}
	if editAttr := getEditAttribute(message); editAttr != "" {
		attrs["edit"] = string(editAttr)
	}
	if shouldHideDecryptFail(message) {
		encAttrs["decrypt-fail"] = string(events.DecryptFailHide)
	}

	start = time.Now()
	encryptCtx := ctx
	if (to.Server == types.DefaultUserServer || to.Server == types.HiddenUserServer) && !to.IsBot() && cli.pqSignalGates().oneToOne() {
		encryptCtx = withPQFanout(ctx)
	}
	participantNodes, includeIdentity, err := cli.encryptMessageForDevices(
		encryptCtx, allDevices, id, plaintext, dsmPlaintext, encAttrs,
	)
	timings.PeerEncrypt = time.Since(start)
	if err != nil {
		return nil, nil, err
	}
	participantNode := waBinary.Node{
		Tag:     "participants",
		Content: participantNodes,
	}
	return &waBinary.Node{
		Tag:   "message",
		Attrs: attrs,
		Content: cli.getMessageContent(
			participantNode, message, attrs, includeIdentity, extraParams,
		),
	}, allDevices, nil
}

// memberTagMetaNode marks a member tag change, keeping the attributes of extra.
func memberTagMetaNode(extra *waBinary.Node, msg *waE2E.Message) *waBinary.Node {
	meta := waBinary.Node{Tag: "meta", Attrs: waBinary.Attrs{}}
	if extra != nil {
		meta.Content = extra.Content
		maps.Copy(meta.Attrs, extra.Attrs)
	}
	meta.Attrs["appdata"] = "member_tag"
	meta.Attrs["tag_reason"] = "user_update"
	if msg.GetProtocolMessage().GetMemberLabel().GetLabel() == "" {
		meta.Attrs["tag_reason"] = "user_delete"
	}
	return &meta
}

func isGroupMemberLabelChange(msg *waE2E.Message) bool {
	return msg.GetProtocolMessage().GetType() == waE2E.ProtocolMessage_GROUP_MEMBER_LABEL_CHANGE
}

func marshalMessage(to types.JID, message *waE2E.Message) (plaintext, dsmPlaintext []byte, err error) {
	if message == nil && to.Server == types.NewsletterServer {
		return
	}
	plaintext, err = proto.Marshal(message)
	if err != nil {
		err = fmt.Errorf("failed to marshal message: %w", err)
		return
	}

	if to.Server != types.GroupServer && to.Server != types.NewsletterServer {
		dsmPlaintext, err = proto.Marshal(&waE2E.Message{
			DeviceSentMessage: &waE2E.DeviceSentMessage{
				DestinationJID: new(to.String()),
				Message:        message,
			},
			MessageContextInfo: message.MessageContextInfo,
		})
		if err != nil {
			err = fmt.Errorf("failed to marshal message (for own devices): %w", err)
			return
		}
	}

	return
}

func (cli *Client) makeDeviceIdentityNode() waBinary.Node {
	deviceIdentity, err := proto.Marshal(cli.Store.Account)
	if err != nil {
		panic(fmt.Errorf("failed to marshal device identity: %w", err))
	}
	return waBinary.Node{
		Tag:     "device-identity",
		Content: deviceIdentity,
	}
}

func (cli *Client) encryptMessageForDevices(
	ctx context.Context,
	allDevices []types.JID,
	id string,
	msgPlaintext, dsmPlaintext []byte,
	encAttrs waBinary.Attrs,
) ([]waBinary.Node, bool, error) {
	ownJID := cli.getOwnID()
	ownLID := cli.getOwnLID()
	includeIdentity := false
	participantNodes := make([]waBinary.Node, 0, len(allDevices))

	var pnDevices []types.JID
	for _, jid := range allDevices {
		if jid.Server == types.DefaultUserServer {
			pnDevices = append(pnDevices, jid)
		}
	}
	lidMappings, err := cli.Store.LIDs.GetManyLIDsForPNs(ctx, pnDevices)
	if err != nil {
		return nil, false, fmt.Errorf("failed to fetch LID mappings: %w", err)
	}

	encryptionIdentities := make(map[types.JID]types.JID, len(allDevices))
	sessionAddressToJID := make(map[string]types.JID, len(allDevices))
	sessionAddresses := make([]string, 0, len(allDevices))
	pqFanout := isPQFanout(ctx)
	pqDevices := make(map[types.JID]bool)
	for _, jid := range allDevices {
		if jid == ownJID || jid == ownLID {
			continue
		}
		encryptionIdentity := jid
		if isHostedJID(jid) {
			encryptionIdentity = cli.hostedSignalJID(ctx, jid)
		} else if jid.Server == types.DefaultUserServer {
			// TODO query LID from server for missing entries
			if lidForPN, ok := lidMappings[jid]; ok && !lidForPN.IsEmpty() {
				cli.migrateSessionStore(ctx, jid, lidForPN)
				encryptionIdentity = lidForPN
			}
		}
		encryptionIdentities[jid] = encryptionIdentity
		addr := encryptionIdentity.SignalAddress().String()
		sessionAddresses = append(sessionAddresses, addr)
		sessionAddressToJID[addr] = jid
		if pqFanout && pqEligibleDevice(encryptionIdentity) {
			pqDevices[jid] = true
			sessionAddresses = append(sessionAddresses, store.PQSessionAddress(addr))
		}
	}

	existingSessions, ctx, err := cli.Store.WithCachedSessions(ctx, sessionAddresses)
	if err != nil {
		return nil, false, fmt.Errorf("failed to prefetch sessions: %w", err)
	}
	var retryDevices []types.JID
	fetchPQ := false
	for addr, exists := range existingSessions {
		jid, isDevice := sessionAddressToJID[addr]
		if exists || !isDevice {
			continue
		}
		if pqDevices[jid] {
			// WAWebManageE2ESessionsJob counts a classic or a PQ session.
			if existingSessions[store.PQSessionAddress(addr)] {
				continue
			}
			fetchPQ = true
		}
		retryDevices = append(retryDevices, jid)
	}
	bundles := cli.fetchPreKeysNoErrorPQ(ctx, retryDevices, fetchPQ)

	for _, jid := range allDevices {
		plaintext := msgPlaintext
		if jid == ownJID || jid == ownLID {
			continue
		}
		if (jid.User == ownJID.User || jid.User == ownLID.User) && dsmPlaintext != nil {
			plaintext = dsmPlaintext
		}
		deviceCtx := ctx
		if pqDevices[jid] && usePQSendScope(encryptionIdentities[jid].SignalAddress().String(), bundles[jid], existingSessions) {
			deviceCtx = store.WithPQSession(ctx)
		}
		encrypted, isPreKey, err := cli.encryptMessageForDeviceAndWrap(
			deviceCtx, plaintext, jid, encryptionIdentities[jid], bundles[jid], encAttrs, existingSessions,
		)
		if err != nil {
			// TODO return these errors if it's a fatal one (like context cancellation or database)
			cli.Log.Warnf("Failed to encrypt %s for %s: %v", id, jid, err)
			if ctx.Err() != nil || errors.Is(err, store.ErrSessionCacheInvalidated) {
				return nil, false, err
			}
			continue
		}

		participantNodes = append(participantNodes, *encrypted)
		if isPreKey {
			includeIdentity = true
		}
	}
	err = cli.Store.PutCachedSessions(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("failed to save cached sessions: %w", err)
	}
	return participantNodes, includeIdentity, nil
}

func (cli *Client) encryptMessageForDeviceAndWrap(
	ctx context.Context,
	plaintext []byte,
	wireIdentity,
	encryptionIdentity types.JID,
	bundle *prekey.Bundle,
	encAttrs waBinary.Attrs,
	existingSessions map[string]bool,
) (*waBinary.Node, bool, error) {
	node, includeDeviceIdentity, err := cli.encryptMessageForDevice(
		ctx, plaintext, encryptionIdentity, bundle, encAttrs, existingSessions,
	)
	if err != nil {
		return nil, false, err
	}
	return &waBinary.Node{
		Tag:     "to",
		Attrs:   waBinary.Attrs{"jid": wireIdentity},
		Content: []waBinary.Node{*node},
	}, includeDeviceIdentity, nil
}

func (cli *Client) encryptMessageForDevice(
	ctx context.Context,
	plaintext []byte,
	to types.JID,
	bundle *prekey.Bundle,
	extraAttrs waBinary.Attrs,
	existingSessions map[string]bool,
) (*waBinary.Node, bool, error) {
	if cli.isShadow() {
		// A headless client holds no live Signal session; delegate
		// per-device encryption to the relay oracle.
		return cli.shadowRelay.EncryptForDevice(ctx, plaintext, to, bundle, extraAttrs)
	}
	var node *waBinary.Node
	var includeIdentity bool
	err := cli.Store.WithSessionStateLock(ctx, func(ctx context.Context) (err error) {
		if err = cli.Store.CheckCachedSession(ctx, store.SignalSessionAddress(ctx, to.SignalAddress().String())); err != nil {
			return err
		}
		node, includeIdentity, err = encryptMessageForDeviceLocked(cli, ctx, plaintext, to, bundle, extraAttrs, existingSessions)
		return
	})
	return node, includeIdentity, err
}

func encryptMessageForDeviceLocked(
	cli *Client, ctx context.Context, plaintext []byte, to types.JID, bundle *prekey.Bundle,
	extraAttrs waBinary.Attrs, existingSessions map[string]bool,
) (*waBinary.Node, bool, error) {
	builder := session.NewBuilderFromSignal(cli.Store, to.SignalAddress(), pbSerializer)
	if !store.IsPQSession(ctx) {
		bundle = classicBundle(bundle)
	}
	if bundle != nil {
		cli.Log.Debugf("Processing prekey bundle for %s", to)
		err := builder.ProcessBundle(ctx, bundle)
		if cli.AutoTrustIdentity && errors.Is(err, signalerror.ErrUntrustedIdentity) {
			cli.Log.Warnf("Got %v error while trying to process prekey bundle for %s, clearing stored identity and retrying", err, to)
			err = cli.clearUntrustedIdentity(ctx, to)
			if err != nil {
				return nil, false, fmt.Errorf("failed to clear untrusted identity: %w", err)
			}
			err = builder.ProcessBundle(ctx, bundle)
		}
		if err != nil {
			return nil, false, fmt.Errorf("failed to process prekey bundle: %w", err)
		}
	} else {
		sessionExists, checked := existingSessions[store.SignalSessionAddress(ctx, to.SignalAddress().String())]
		if !checked {
			var err error
			sessionExists, err = cli.Store.ContainsSession(ctx, to.SignalAddress())
			if err != nil {
				return nil, false, err
			}
		}
		if !sessionExists {
			return nil, false, fmt.Errorf("%w with %s", ErrNoSession, to.SignalAddress().String())
		}
	}
	cipher := session.NewCipher(builder, to.SignalAddress())
	ciphertext, err := cipher.Encrypt(ctx, padMessage(plaintext))
	if err != nil {
		return nil, false, fmt.Errorf("cipher encryption failed: %w", err)
	}

	encAttrs := waBinary.Attrs{
		"v":    "2",
		"type": "msg",
	}
	if ciphertext.Type() == protocol.PREKEY_TYPE {
		encAttrs["type"] = "pkmsg"
	}
	serialized := ciphertext.Serialize()
	if pqSessionAttr(serialized) {
		encAttrs["session_type"] = "pq"
	}
	maps.Copy(encAttrs, extraAttrs)

	includeDeviceIdentity := encAttrs["type"] == "pkmsg" && cli.MessengerConfig == nil
	return &waBinary.Node{
		Tag:     "enc",
		Attrs:   encAttrs,
		Content: serialized,
	}, includeDeviceIdentity, nil
}
