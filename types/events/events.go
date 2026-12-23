// Copyright (c) 2021 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Package events contains all the events that whatsmeow.Client emits to functions registered with AddEventHandler.
package events

import (
	"fmt"
	"strconv"
	"time"

	"go.mau.fi/util/jsontime"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	waBinary "github.com/polymorfa/hypermeow/binary"
	armadillo "github.com/polymorfa/hypermeow/proto"
	"github.com/polymorfa/hypermeow/proto/instamadilloTransportPayload"
	"github.com/polymorfa/hypermeow/proto/waArmadilloApplication"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waCompanionReg"
	"github.com/polymorfa/hypermeow/proto/waConsumerApplication"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/proto/waHistorySync"
	"github.com/polymorfa/hypermeow/proto/waMsgApplication"
	"github.com/polymorfa/hypermeow/proto/waMsgTransport"
	"github.com/polymorfa/hypermeow/proto/waWeb"
	"github.com/polymorfa/hypermeow/types"
)

// QR is emitted after connecting when there's no session data in the device store.
//
// The QR codes are available in the Codes slice. You should render the strings as QR codes one by
// one, switching to the next one whenever enough time has passed. WhatsApp web seems to show the
// first code for 60 seconds and all other codes for 20 seconds.
//
// When the QR code has been scanned and pairing is complete, PairSuccess will be emitted. If you
// run out of codes before scanning, the server will close the websocket, and you will have to
// reconnect to get more codes.
type QR struct {
	Codes []string
}

type RotateADVSecret struct {
	OldSecret string
	NewSecret string
}

// PairSuccess is emitted after the QR code has been scanned with the phone and the handshake has
// been completed. Note that this is generally followed by a websocket reconnection, so you should
// wait for the Connected before trying to send anything.
type PairSuccess struct {
	ID           types.JID
	LID          types.JID
	BusinessName string
	Platform     string
	Props        *waCompanionReg.ClientPairingProps
	// IsHosted is true when the account is hosted (Cloud API coexistence) and
	// the ADV identity was signed with the hosted prefix. Also persisted as
	// store.Device.IsHosted.
	IsHosted bool
}

// PairError is emitted when a pair-success event is received from the server, but finishing the pairing locally fails.
type PairError struct {
	ID           types.JID
	LID          types.JID
	BusinessName string
	Platform     string
	Props        *waCompanionReg.ClientPairingProps
	Error        error
}

// PairPasskeyRequest is emitted when the pairing requires a passkey.
// The client should generate a response and send it using Client.SendPasskeyResponse.
type PairPasskeyRequest struct {
	PublicKey *types.WebAuthnPublicKey
}

// PairPasskeyError is emitted if handling a passkey notification fails.
type PairPasskeyError struct {
	Error        error
	Continuation bool // Whether this was from a continuation notification rather than the initial one
}

// PairPasskeyConfirmation is emitted after a successful SendPasskeyResponse call.
// If SkipHandoffUX is false, the user should be shown the code and asked to verify that it matches the one on their phone.
// After verification if needed, the client should call Client.SendPasskeyConfirmation to finish the pairing process.
type PairPasskeyConfirmation struct {
	Code          string
	SkipHandoffUX bool
}

// QRScannedWithoutMultidevice is emitted when the pairing QR code is scanned, but the phone didn't have multidevice enabled.
// The same QR code can still be scanned after this event, which means the user can just be told to enable multidevice and re-scan the code.
type QRScannedWithoutMultidevice struct{}

// Connected is emitted when the client has successfully connected to the WhatsApp servers
// and is authenticated. The user who the client is authenticated as is in the device store;
// optional metadata from the <success> stanza is populated when reported by the server.
type Connected struct {
	Timestamp    time.Time
	Location     string
	DisplayName  string
	Props        int
	ABProps      int
	GroupABProps int
	ShardCount   int
	Creation     time.Time
	ISO          string
	CC           string
	MCEPVersion  int
}

// KeepAliveTimeout is emitted when the keepalive ping request to WhatsApp web servers times out.
//
// Currently, there's no automatic handling for these, but it's expected that the TCP connection will
// either start working again or notice it's dead on its own eventually. Clients may use this event to
// decide to force a disconnect+reconnect faster.
type KeepAliveTimeout struct {
	ErrorCount  int
	LastSuccess time.Time
}

// KeepAliveRestored is emitted if the keepalive pings start working again after some KeepAliveTimeout events.
// Note that if the websocket disconnects before the pings start working, this event will not be emitted.
type KeepAliveRestored struct{}

// PermanentDisconnect is a class of events emitted when the client will not auto-reconnect by default.
type PermanentDisconnect interface {
	PermanentDisconnectDescription() string
}

func (l *LoggedOut) PermanentDisconnectDescription() string     { return l.Reason.String() }
func (*StreamReplaced) PermanentDisconnectDescription() string  { return "stream replaced" }
func (*ClientOutdated) PermanentDisconnectDescription() string  { return "client outdated" }
func (*CATRefreshError) PermanentDisconnectDescription() string { return "CAT refresh failed" }
func (tb *TemporaryBan) PermanentDisconnectDescription() string {
	return fmt.Sprintf("temporarily banned: %s", tb.String())
}

func (cf *ConnectFailure) PermanentDisconnectDescription() string {
	return fmt.Sprintf("connect failure: %s", cf.Reason.String())
}

// LoggedOut is emitted when the client has been unpaired from the phone.
//
// This can happen while connected (stream:error messages) or right after connecting (connect failure messages).
//
// This will not be emitted when the logout is initiated by this client (using Client.LogOut()).
type LoggedOut struct {
	// OnConnect is true if the event was triggered by a connect failure message.
	// If it's false, the event was triggered by a stream:error message.
	OnConnect bool
	// If OnConnect is true, then this field contains the reason code.
	Reason ConnectFailureReason

	Location                            string
	LogoutMessageHeader                 string
	LogoutMessageSubtext                string
	LogoutMessageLocale                 string
	LogoutIcon                          string
	LogoutMainButtonText                string
	LogoutMainButtonURL                 string
	LogoutSecondaryButtonText           string
	LogoutSecondaryButtonURL            string
	LogoutSecondaryButtonCHEntrypointID string
	ViolationReason                     string
	AppealToken                         string
	AgeCollection                       string
	RegInfo                             string
	Scope                               string
	IsEU                                bool
}

// StreamReplaced is emitted when the client is disconnected by another client connecting with the same keys.
//
// This can happen if you accidentally start another process with the same session
// or otherwise try to connect twice with the same session.
type StreamReplaced struct{}

// ManualLoginReconnect is emitted after login if DisableLoginAutoReconnect is set.
type ManualLoginReconnect struct{}

// TempBanReason is an error code included in temp ban error events.
type TempBanReason int

const (
	TempBanSentToTooManyPeople    TempBanReason = 101
	TempBanBlockedByUsers         TempBanReason = 102
	TempBanCreatedTooManyGroups   TempBanReason = 103
	TempBanSentTooManySameMessage TempBanReason = 104
	TempBanBroadcastList          TempBanReason = 106
)

var tempBanReasonMessage = map[TempBanReason]string{
	TempBanSentToTooManyPeople:    "you sent too many messages to people who don't have you in their address books",
	TempBanBlockedByUsers:         "too many people blocked you",
	TempBanCreatedTooManyGroups:   "you created too many groups with people who don't have you in their address books",
	TempBanSentTooManySameMessage: "you sent the same message to too many people",
	TempBanBroadcastList:          "you sent too many messages to a broadcast list",
}

// String returns the reason code and a human-readable description of the ban reason.
func (tbr TempBanReason) String() string {
	msg, ok := tempBanReasonMessage[tbr]
	if !ok {
		msg = "you may have violated the terms of service (unknown error)"
	}
	return fmt.Sprintf("%d: %s", int(tbr), msg)
}

// TemporaryBan is emitted when there's a connection failure with the ConnectFailureTempBanned reason code.
type TemporaryBan struct {
	Code     TempBanReason
	Expire   time.Duration
	Message  string
	URL      string
	Location string
}

func (tb *TemporaryBan) String() string {
	if tb.Expire == 0 {
		return fmt.Sprintf("You've been temporarily banned: %v", tb.Code)
	}
	return fmt.Sprintf("You've been temporarily banned: %v. The ban expires in %v", tb.Code, tb.Expire)
}

// ConnectFailureReason is an error code included in connection failure events.
type ConnectFailureReason int

const (
	ConnectFailureGeneric        ConnectFailureReason = 400
	ConnectFailureLoggedOut      ConnectFailureReason = 401
	ConnectFailureTempBanned     ConnectFailureReason = 402
	ConnectFailureMainDeviceGone ConnectFailureReason = 403 // this is now called LOCKED in the whatsapp web code
	ConnectFailureUnknownLogout  ConnectFailureReason = 406 // this is now called BANNED in the whatsapp web code

	ConnectFailureClientOutdated ConnectFailureReason = 405
	ConnectFailureBadUserAgent   ConnectFailureReason = 409

	ConnectFailureCATExpired ConnectFailureReason = 413
	ConnectFailureCATInvalid ConnectFailureReason = 414
	ConnectFailureNotFound   ConnectFailureReason = 415

	// Status code unknown (not in WA web)
	ConnectFailureClientUnknown ConnectFailureReason = 418

	ConnectFailureInternalServerError ConnectFailureReason = 500
	ConnectFailureExperimental        ConnectFailureReason = 501
	ConnectFailureServiceUnavailable  ConnectFailureReason = 503
)

var connectFailureReasonMessage = map[ConnectFailureReason]string{
	ConnectFailureLoggedOut:      "logged out from another device",
	ConnectFailureTempBanned:     "account temporarily banned",
	ConnectFailureMainDeviceGone: "primary device was logged out", // seems to happen for both bans and switching phones
	ConnectFailureUnknownLogout:  "logged out for unknown reason",
	ConnectFailureClientOutdated: "client is out of date",
	ConnectFailureBadUserAgent:   "client user agent was rejected",
	ConnectFailureCATExpired:     "messenger crypto auth token has expired",
	ConnectFailureCATInvalid:     "messenger crypto auth token is invalid",
}

// IsLoggedOut returns true if the client should delete session data due to this connect failure.
func (cfr ConnectFailureReason) IsLoggedOut() bool {
	return cfr == ConnectFailureLoggedOut || cfr == ConnectFailureMainDeviceGone || cfr == ConnectFailureUnknownLogout
}

func (cfr ConnectFailureReason) NumberString() string {
	return strconv.Itoa(int(cfr))
}

// String returns the reason code and a short human-readable description of the error.
func (cfr ConnectFailureReason) String() string {
	msg, ok := connectFailureReasonMessage[cfr]
	if !ok {
		msg = "unknown error"
	}
	return fmt.Sprintf("%d: %s", int(cfr), msg)
}

// ConnectFailure is emitted when the WhatsApp server sends a <failure> node with an unknown reason.
//
// Known reasons are handled internally and emitted as different events (e.g. LoggedOut and TemporaryBan).
type ConnectFailure struct {
	Reason  ConnectFailureReason
	Message string
	Raw     *waBinary.Node

	Location        string
	Code            string
	URL             string
	Expire          time.Duration
	Retry           time.Duration
	Timestamp       time.Time
	HasOffline      bool
	LogoutIcon      string
	ViolationReason string
	AppealToken     string
	AgeCollection   string
	RegInfo         string
	Scope           string
	IsEU            bool
}

// ClientOutdated is emitted when the WhatsApp server rejects the connection with the ConnectFailureClientOutdated code.
type ClientOutdated struct{}

type CATRefreshError struct {
	Error error
}

// StreamError is emitted when the WhatsApp server sends a <stream:error> node with an unknown code.
//
// Known codes are handled internally and emitted as different events (e.g. LoggedOut).
type StreamError struct {
	Code string
	Raw  *waBinary.Node
}

// Disconnected is emitted when the websocket is closed by the server.
type Disconnected struct{}

// HistorySync is emitted when the phone has sent a blob of historical messages.
type HistorySync struct {
	Data *waHistorySync.HistorySync

	Notification *waE2E.HistorySyncNotification
	MessageID    types.MessageID
}

type DecryptFailMode string

const (
	DecryptFailShow DecryptFailMode = ""
	DecryptFailHide DecryptFailMode = "hide"
)

type UnavailableType string

const (
	UnavailableTypeUnknown    UnavailableType = ""
	UnavailableTypeViewOnce   UnavailableType = "view_once"
	UnavailableTypeSenderDrop UnavailableType = "sender_drop"
)

// RemoteMessage is emitted by a client whose Signal keys are remote (see
// whatsmeow.NewRemoteSignalClient) when a message payload was handed to the
// remote store. The remote store delivers the content to the application; this
// event carries only delivery metadata.
type RemoteMessage struct {
	Info types.MessageInfo
	// Redelivered means the remote store served the payload from its buffer.
	Redelivered bool
	// SenderKeyRejected means a sender-key distribution in the message could
	// not be stored.
	SenderKeyRejected bool
}

// UndecryptableMessage is emitted when receiving a new message that failed to decrypt.
//
// The library will automatically ask the sender to retry. If the sender resends the message,
// and it's decryptable, then it will be emitted as a normal Message event.
//
// The UndecryptableMessage event may also be repeated if the resent message is also undecryptable.
type UndecryptableMessage struct {
	Info types.MessageInfo

	// IsUnavailable is true if the recipient device didn't send a ciphertext to this device at all
	// (as opposed to sending a ciphertext, but the ciphertext not being decryptable).
	IsUnavailable bool
	// Some message types are intentionally unavailable. Such types usually have a type specified here.
	UnavailableType UnavailableType
	// IsHostedUnavailable is true for <unavailable hosted="true"/>: the hosted
	// (Cloud API) side of a coexistence business sent the message, and this
	// companion cannot decrypt it. WhatsApp Web shows a "hosted unavailable"
	// placeholder for these.
	IsHostedUnavailable bool

	DecryptFailMode DecryptFailMode
}

// UndecryptedMessage is emitted instead of attempting decryption when
// [Client.DisabledFeatures.Signal] is set. The library does not call into
// the Signal session machinery and does not ack the stanza; the downstream
// system that owns the Signal session is responsible for ack'ing once it
// has processed the envelope.
//
// Unlike [UndecryptableMessage], this is not an error: decryption was
// intentionally skipped.
type UndecryptedMessage struct {
	Info types.MessageInfo
	// Raw is the full <message> stanza including all <enc> children.
	// Forward it verbatim to the downstream Signal session owner.
	Raw *waBinary.Node
}

type NewsletterMessageMeta struct {
	// When a newsletter message is edited, the message isn't wrapped in an EditedMessage like normal messages.
	// Instead, the message is the new content, the ID is the original message ID, and the edit timestamp is here.
	EditTS time.Time
	// This is the timestamp of the original message for edits.
	OriginalTS time.Time

	// Disclosure labels parsed from <meta><ai_content/></meta> and <meta><paid_partnership/></meta>.
	HasAIContentLabel       bool
	HasPaidPartnershipLabel bool

	// Question metadata parsed from <meta questiontype="..." response_server_id="..."/>.
	QuestionType     types.NewsletterQuestionType
	ResponseServerID string
}

// Message is emitted when receiving a new message.
type Message struct {
	Info    types.MessageInfo // Information about the message like the chat and sender IDs
	Message *waE2E.Message    // The actual message struct

	IsEphemeral           bool // True if the message was unwrapped from an EphemeralMessage
	IsViewOnce            bool // True if the message was unwrapped from a ViewOnceMessage, ViewOnceMessageV2 or ViewOnceMessageV2Extension
	IsViewOnceV2          bool // True if the message was unwrapped from a ViewOnceMessageV2 or ViewOnceMessageV2Extension
	IsViewOnceV2Extension bool // True if the message was unwrapped from a ViewOnceMessageV2Extension
	IsDocumentWithCaption bool // True if the message was unwrapped from a DocumentWithCaptionMessage
	IsLottieSticker       bool // True if the message was unwrapped from a LottieStickerMessage
	IsBotInvoke           bool // True if the message was unwrapped from a BotInvokeMessage
	IsEdit                bool // True if the message was unwrapped from an EditedMessage
	IsAssociatedChild     bool // True if the message was unwrapped from an AssociatedChildMessage; the association stays in MessageContextInfo

	// If this event was parsed from a WebMessageInfo (i.e. from a history sync or unavailable message request), the source data is here.
	SourceWebMsg *waWeb.WebMessageInfo
	// If this event is a response to an unavailable message request, the request ID is here.
	UnavailableRequestID types.MessageID
	// If the message was re-requested from the sender, this is the number of retries it took.
	RetryCount int

	NewsletterMeta *NewsletterMessageMeta

	// The raw message struct. This is the raw unmodified data, which means the actual message might
	// be wrapped in DeviceSentMessage, EphemeralMessage or ViewOnceMessage.
	RawMessage *waE2E.Message
}

type FBMessage struct {
	Info    types.MessageInfo               // Information about the message like the chat and sender IDs
	Message armadillo.MessageApplicationSub // The actual message struct

	// If the message was re-requested from the sender, this is the number of retries it took.
	RetryCount int

	Transport *waMsgTransport.MessageTransport // The first level of wrapping the message was in

	FBApplication *waMsgApplication.MessageApplication           // The second level of wrapping the message was in, for FB messages
	IGTransport   *instamadilloTransportPayload.TransportPayload // The second level of wrapping the message was in, for IG messages
}

func (evt *FBMessage) GetConsumerApplication() *waConsumerApplication.ConsumerApplication {
	if consumerApp, ok := evt.Message.(*waConsumerApplication.ConsumerApplication); ok {
		return consumerApp
	}
	return nil
}

func (evt *FBMessage) GetArmadillo() *waArmadilloApplication.Armadillo {
	if armadillo, ok := evt.Message.(*waArmadilloApplication.Armadillo); ok {
		return armadillo
	}
	return nil
}

// UnwrapRaw fills the Message, IsEphemeral and IsViewOnce fields based on the raw message in the RawMessage field.
func (evt *Message) UnwrapRaw() *Message {
	evt.Message = evt.RawMessage
	if evt.Message.GetDeviceSentMessage().GetMessage() != nil {
		evt.Info.DeviceSentMeta = &types.DeviceSentMeta{
			DestinationJID: evt.Message.GetDeviceSentMessage().GetDestinationJID(),
			Phash:          evt.Message.GetDeviceSentMessage().GetPhash(),
		}
		evt.Message = evt.Message.GetDeviceSentMessage().GetMessage()
	}
	if evt.Message.GetBotInvokeMessage().GetMessage() != nil {
		evt.Message = evt.Message.GetBotInvokeMessage().GetMessage()
		evt.IsBotInvoke = true
	}
	if child := evt.Message.GetGroupStatusMessageV2().GetMessage(); child != nil {
		evt.Info.IsGroupStatus = evt.Info.Chat.Server == types.GroupServer
		evt.Message = child
	}
	if evt.Message.GetEphemeralMessage().GetMessage() != nil {
		evt.Message = evt.Message.GetEphemeralMessage().GetMessage()
		evt.IsEphemeral = true
	}
	// WhatsApp Web opens associatedChildMessage as a future-proof wrapper
	// (WAWebFutureproofProtoUtils maybeGetFutureproofMessage). The sender puts
	// messageAssociation on the outer message, so the wrapper's
	// MessageContextInfo is overlaid onto the child's, wrapper fields winning
	// (WAWebE2EProtoParser parseFutureproofMessageProto spreads
	// {...child.messageContextInfo, ...wrapper.messageContextInfo}).
	if child := evt.Message.GetAssociatedChildMessage().GetMessage(); child != nil {
		evt.Message = unwrapAssociatedChild(child, evt.Message.GetMessageContextInfo())
		evt.IsAssociatedChild = true
	}
	if evt.Message.GetViewOnceMessage().GetMessage() != nil {
		evt.Message = evt.Message.GetViewOnceMessage().GetMessage()
		evt.IsViewOnce = true
	}
	if evt.Message.GetViewOnceMessageV2().GetMessage() != nil {
		evt.Message = evt.Message.GetViewOnceMessageV2().GetMessage()
		evt.IsViewOnce = true
		evt.IsViewOnceV2 = true
	}
	if evt.Message.GetViewOnceMessageV2Extension().GetMessage() != nil {
		evt.Message = evt.Message.GetViewOnceMessageV2Extension().GetMessage()
		evt.IsViewOnce = true
		evt.IsViewOnceV2 = true
		evt.IsViewOnceV2Extension = true
	}
	if evt.Message.GetLottieStickerMessage().GetMessage() != nil {
		evt.Message = evt.Message.GetLottieStickerMessage().GetMessage()
		evt.IsLottieSticker = true
	}
	if evt.Message.GetDocumentWithCaptionMessage().GetMessage() != nil {
		evt.Message = evt.Message.GetDocumentWithCaptionMessage().GetMessage()
		evt.IsDocumentWithCaption = true
	}
	if evt.Message.GetEditedMessage().GetMessage() != nil {
		evt.Message = evt.Message.GetEditedMessage().GetMessage()
		evt.IsEdit = true
	}
	if evt.Message != nil && evt.RawMessage != nil && evt.Message.MessageContextInfo == nil && evt.RawMessage.MessageContextInfo != nil {
		evt.Message.MessageContextInfo = evt.RawMessage.MessageContextInfo
	}
	return evt
}

// unwrapAssociatedChild returns the child of an associatedChildMessage with the
// wrapper's MessageContextInfo overlaid field by field onto the child's own
// context. The child is cloned first so RawMessage stays unmodified.
func unwrapAssociatedChild(child *waE2E.Message, wrapperCtx *waE2E.MessageContextInfo) *waE2E.Message {
	if wrapperCtx == nil {
		return child
	}
	child = proto.Clone(child).(*waE2E.Message)
	overlay := proto.Clone(wrapperCtx).(*waE2E.MessageContextInfo)
	if child.MessageContextInfo == nil {
		child.MessageContextInfo = overlay
		return child
	}
	dst := child.MessageContextInfo.ProtoReflect()
	overlay.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		dst.Set(fd, v)
		return true
	})
	return child
}

// Deprecated: use types.ReceiptType directly
type ReceiptType = types.ReceiptType

// Deprecated: use types.ReceiptType* constants directly
const (
	ReceiptTypeDelivered = types.ReceiptTypeDelivered
	ReceiptTypeSender    = types.ReceiptTypeSender
	ReceiptTypeRetry     = types.ReceiptTypeRetry
	ReceiptTypeRead      = types.ReceiptTypeRead
	ReceiptTypeReadSelf  = types.ReceiptTypeReadSelf
	ReceiptTypePlayed    = types.ReceiptTypePlayed
)

// Receipt is emitted when an outgoing message is delivered to or read by another user, or when another device reads an incoming message.
//
// N.B. WhatsApp on Android sends message IDs from newest message to oldest, but WhatsApp on iOS sends them in the opposite order (oldest first).
type Receipt struct {
	types.MessageSource
	// Class preserves the wire receipt class, including status publications.
	Class      string
	MessageIDs []types.MessageID
	Timestamp  time.Time
	Type       types.ReceiptType

	// When you read the message of another user in a group, this field contains the sender of the message.
	// For receipts from other users, the message sender is always you.
	MessageSender types.JID
}

// ChatPresence is emitted when a chat state update (also known as typing notification) is received.
//
// Note that WhatsApp won't send you these updates unless you mark yourself as online:
//
//	client.SendPresence(types.PresenceAvailable)
type ChatPresence struct {
	types.MessageSource
	State types.ChatPresence      // The current state, either composing or paused
	Media types.ChatPresenceMedia // When composing, the type of message
}

// Presence is emitted when a presence update is received.
//
// Note that WhatsApp only sends you presence updates for individual users after you subscribe to them:
//
//	client.SubscribePresence(user JID)
type Presence struct {
	// The user whose presence event this is
	From types.JID
	// True if the user is now offline
	Unavailable bool
	// The time when the user was last online. This may be the zero value if the user has hid their last seen time.
	LastSeen time.Time
}

// JoinedGroup is emitted when you join or are added to a group.
type JoinedGroup struct {
	Reason    string          // If the event was triggered by you using an invite link, this will be "invite".
	Type      string          // "new" if it's a newly created group.
	CreateKey types.MessageID // If you created the group, this is the same message ID you passed to CreateGroup.
	// For type new, the user who created the group and added you to it
	Sender   *types.JID
	SenderPN *types.JID
	Notify   string

	types.GroupInfo
}

// GroupInfo is emitted when the metadata of a group changes.
type GroupInfo struct {
	JID       types.JID  // The group ID in question
	Notify    string     // Seems like a top-level type for the invite
	Sender    *types.JID // The user who made the change. Doesn't seem to be present when notify=invite
	SenderPN  *types.JID // The phone number of the user who made the change, if Sender is a LID.
	Timestamp time.Time  // The time when the change occurred

	Name      *types.GroupName      // Group name change
	Topic     *types.GroupTopic     // Group topic (description) change
	Locked    *types.GroupLocked    // Group locked status change (can only admins edit group info?)
	Announce  *types.GroupAnnounce  // Group announce status change (can only admins send messages?)
	Ephemeral *types.GroupEphemeral // Disappearing messages change

	MembershipApprovalMode *types.GroupMembershipApprovalMode // Membership approval mode change
	AllowAdminReports      *types.GroupAllowAdminReports      // Group allow-admin-reports setting change
	AdminReportReceived    bool                               // Whether a new message report was submitted to admins

	Delete *types.GroupDelete

	Link   *types.GroupLinkChange
	Unlink *types.GroupLinkChange

	NewInviteLink *string // Group invite link change

	PrevParticipantVersionID string
	ParticipantVersionID     string

	JoinReason string // This will be "invite" if the user joined via invite link

	Join  []types.JID // Users who joined or were added the group
	Leave []types.JID // Users who left or were removed from the group

	Promote        []types.JID // Users who were promoted to admins
	Demote         []types.JID // Users who were demoted to normal users
	Modify         []types.JID // New JIDs for participants who changed their phone number (Sender is the old JID)
	Suspended      bool        // whether the group is suspended
	Unsuspended    bool        // whether the group is unsuspended
	UnknownChanges []*waBinary.Node
}

// CommunityOwnerUpdate is emitted when a community's ownership is transferred to another admin.
type CommunityOwnerUpdate struct {
	Mex        MexNotificationData
	JID        types.JID
	OldOwner   types.JID
	OldOwnerPN types.JID
	Notify     string
	NewOwner   types.JID
	Timestamp  time.Time
}

// GroupMemberTag is emitted when a group member sets or clears their member tag,
// either live or recovered via placeholder message resend. An empty Label means
// the member cleared their tag.
type GroupMemberTag struct {
	Chat                 types.JID       // The group chat JID
	Sender               types.JID       // The member who changed their tag
	SenderAlt            types.JID       // Alternative address of the member, if known
	Label                string          // The new tag, or empty if cleared
	Timestamp            time.Time       // Label timestamp from MemberLabel
	MessageID            types.MessageID // Message ID carrying the tag update
	IsFromMe             bool            // Whether this update was sent by our own account
	UnavailableRequestID types.MessageID // Non-empty when recovered via placeholder resend
}

// ChatTheme is emitted when someone changes or removes the theme everyone in a group or private chat sees.
//
// Changes can arrive out of order, so keep the one with the newest Timestamp. In a group where only
// admins can edit the info, phones ignore a theme from anyone else. That is not checked here.
type ChatTheme struct {
	Chat      types.JID       // The group or private chat
	Sender    types.JID       // The person who changed the theme
	SenderAlt types.JID       // The other address of that person, if known
	IsFromMe  bool            // Whether our own account made the change
	MessageID types.MessageID // The message that carried the change
	Timestamp time.Time       // When the theme was set, by the sender's clock

	// The new theme, or nil if it was removed. A color scheme or wallpaper that is missing did not change.
	Theme *waE2E.ChatThemeSetting
}

// Picture is emitted when a user's profile picture or group's photo is changed.
//
// You can use Client.GetProfilePictureInfo to get the actual image URL after this event.
type Picture struct {
	JID       types.JID // The user or group ID where the picture was changed.
	Author    types.JID // The user who changed the picture.
	Timestamp time.Time // The timestamp when the picture was changed.
	Remove    bool      // True if the picture was removed.
	PictureID string    // The new picture ID if it was not removed.
}

// UserAbout is emitted when a user's about status is changed.
type UserAbout struct {
	JID       types.JID // The user whose status was changed
	Status    string    // The new status
	Timestamp time.Time // The timestamp when the status was changed.
}

// IdentityChange is emitted when another user changes their primary device.
type IdentityChange struct {
	JID       types.JID
	Timestamp time.Time

	// Implicit will be set to true if the event was triggered by an untrusted identity error,
	// rather than an identity change notification from the server.
	Implicit bool
}

// PrivacySettings is emitted when the user changes their privacy settings.
type PrivacySettings struct {
	NewSettings         types.PrivacySettings
	GroupAddChanged     bool
	LastSeenChanged     bool
	StatusChanged       bool
	ProfileChanged      bool
	ReadReceiptsChanged bool
	OnlineChanged       bool
	CallAddChanged      bool
	MessagesChanged     bool
	DefenseChanged      bool
	StickersChanged     bool
}

// OfflineSyncPreview is emitted right after connecting if the server is going to send events that the client missed during downtime.
type OfflineSyncPreview struct {
	Total int

	AppDataChanges int
	Messages       int
	Notifications  int
	Receipts       int
}

// OfflineSyncCompleted is emitted after the server has finished sending missed events.
type OfflineSyncCompleted struct {
	Count int
}

type MediaRetryError struct {
	Code int
}

// MediaRetry is emitted when the phone sends a response to a media retry request.
type MediaRetry struct {
	Ciphertext []byte
	IV         []byte

	// Sometimes there's an unencrypted media retry error. In these cases, Ciphertext and IV will be nil.
	Error *MediaRetryError

	Timestamp time.Time // The time of the response.

	MessageID types.MessageID // The ID of the message.
	ChatID    types.JID       // The chat ID where the message was sent.
	SenderID  types.JID       // The user who sent the message. Only present in groups.
	FromMe    bool            // Whether the message was sent by the current user or someone else.
}

type BlocklistAction string

const (
	BlocklistActionDefault BlocklistAction = ""
	BlocklistActionModify  BlocklistAction = "modify"
)

// Blocklist is emitted when the user's blocked user list is changed.
type Blocklist struct {
	// Action specifies what happened. If it's empty, there should be a list of changes in the Changes list.
	// If it's "modify", then the Changes list will be empty and the whole blocklist should be re-requested.
	Action    BlocklistAction
	DHash     string
	PrevDHash string
	Changes   []BlocklistChange
}

type BlocklistChangeAction string

const (
	BlocklistChangeActionBlock   BlocklistChangeAction = "block"
	BlocklistChangeActionUnblock BlocklistChangeAction = "unblock"
)

type BlocklistChange struct {
	JID    types.JID
	Action BlocklistChangeAction
}

type MexNotificationData struct {
	Timestamp time.Time
	OpName    string
}

type NewsletterJoin struct {
	Mex MexNotificationData `json:"-"`
	types.NewsletterMetadata
}

type NewsletterLeave struct {
	Mex  MexNotificationData  `json:"-"`
	ID   types.JID            `json:"id"`
	Role types.NewsletterRole `json:"role"`
}

type NewsletterMuteChange struct {
	Mex  MexNotificationData       `json:"-"`
	ID   types.JID                 `json:"id"`
	Mute types.NewsletterMuteState `json:"mute"`
}

type NewsletterMilestone struct {
	Mex             MexNotificationData   `json:"-"`
	ID              types.JID             `json:"newsletter_id"`
	MessageServerID types.MessageServerID `json:"message_server_id,string"`
	Type            string                `json:"type"`
	Value           int                   `json:"value"`
	ReactionCode    string                `json:"reaction_code"`
}

type NewsletterLiveUpdate struct {
	JID      types.JID
	Time     time.Time
	Messages []*types.NewsletterMessage
}

type NewsletterUserRef struct {
	ID types.JID `json:"id"`
}

type NewsletterUserSettingChange struct {
	Mex     MexNotificationData         `json:"-"`
	ID      types.JID                   `json:"id"`
	Setting types.NewsletterUserSetting `json:"setting"`
}

type NewsletterStateChange struct {
	Mex         MexNotificationData          `json:"-"`
	ID          types.JID                    `json:"id"`
	IsRequestor bool                         `json:"is_requestor"`
	State       types.WrappedNewsletterState `json:"state"`
}

type NewsletterMetadataUpdate struct {
	Mex MexNotificationData `json:"-"`
	types.NewsletterMetadata
}

type NewsletterGeoState struct {
	CountryCode string                       `json:"country_code"`
	State       types.WrappedNewsletterState `json:"state"`
}

type NewsletterMessageDeliveryIssue struct {
	Code string `json:"code"`
}

type NewsletterMessageDeliveryUpdate struct {
	ServerID types.MessageServerID          `json:"server_id"`
	Issue    NewsletterMessageDeliveryIssue `json:"issue"`
}

type NewsletterAdminMetadataUpdate struct {
	Mex                 MexNotificationData               `json:"-"`
	ID                  types.JID                         `json:"id"`
	GeoStates           []NewsletterGeoState              `json:"geo_states,omitempty"`
	MessageUpdates      []NewsletterMessageDeliveryUpdate `json:"message_updates,omitempty"`
	AdminSettings       *types.NewsletterAdminSettings    `json:"admin_settings,omitempty"`
	AdminProfile        *types.NewsletterAdminProfile     `json:"admin_profile,omitempty"`
	AdminProfilePresent bool                              `json:"-"`
}

type NewsletterOwnerMetadataUpdate struct {
	Mex        MexNotificationData             `json:"-"`
	ID         types.JID                       `json:"id"`
	Actor      *NewsletterUserRef              `json:"actor,omitempty"`
	ThreadMeta *types.NewsletterThreadMetadata `json:"thread_metadata,omitempty"`
}

type NewsletterAdminRoleChange struct {
	Mex         MexNotificationData  `json:"-"`
	ID          types.JID            `json:"id"`
	User        NewsletterUserRef    `json:"user"`
	Admin       *NewsletterUserRef   `json:"admin,omitempty"`
	UserNewRole types.NewsletterRole `json:"user_new_role"`
}

type NewsletterAdminPromote struct {
	NewsletterAdminRoleChange
}

type NewsletterAdminDemote struct {
	NewsletterAdminRoleChange
}

type NewsletterAdminInviteRevoke struct {
	Mex   MexNotificationData `json:"-"`
	ID    types.JID           `json:"id"`
	Actor NewsletterUserRef   `json:"actor"`
	User  NewsletterUserRef   `json:"user"`
}

type NewsletterAdminProfileReplace struct {
	Mex          MexNotificationData           `json:"-"`
	ID           types.JID                     `json:"id"`
	AdminProfile *types.NewsletterAdminProfile `json:"admin_profile"`
}

type NewsletterBlockUser struct {
	Mex              MexNotificationData   `json:"-"`
	ID               types.JID             `json:"newsletter_id"`
	ServerID         types.MessageServerID `json:"server_id"`
	ResponseServerID types.MessageServerID `json:"response_server_id"`
}

// NewsletterAIContentUpdate is emitted when a channel message or status receives
// a self-disclosed AI-content label notification via MEX.
type NewsletterAIContentUpdate struct {
	Mex             MexNotificationData              `json:"-"`
	ID              types.JID                        `json:"newsletter_id"`
	MessageServerID types.MessageServerID            `json:"server_id"`
	MessageType     types.NewsletterLabelMessageType `json:"message_type"`
}

// NewsletterPaidPartnershipUpdate is emitted when a channel message or status
// receives a paid-partnership disclosure notification via MEX.
type NewsletterPaidPartnershipUpdate struct {
	Mex             MexNotificationData              `json:"-"`
	ID              types.JID                        `json:"newsletter_id"`
	MessageServerID types.MessageServerID            `json:"server_id"`
	MessageType     types.NewsletterLabelMessageType `json:"message_type"`
}

// NewsletterQuestionResponseStateChange is emitted when an admin hides, stars,
// or unstars a question response via MEX notification.
type NewsletterQuestionResponseStateChange struct {
	Mex              MexNotificationData                   `json:"-"`
	ID               types.JID                             `json:"newsletter_id,omitempty"`
	QuestionServerID types.MessageServerID                 `json:"server_id"`
	ResponseServerID string                                `json:"response_server_id"`
	State            types.NewsletterQuestionResponseState `json:"response_state"`
}

// NewsletterQuestionResponseReaction is emitted when a channel reacts to or
// removes a reaction from a follower's question response.
type NewsletterQuestionResponseReaction struct {
	JID              types.JID
	Time             time.Time
	QuestionServerID types.MessageServerID
	ResponseID       types.MessageID
	ReactionCode     string // Empty when the reaction was revoked.
	Offline          bool
	Message          *waE2E.Message
}

type NotifyAccountReachoutTimelock struct {
	Mex                 MexNotificationData `json:"-"`
	EnforcementType     string              `json:"enforcement_type,omitempty"`
	IsActive            bool                `json:"is_active,omitzero"`
	TimeEnforcementEnds jsontime.UnixString `json:"time_enforcement_ends,omitzero"`
}

// GroupLimitSharing is emitted when a group's limit-sharing (advanced chat
// privacy) setting changes via NotificationGroupLimitSharingPropertyUpdate.
type GroupLimitSharing struct {
	Mex                     MexNotificationData
	GroupJID                types.JID
	UpdatedBy               types.JID
	UpdateTime              time.Time
	SharingLimited          bool
	Trigger                 waCommon.LimitSharing_Trigger
	CompanionSharingLimited *bool
}

// TextStatusUpdate is emitted when a MEX TextStatusUpdateNotification
// (xwa2_notify_text_status_on_update) arrives.
type TextStatusUpdate struct {
	Mex MexNotificationData
	types.TextStatus
}

// TextStatusSideSubUpdate is emitted when a MEX TextStatusUpdateNotificationSideSub
// (xwa2_notify_text_status_on_update_side_sub) arrives. The server only includes a
// contact hash, signalling that the caller should re-fetch the contact's text status.
type TextStatusSideSubUpdate struct {
	Mex  MexNotificationData
	Hash string
}
