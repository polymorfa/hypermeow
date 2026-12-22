// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.mau.fi/util/random"
	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

// EventOptions defines fields for building a calendar event creation, edit, or cancellation message.
type EventOptions struct {
	Name               string
	Description        string
	StartTime          time.Time
	EndTime            time.Time
	Location           *waE2E.LocationMessage
	JoinLink           string
	ExtraGuestsAllowed *bool
	IsScheduleCall     *bool
	// ReminderOffsetSec enables the event reminder (EventMessage.HasReminder=true)
	// with the given non-negative offset in seconds before the event starts.
	// Leave nil to omit reminder fields.
	ReminderOffsetSec *int64
}

func buildEventMessageProto(opts EventOptions, canceled bool) (*waE2E.EventMessage, error) {
	name := strings.TrimSpace(opts.Name)
	if name == "" {
		return nil, errors.New("event name cannot be empty")
	}
	if opts.StartTime.IsZero() || opts.StartTime.Unix() <= 0 {
		return nil, errors.New("event start time must be set")
	}
	startUnix := opts.StartTime.Unix()
	msg := &waE2E.EventMessage{
		Name:       new(name),
		StartTime:  new(startUnix),
		IsCanceled: new(canceled),
	}
	if desc := strings.TrimSpace(opts.Description); desc != "" {
		msg.Description = new(desc)
	}
	if !opts.EndTime.IsZero() {
		endUnix := opts.EndTime.Unix()
		if endUnix < startUnix {
			return nil, errors.New("event end time cannot be before start time")
		}
		msg.EndTime = new(endUnix)
	}
	if opts.Location != nil {
		if (opts.Location.DegreesLatitude == nil) != (opts.Location.DegreesLongitude == nil) {
			return nil, errors.New("event location must specify both latitude and longitude or neither")
		}
		msg.Location = proto.Clone(opts.Location).(*waE2E.LocationMessage)
	}
	if opts.JoinLink != "" {
		msg.JoinLink = new(opts.JoinLink)
	}
	if opts.ExtraGuestsAllowed != nil {
		msg.ExtraGuestsAllowed = new(*opts.ExtraGuestsAllowed)
	}
	if opts.IsScheduleCall != nil {
		msg.IsScheduleCall = new(*opts.IsScheduleCall)
	}
	if opts.ReminderOffsetSec != nil {
		if *opts.ReminderOffsetSec < 0 {
			return nil, errors.New("event reminder offset cannot be negative")
		}
		msg.HasReminder = new(true)
		msg.ReminderOffsetSec = new(*opts.ReminderOffsetSec)
	}
	return msg, nil
}

func validateEventMessageProto(event *waE2E.EventMessage) error {
	if event == nil {
		return errors.New("event message cannot be nil")
	}
	if strings.TrimSpace(event.GetName()) == "" {
		return errors.New("event name cannot be empty")
	}
	if event.StartTime == nil || event.GetStartTime() <= 0 {
		return errors.New("event start time must be set")
	}
	if event.IsCanceled == nil {
		return errors.New("event isCanceled status must be set")
	}
	if event.EndTime != nil && event.GetEndTime() < event.GetStartTime() {
		return errors.New("event end time cannot be before start time")
	}
	if loc := event.GetLocation(); loc != nil && (loc.DegreesLatitude == nil) != (loc.DegreesLongitude == nil) {
		return errors.New("event location must specify both latitude and longitude or neither")
	}
	if event.ReminderOffsetSec != nil && event.GetReminderOffsetSec() < 0 {
		return errors.New("event reminder offset cannot be negative")
	}
	return nil
}

func validateEventParentInfo(eventInfo *types.MessageInfo) error {
	if eventInfo == nil {
		return errors.New("event message info cannot be nil")
	}
	if eventInfo.ID == "" {
		return errors.New("event message ID cannot be empty")
	}
	if eventInfo.Chat.IsEmpty() {
		return errors.New("event chat JID cannot be empty")
	}
	if eventInfo.Sender.IsEmpty() {
		return errors.New("event sender JID cannot be empty")
	}
	return nil
}

func getEventKeyFromInfo(msgInfo *types.MessageInfo) *waCommon.MessageKey {
	key := &waCommon.MessageKey{
		RemoteJID: new(msgInfo.Chat.ToNonAD().String()),
		FromMe:    new(msgInfo.IsFromMe),
		ID:        new(msgInfo.ID),
	}
	if msgInfo.IsGroup {
		key.Participant = new(msgInfo.Sender.ToNonAD().String())
	}
	return key
}

// BuildEventCreation builds a calendar event creation message with a fresh 32-byte message secret.
// The returned message can be sent normally with Client.SendMessage.
func (cli *Client) BuildEventCreation(opts EventOptions) (*waE2E.Message, error) {
	eventMsg, err := buildEventMessageProto(opts, false)
	if err != nil {
		return nil, err
	}
	return &waE2E.Message{
		EventMessage: eventMsg,
		MessageContextInfo: &waE2E.MessageContextInfo{
			MessageSecret: random.Bytes(32),
		},
	}, nil
}

// EncryptEventEdit encrypts an event edit or cancellation as a SecretEncryptedMessage (EVENT_EDIT).
// This is a lower-level helper; BuildEventEdit and BuildEventCancel are recommended.
func (cli *Client) EncryptEventEdit(ctx context.Context, eventInfo *types.MessageInfo, edited *waE2E.EventMessage) (*waE2E.SecretEncryptedMessage, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if err := validateEventParentInfo(eventInfo); err != nil {
		return nil, err
	}
	if err := validateEventMessageProto(edited); err != nil {
		return nil, err
	}
	targetKey := getEventKeyFromInfo(eventInfo)
	inner := &waE2E.Message{
		ProtocolMessage: &waE2E.ProtocolMessage{
			Key:         targetKey,
			Type:        waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
			TimestampMS: new(time.Now().UnixMilli()),
			EditedMessage: &waE2E.Message{
				EventMessage: edited,
			},
		},
	}
	plaintext, err := proto.Marshal(inner)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal event edit protobuf: %w", err)
	}
	ownID := cli.getOwnLID()
	if eventInfo.Sender.Server == types.DefaultUserServer {
		ownID = cli.getOwnID()
	}
	ciphertext, iv, err := cli.encryptMsgSecret(ctx, ownID, eventInfo.Chat, eventInfo.Sender, eventInfo.ID, EncSecretEventEdit, plaintext)
	if err != nil {
		return nil, fmt.Errorf("failed to encrypt event edit: %w", err)
	}
	return &waE2E.SecretEncryptedMessage{
		TargetMessageKey: targetKey,
		EncPayload:       ciphertext,
		EncIV:            iv,
		SecretEncType:    waE2E.SecretEncryptedMessage_EVENT_EDIT.Enum(),
	}, nil
}

// BuildEventEdit builds an encrypted edit message for an existing calendar event.
// The returned message can be sent normally with Client.SendMessage.
func (cli *Client) BuildEventEdit(ctx context.Context, eventInfo *types.MessageInfo, opts EventOptions) (*waE2E.Message, error) {
	edited, err := buildEventMessageProto(opts, false)
	if err != nil {
		return nil, err
	}
	enc, err := cli.EncryptEventEdit(ctx, eventInfo, edited)
	if err != nil {
		return nil, err
	}
	return &waE2E.Message{SecretEncryptedMessage: enc}, nil
}

// BuildEventCancel builds an encrypted cancellation message for an existing calendar event.
// WhatsApp represents a cancellation as an EVENT_EDIT carrying the event fields with IsCanceled=true.
func (cli *Client) BuildEventCancel(ctx context.Context, eventInfo *types.MessageInfo, opts EventOptions) (*waE2E.Message, error) {
	canceled, err := buildEventMessageProto(opts, true)
	if err != nil {
		return nil, err
	}
	enc, err := cli.EncryptEventEdit(ctx, eventInfo, canceled)
	if err != nil {
		return nil, err
	}
	return &waE2E.Message{SecretEncryptedMessage: enc}, nil
}

// EncryptEventResponse encrypts a calendar event RSVP response.
// This is a lower-level helper; BuildEventResponse is recommended.
func (cli *Client) EncryptEventResponse(ctx context.Context, eventInfo *types.MessageInfo, response *waE2E.EventResponseMessage) (*waE2E.EncEventResponseMessage, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if err := validateEventParentInfo(eventInfo); err != nil {
		return nil, err
	}
	if response == nil {
		return nil, errors.New("event response cannot be nil")
	}
	switch response.GetResponse() {
	case waE2E.EventResponseMessage_GOING, waE2E.EventResponseMessage_NOT_GOING, waE2E.EventResponseMessage_MAYBE:
	default:
		return nil, fmt.Errorf("invalid event response type: %s", response.GetResponse().String())
	}
	if response.ExtraGuestCount != nil && response.GetExtraGuestCount() < 0 {
		return nil, errors.New("event response extra guest count cannot be negative")
	}
	toEncode := response
	if toEncode.TimestampMS == nil {
		toEncode = proto.Clone(response).(*waE2E.EventResponseMessage)
		toEncode.TimestampMS = new(time.Now().UnixMilli())
	}
	plaintext, err := proto.Marshal(toEncode)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal event response protobuf: %w", err)
	}
	ownID := cli.getOwnLID()
	if eventInfo.Sender.Server == types.DefaultUserServer {
		ownID = cli.getOwnID()
	}
	ciphertext, iv, err := cli.encryptMsgSecret(ctx, ownID, eventInfo.Chat, eventInfo.Sender, eventInfo.ID, EncSecretEventResponse, plaintext)
	if err != nil {
		return nil, fmt.Errorf("failed to encrypt event response: %w", err)
	}
	return &waE2E.EncEventResponseMessage{
		EventCreationMessageKey: getEventKeyFromInfo(eventInfo),
		EncPayload:              ciphertext,
		EncIV:                   iv,
	}, nil
}

// BuildEventResponse builds an encrypted RSVP response for a calendar event.
// Passing extraGuestCount > 0 records additional guests on the response.
// The returned message can be sent normally with Client.SendMessage.
func (cli *Client) BuildEventResponse(ctx context.Context, eventInfo *types.MessageInfo, response waE2E.EventResponseMessage_EventResponseType, extraGuestCount int32) (*waE2E.Message, error) {
	if extraGuestCount < 0 {
		return nil, errors.New("event response extra guest count cannot be negative")
	}
	respMsg := &waE2E.EventResponseMessage{
		Response:    response.Enum(),
		TimestampMS: new(time.Now().UnixMilli()),
	}
	if extraGuestCount > 0 {
		respMsg.ExtraGuestCount = new(extraGuestCount)
	}
	enc, err := cli.EncryptEventResponse(ctx, eventInfo, respMsg)
	if err != nil {
		return nil, err
	}
	return &waE2E.Message{EncEventResponseMessage: enc}, nil
}

// DecryptEventResponse decrypts an incoming encrypted calendar event RSVP response.
func (cli *Client) DecryptEventResponse(ctx context.Context, evt *events.Message) (*waE2E.EventResponseMessage, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if evt == nil || evt.Message == nil {
		return nil, ErrNotEncryptedEventResponseMessage
	}
	encResp := evt.Message.GetEncEventResponseMessage()
	if encResp == nil {
		return nil, ErrNotEncryptedEventResponseMessage
	}
	plaintext, err := cli.decryptMsgSecret(ctx, evt, EncSecretEventResponse, encResp, encResp.GetEventCreationMessageKey())
	if err != nil {
		return nil, fmt.Errorf("failed to decrypt event response: %w", err)
	}
	var msg waE2E.EventResponseMessage
	if err = proto.Unmarshal(plaintext, &msg); err != nil {
		return nil, fmt.Errorf("failed to decode event response protobuf: %w", err)
	}
	return &msg, nil
}

// DecryptEventEdit decrypts an incoming encrypted calendar event edit or cancellation
// (SecretEncryptedMessage with SecretEncType EVENT_EDIT), verifying that the sender matches
// the original event creator and that the inner edit targets the same event message ID.
func (cli *Client) DecryptEventEdit(ctx context.Context, evt *events.Message) (*waE2E.EventMessage, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if evt == nil || evt.Message == nil {
		return nil, ErrNotEventEditMessage
	}
	encMsg := evt.Message.GetSecretEncryptedMessage()
	if encMsg == nil || encMsg.GetSecretEncType() != waE2E.SecretEncryptedMessage_EVENT_EDIT {
		return nil, ErrNotEventEditMessage
	}
	targetKey := encMsg.GetTargetMessageKey()
	origSender, err := getOrigSenderFromKey(evt, targetKey)
	if err != nil {
		return nil, err
	}
	if !cli.isSameUser(ctx, origSender, evt.Info.Sender) {
		return nil, fmt.Errorf("event edit sender %s does not match original event sender %s", evt.Info.Sender, origSender)
	}
	decrypted, err := cli.DecryptSecretEncryptedMessage(ctx, evt)
	if err != nil {
		return nil, fmt.Errorf("failed to decrypt event edit: %w", err)
	}
	protoMsg := decrypted.GetProtocolMessage()
	if protoMsg == nil || protoMsg.GetType() != waE2E.ProtocolMessage_MESSAGE_EDIT {
		return nil, errors.New("decrypted event edit does not contain a MESSAGE_EDIT protocol message")
	}
	if editedID := protoMsg.GetKey().GetID(); editedID != "" && editedID != targetKey.GetID() {
		return nil, fmt.Errorf("event edit inner key ID %q does not match target key ID %q", editedID, targetKey.GetID())
	}
	editedEvent := protoMsg.GetEditedMessage().GetEventMessage()
	if editedEvent == nil {
		return nil, errors.New("decrypted event edit does not contain an EventMessage")
	}
	return editedEvent, nil
}

func (cli *Client) isSameUser(ctx context.Context, a, b types.JID) bool {
	aPlain := a.ToNonAD()
	bPlain := b.ToNonAD()
	if aPlain.IsEmpty() || bPlain.IsEmpty() {
		return false
	}
	if aPlain == bPlain {
		return true
	}
	if cli.Store == nil || cli.Store.LIDs == nil {
		return false
	}
	if aPlain.Server == types.HiddenUserServer && bPlain.Server == types.DefaultUserServer {
		if lid, err := cli.Store.LIDs.GetLIDForPN(ctx, bPlain); err == nil && !lid.IsEmpty() && lid.ToNonAD() == aPlain {
			return true
		}
		if pn, err := cli.Store.LIDs.GetPNForLID(ctx, aPlain); err == nil && !pn.IsEmpty() && pn.ToNonAD() == bPlain {
			return true
		}
	} else if aPlain.Server == types.DefaultUserServer && bPlain.Server == types.HiddenUserServer {
		if lid, err := cli.Store.LIDs.GetLIDForPN(ctx, aPlain); err == nil && !lid.IsEmpty() && lid.ToNonAD() == bPlain {
			return true
		}
		if pn, err := cli.Store.LIDs.GetPNForLID(ctx, bPlain); err == nil && !pn.IsEmpty() && pn.ToNonAD() == aPlain {
			return true
		}
	}
	return false
}
