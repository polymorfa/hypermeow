// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"errors"
	"time"

	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

// DefaultPinDuration is the default expiry of a pin in WhatsApp Web.
const DefaultPinDuration = 7 * 24 * time.Hour

func actionTargetKey(target *types.MessageInfo) (*waCommon.MessageKey, error) {
	if target == nil || !validStanzaID(target.ID) || !validMessageJID(target.Chat) || !validMessageUser(target.Sender) || target.Chat.Server != types.GroupServer && !validMessageUser(target.Chat) {
		return nil, errors.New("invalid message action target")
	}
	info := *target
	info.Chat = info.Chat.ToNonAD()
	info.Sender = info.Sender.ToNonAD()
	info.IsGroup = info.Chat.Server == types.GroupServer
	return getKeyFromInfo(&info), nil
}

// BuildPin builds a pin for one, seven or thirty days. Zero selects seven
// days for a pin and is required for an unpin.
func BuildPin(target *types.MessageInfo, action waE2E.PinInChatMessage_Type, duration time.Duration) (*waE2E.Message, error) {
	key, err := actionTargetKey(target)
	if err != nil {
		return nil, err
	}
	switch action {
	case waE2E.PinInChatMessage_PIN_FOR_ALL:
		switch duration {
		case 0:
			duration = DefaultPinDuration
		case 24 * time.Hour, DefaultPinDuration, 30 * 24 * time.Hour:
		default:
			return nil, errors.New("invalid pin duration")
		}
	case waE2E.PinInChatMessage_UNPIN_FOR_ALL:
		if duration != 0 {
			return nil, errors.New("unpin requires zero duration")
		}
	default:
		return nil, errors.New("invalid pin action")
	}
	return &waE2E.Message{
		PinInChatMessage:   &waE2E.PinInChatMessage{Key: key, Type: action.Enum(), SenderTimestampMS: new(time.Now().UnixMilli())},
		MessageContextInfo: &waE2E.MessageContextInfo{MessageAddOnDurationInSecs: new(uint32(duration / time.Second))},
	}, nil
}

// BuildKeepInChat builds a keep or undo action for an eligible disappearing message.
func BuildKeepInChat(target *types.MessageInfo, action waE2E.KeepType) (*waE2E.Message, error) {
	key, err := actionTargetKey(target)
	if err != nil {
		return nil, err
	}
	if action != waE2E.KeepType_KEEP_FOR_ALL && action != waE2E.KeepType_UNDO_KEEP_FOR_ALL {
		return nil, errors.New("invalid keep action")
	}
	return &waE2E.Message{KeepInChatMessage: &waE2E.KeepInChatMessage{Key: key, KeepType: action.Enum(), TimestampMS: new(time.Now().UnixMilli())}}, nil
}

// PinUpdate describes a pin or unpin and its original target.
type PinUpdate struct {
	Target    types.MessageInfo
	Actor     types.JID
	Action    waE2E.PinInChatMessage_Type
	Timestamp time.Time
	Duration  time.Duration
}

// KeepInChatUpdate describes a keep or undo and its original target.
type KeepInChatUpdate struct {
	Target     types.MessageInfo
	Actor      types.JID
	Action     waE2E.KeepType
	Timestamp  time.Time
	SenderUndo bool
}

// ParsePinUpdate reads a relay or history pin action without changing local state.
func (cli *Client) ParsePinUpdate(evt *events.Message) (*PinUpdate, error) {
	if evt == nil || !singlePayload(evt.Message) || evt.Info.Edit != types.EditAttributePinInChat && (evt.SourceWebMsg == nil || evt.Info.Edit != "") {
		return nil, errors.New("invalid pin envelope")
	}
	p := evt.Message.PinInChatMessage
	ctx := evt.Message.MessageContextInfo
	if p == nil || ctx == nil || ctx.MessageAddOnDurationInSecs == nil || !validActionTime(p.GetSenderTimestampMS()) {
		return nil, errors.New("incomplete pin message")
	}
	duration := time.Duration(ctx.GetMessageAddOnDurationInSecs()) * time.Second
	switch p.GetType() {
	case waE2E.PinInChatMessage_PIN_FOR_ALL:
		if duration == 0 {
			return nil, errors.New("missing finite pin duration")
		}
	case waE2E.PinInChatMessage_UNPIN_FOR_ALL:
		if duration != 0 {
			return nil, errors.New("unexpected unpin duration")
		}
	default:
		return nil, errors.New("unknown pin action")
	}
	target, err := actionTarget(cli, &evt.Info, p.Key)
	if err != nil {
		return nil, err
	}
	return &PinUpdate{Target: target, Actor: evt.Info.Sender.ToNonAD(), Action: p.GetType(), Timestamp: time.UnixMilli(p.GetSenderTimestampMS()), Duration: duration}, nil
}

// ParseKeepInChatUpdate reports whether the original author undid a keep.
func (cli *Client) ParseKeepInChatUpdate(evt *events.Message) (*KeepInChatUpdate, error) {
	if evt == nil || !singlePayload(evt.Message) {
		return nil, errors.New("invalid keep envelope")
	}
	k := evt.Message.KeepInChatMessage
	if k == nil || !validActionTime(k.GetTimestampMS()) || k.GetKeepType() != waE2E.KeepType_KEEP_FOR_ALL && k.GetKeepType() != waE2E.KeepType_UNDO_KEEP_FOR_ALL {
		return nil, errors.New("invalid keep action")
	}
	target, err := actionTarget(cli, &evt.Info, k.Key)
	if err != nil {
		return nil, err
	}
	actor := evt.Info.Sender.ToNonAD()
	undo := k.GetKeepType() == waE2E.KeepType_UNDO_KEEP_FOR_ALL && (actor == target.Sender || evt.Info.SenderAlt.ToNonAD() == target.Sender)
	return &KeepInChatUpdate{Target: target, Actor: actor, Action: k.GetKeepType(), Timestamp: time.UnixMilli(k.GetTimestampMS()), SenderUndo: undo}, nil
}

func validActionTime(ms int64) bool { return ms > 0 && ms <= 1<<53-1 }

// FromMe in the wire key is relative to the actor. In an incoming direct
// chat the remote JID in the key is our own address.
func actionTarget(cli *Client, info *types.MessageInfo, key *waCommon.MessageKey) (types.MessageInfo, error) {
	var target types.MessageInfo
	chat, actor := info.Chat.ToNonAD(), info.Sender.ToNonAD()
	if !validMessageUser(actor) || !validMessageJID(chat) || !validStanzaID(key.GetID()) || key.FromMe == nil {
		return target, errors.New("missing action target or actor")
	}
	target.ID = key.GetID()
	target.Chat = chat
	target.IsGroup = chat.Server == types.GroupServer
	target.Sender = actor
	target.IsFromMe = info.IsFromMe
	remote, err := types.ParseJID(key.GetRemoteJID())
	if err != nil || !validMessageJID(remote) || remote.ToNonAD().String() != key.GetRemoteJID() {
		return types.MessageInfo{}, errors.New("invalid action chat")
	}
	if target.IsGroup {
		if remote != chat {
			return types.MessageInfo{}, errors.New("action target is in another group")
		}
		if key.GetParticipant() != "" {
			participant, err := types.ParseJID(key.GetParticipant())
			if err != nil || !validMessageUser(participant) || participant.ToNonAD().String() != key.GetParticipant() {
				return types.MessageInfo{}, errors.New("invalid action participant")
			}
			if key.GetFromMe() {
				if participant != actor && participant != info.SenderAlt.ToNonAD() {
					return types.MessageInfo{}, errors.New("inconsistent action participant")
				}
			} else {
				target.Sender = participant
				target.IsFromMe = participant == cli.getOwnID().ToNonAD() || participant == cli.getOwnLID().ToNonAD()
			}
		} else if !key.GetFromMe() {
			return types.MessageInfo{}, errors.New("missing action participant")
		}
	} else {
		if !validMessageUser(chat) || !validMessageUser(remote) || key.GetParticipant() != "" {
			return types.MessageInfo{}, errors.New("invalid direct action target")
		}
		if info.IsFromMe {
			if remote != chat && remote != info.RecipientAlt.ToNonAD() {
				return types.MessageInfo{}, errors.New("wrong action recipient")
			}
		} else if remote != cli.getOwnID().ToNonAD() && remote != cli.getOwnLID().ToNonAD() {
			return types.MessageInfo{}, errors.New("wrong action recipient")
		}
		if !key.GetFromMe() {
			target.Sender = remote
			target.IsFromMe = !info.IsFromMe
		}
	}
	return target, nil
}
