// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package events

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/polymorfa/hypermeow/types"
)

// ScheduledMessagePostStatus is the server status reported by
// NotificationScheduledMessagePost.
type ScheduledMessagePostStatus string

const (
	ScheduledMessagePostStatusSuccess ScheduledMessagePostStatus = "SUCCESS"
)

// ScheduledMessagePost is emitted on NotificationScheduledMessagePost
// (xwa2_notify_scheduled_message_post).
//
// It reports the server's scheduled-post status for a message previously
// scheduled by this account. It carries no message payload or reveal key and
// is not a delivered Message event.
type ScheduledMessagePost struct {
	Mex         MexNotificationData
	RevealKeyID string
	Status      ScheduledMessagePostStatus
}

// IsSuccess reports whether the server reported status "SUCCESS".
func (evt *ScheduledMessagePost) IsSuccess() bool {
	return evt != nil && evt.Status == ScheduledMessagePostStatusSuccess
}

func (evt *ScheduledMessagePost) UnmarshalJSON(data []byte) error {
	var wire struct {
		RevealKeyID string                     `json:"rkid"`
		Status      ScheduledMessagePostStatus `json:"status"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	if strings.TrimSpace(wire.RevealKeyID) == "" {
		return errors.New("scheduled message post notification missing rkid")
	}
	if strings.TrimSpace(string(wire.Status)) == "" {
		return errors.New("scheduled message post notification missing status")
	}
	*evt = ScheduledMessagePost{
		RevealKeyID: wire.RevealKeyID,
		Status:      wire.Status,
	}
	return nil
}

// ScheduledMessageReveal is emitted on NotificationScheduledMessageReveal
// (xwa2_notify_scheduled_message_reveal).
//
// It delivers the 32-byte reveal key used to decrypt a received scheduled
// message identified by RevealKeyID.
type ScheduledMessageReveal struct {
	Mex         MexNotificationData
	RevealKeyID string
	RevealKey   []byte
	ChatJID     types.JID
	ScheduledAt time.Time
}

func (evt *ScheduledMessageReveal) UnmarshalJSON(data []byte) error {
	var wire struct {
		ChatJID        string          `json:"chat_jid"`
		RevealKey      string          `json:"rk"`
		RevealKeyID    string          `json:"rkid"`
		ScheduledTsSec json.RawMessage `json:"st"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	if strings.TrimSpace(wire.RevealKeyID) == "" {
		return errors.New("scheduled message reveal notification missing rkid")
	}
	revealKey, err := decodeScheduledRevealKey(wire.RevealKey)
	if err != nil {
		return err
	}
	var chatJID types.JID
	if wire.ChatJID != "" {
		if !strings.ContainsRune(wire.ChatJID, '@') {
			return fmt.Errorf("invalid chat_jid %q", wire.ChatJID)
		}
		parsed, err := types.ParseJID(wire.ChatJID)
		if err != nil || parsed.User == "" || parsed.Server == "" {
			return fmt.Errorf("invalid chat_jid %q", wire.ChatJID)
		}
		chatJID = parsed
	}
	stSec, hasST, err := parseFlexUint64Field(wire.ScheduledTsSec, "st")
	if err != nil {
		return err
	}
	*evt = ScheduledMessageReveal{
		RevealKeyID: wire.RevealKeyID,
		RevealKey:   revealKey,
		ChatJID:     chatJID,
	}
	if hasST && stSec > 0 {
		evt.ScheduledAt = time.Unix(stSec, 0).UTC()
	}
	return nil
}

func decodeScheduledRevealKey(raw string) ([]byte, error) {
	if raw == "" {
		return nil, errors.New("scheduled message reveal notification missing rk")
	}
	normalized := strings.NewReplacer("-", "+", "_", "/").Replace(raw)
	var (
		decoded []byte
		err     error
	)
	if strings.ContainsRune(normalized, '=') {
		decoded, err = base64.StdEncoding.DecodeString(normalized)
	} else {
		decoded, err = base64.RawStdEncoding.DecodeString(normalized)
	}
	if err != nil {
		return nil, fmt.Errorf("invalid scheduled message reveal key: %w", err)
	}
	if len(decoded) != 32 {
		return nil, fmt.Errorf("invalid scheduled message reveal key length %d, want 32", len(decoded))
	}
	return decoded, nil
}
