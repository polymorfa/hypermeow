// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package events

import (
	"time"

	"github.com/polymorfa/hypermeow/proto/waChatLockSettings"
	"github.com/polymorfa/hypermeow/proto/waSyncAction"
	"github.com/polymorfa/hypermeow/types"
)

// LockChat is emitted when a chat is explicitly locked or unlocked from another device.
// Locked is always populated from a present Action.Locked field; mutations missing an
// explicit lock state are dropped.
type LockChat struct {
	JID          types.JID
	Timestamp    time.Time
	Locked       bool
	Action       *waSyncAction.LockChatAction
	FromFullSync bool
}

// ChatLockSettings is emitted when the account's chat lock settings change from another device.
type ChatLockSettings struct {
	Timestamp       time.Time
	HideLockedChats bool
	HasSecretCode   bool
	Action          *waChatLockSettings.ChatLockSettings
	FromFullSync    bool
}

// Favorites is emitted when the user's ordered list of favorite chats changes from another device.
type Favorites struct {
	Timestamp    time.Time
	Favorites    []types.JID
	Action       *waSyncAction.FavoritesAction
	FromFullSync bool
}

// NoteEdit is emitted when a chat note is added, edited, or deleted from another device.
// When Deleted is true, ChatJID may be empty if omitted in the tombstone mutation.
type NoteEdit struct {
	NoteID       string
	ChatJID      types.JID
	Deleted      bool
	Timestamp    time.Time
	Action       *waSyncAction.NoteEditAction
	FromFullSync bool
}

// ThreadPin is emitted when an AI chat thread is pinned or unpinned from another device.
type ThreadPin struct {
	ChatJID      types.JID
	ThreadID     string
	Pinned       bool
	Timestamp    time.Time
	Action       *waSyncAction.ThreadPinAction
	FromFullSync bool
}

// LabelReordering is emitted when the display order of labels changes from any device.
type LabelReordering struct {
	Timestamp      time.Time
	SortedLabelIDs []int32
	Action         *waSyncAction.LabelReorderingAction
	FromFullSync   bool
}

// LabelSublist is emitted when a chat's label sublist assignment is set or removed from any device.
// When Removed is true, Action is nil and SubListID is zero.
type LabelSublist struct {
	JID          types.JID
	PredefinedID int32
	SubListID    int32
	Removed      bool
	Timestamp    time.Time
	Action       *waSyncAction.LabelSublistAction
	FromFullSync bool
}

// CallLog is emitted when a call log entry is synced or removed from another device.
// IsIncoming reflects the call_log index direction flag ("1" for incoming, "0" for outgoing).
// When Removed is true, Action is nil.
type CallLog struct {
	CallCreatorJID types.JID
	CallID         string
	IsIncoming     bool
	Removed        bool
	Timestamp      time.Time
	Action         *waSyncAction.CallLogAction
	FromFullSync   bool
}
