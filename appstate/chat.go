// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package appstate

import (
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waChatLockSettings"
	"github.com/polymorfa/hypermeow/proto/waServerSync"
	"github.com/polymorfa/hypermeow/proto/waSyncAction"
	"github.com/polymorfa/hypermeow/proto/waUserPassword"
	"github.com/polymorfa/hypermeow/types"
)

func isValidChatJID(jid types.JID) bool {
	return jid.User != "" && jid.Server != ""
}

// IsValidChatLockSecretCode reports whether secretCode satisfies WhatsApp Web's
// PBKDF2-HMAC-SHA512 chat lock secret-code format.
// Evidence: WAWebChatLockSettingsSync, whatsapp-1057172481, lines 32-47.
func IsValidChatLockSecretCode(secretCode *waUserPassword.UserPassword) bool {
	if secretCode == nil ||
		secretCode.Encoding == nil ||
		secretCode.Transformer == nil ||
		secretCode.GetTransformer() != waUserPassword.UserPassword_PBKDF2_HMAC_SHA512 ||
		len(secretCode.TransformedData) == 0 ||
		len(secretCode.TransformerArg) == 0 {
		return false
	}
	var hasIterations, hasSalt bool
	for _, arg := range secretCode.TransformerArg {
		if arg == nil || arg.Value == nil {
			continue
		}
		switch arg.GetKey() {
		case "iterations":
			if _, ok := arg.Value.Value.(*waUserPassword.UserPassword_TransformerArg_Value_AsUnsignedInteger); ok {
				hasIterations = true
			}
		case "salt":
			if v, ok := arg.Value.Value.(*waUserPassword.UserPassword_TransformerArg_Value_AsBlob); ok && v.AsBlob != nil {
				hasSalt = true
			}
		}
	}
	return hasIterations && hasSalt
}

// BuildLockChat builds a regular_low v7 mutation for locking or unlocking a chat.
// WhatsApp Web also unarchives and unpins a chat when it locks it. That is left to the caller.
// Evidence: WAWebLockChatSync, whatsapp-1057172481, lines 22-29, 71-81.
func BuildLockChat(target types.JID, locked bool) (PatchInfo, error) {
	if !isValidChatJID(target) {
		return PatchInfo{}, fmt.Errorf("chat lock requires a valid chat JID")
	}
	return PatchInfo{
		Type: WAPatchRegularLow,
		Mutations: []MutationInfo{{
			Index:   []string{IndexLock, target.String()},
			Version: 7,
			Value: &waSyncAction.SyncActionValue{
				LockChatAction: &waSyncAction.LockChatAction{
					Locked: proto.Bool(locked),
				},
			},
		}},
	}, nil
}

// BuildChatLockSettings builds a regular_low v7 mutation for account chat lock settings.
// Evidence: WAWebChatLockSettingsSync, whatsapp-1057172481, lines 13-48.
func BuildChatLockSettings(hideLockedChats bool, secretCode *waUserPassword.UserPassword) (PatchInfo, error) {
	var clonedSecretCode *waUserPassword.UserPassword
	if secretCode != nil {
		if !IsValidChatLockSecretCode(secretCode) {
			return PatchInfo{}, fmt.Errorf("chat lock secret code requires encoding, PBKDF2_HMAC_SHA512 transformer, transformed data, iterations and salt")
		}
		clonedSecretCode = proto.Clone(secretCode).(*waUserPassword.UserPassword)
	}
	return PatchInfo{
		Type: WAPatchRegularLow,
		Mutations: []MutationInfo{{
			Index:   []string{IndexSettingChatLock},
			Version: 7,
			Value: &waSyncAction.SyncActionValue{
				ChatLockSettings: &waChatLockSettings.ChatLockSettings{
					HideLockedChats: proto.Bool(hideLockedChats),
					SecretCode:      clonedSecretCode,
				},
			},
		}},
	}, nil
}

// BuildFavorites builds a regular_high v1 mutation replacing the ordered list of favorite chats.
// An empty slice clears the favorites list.
// Evidence: WAWebFavoritesSync, whatsapp-1057172481, lines 19-26, 84-113.
func BuildFavorites(chats []types.JID) (PatchInfo, error) {
	favorites := make([]*waSyncAction.FavoritesAction_Favorite, 0, len(chats))
	for _, chat := range chats {
		if !isValidChatJID(chat) {
			return PatchInfo{}, fmt.Errorf("favorites entry requires a valid chat JID")
		}
		favorites = append(favorites, &waSyncAction.FavoritesAction_Favorite{
			ID: proto.String(chat.String()),
		})
	}
	return PatchInfo{
		Type: WAPatchRegularHigh,
		Mutations: []MutationInfo{{
			Index:   []string{IndexFavorites},
			Version: 1,
			Value: &waSyncAction.SyncActionValue{
				FavoritesAction: &waSyncAction.FavoritesAction{
					Favorites: favorites,
				},
			},
		}},
	}, nil
}

// GenerateNoteID computes WhatsApp Web's deterministic note ID for a chat JID:
// standard base64 of SHA-256(chat.String()). Returns empty string for an invalid JID.
// Evidence: WAWebNotesIdUtils, whatsapp-1057172481, line 7; WACryptoSha256, lines 6-15.
func GenerateNoteID(chat types.JID) string {
	if !isValidChatJID(chat) {
		return ""
	}
	sum := sha256.Sum256([]byte(chat.String()))
	return base64.StdEncoding.EncodeToString(sum[:])
}

// BuildNoteEdit builds a regular_low v7 mutation for adding or editing a chat note.
// If noteID is empty, it is derived with GenerateNoteID(chat).
// If createdAt is zero, the current time is used.
// Evidence: WAWebNoteSync, whatsapp-1057172481, lines 24-31, 88-104.
func BuildNoteEdit(noteID string, chat types.JID, noteType waSyncAction.NoteEditAction_NoteType, content string, createdAt time.Time) (PatchInfo, error) {
	if !isValidChatJID(chat) {
		return PatchInfo{}, fmt.Errorf("note edit requires a valid chat JID")
	}
	if noteType != waSyncAction.NoteEditAction_UNSTRUCTURED && noteType != waSyncAction.NoteEditAction_STRUCTURED {
		return PatchInfo{}, fmt.Errorf("invalid note type %v", noteType)
	}
	if noteID == "" {
		noteID = GenerateNoteID(chat)
	}
	if createdAt.IsZero() {
		createdAt = time.Now()
	}
	return PatchInfo{
		Type: WAPatchRegularLow,
		Mutations: []MutationInfo{{
			Index:   []string{IndexNoteEdit, noteID},
			Version: 7,
			Value: &waSyncAction.SyncActionValue{
				NoteEditAction: &waSyncAction.NoteEditAction{
					Type:                noteType.Enum(),
					ChatJID:             proto.String(chat.String()),
					CreatedAt:           proto.Int64(createdAt.UnixMilli()),
					UnstructuredContent: proto.String(content),
				},
			},
		}},
	}, nil
}

// BuildNoteDelete builds a regular_low v7 tombstone mutation deleting a chat note by ID.
// Evidence: WAWebNoteSync, whatsapp-1057172481, lines 24-31, 42.
func BuildNoteDelete(noteID string) (PatchInfo, error) {
	if noteID == "" {
		return PatchInfo{}, fmt.Errorf("note delete requires a note ID")
	}
	return PatchInfo{
		Type: WAPatchRegularLow,
		Mutations: []MutationInfo{{
			Index:   []string{IndexNoteEdit, noteID},
			Version: 7,
			Value: &waSyncAction.SyncActionValue{
				NoteEditAction: &waSyncAction.NoteEditAction{
					Deleted: proto.Bool(true),
				},
			},
		}},
	}, nil
}

// BuildThreadPin builds a regular_low v7 mutation for pinning or unpinning an AI chat thread.
// WhatsApp Web ignores it unless chat is a bot.
// Evidence: WAWebAiThreadPinSync, whatsapp-1057172481, lines 27-38, 162-173.
func BuildThreadPin(chat types.JID, threadID string, pinned bool) (PatchInfo, error) {
	if !isValidChatJID(chat) || strings.TrimSpace(threadID) == "" {
		return PatchInfo{}, fmt.Errorf("thread pin requires a valid chat JID and thread ID")
	}
	return PatchInfo{
		Type: WAPatchRegularLow,
		Mutations: []MutationInfo{{
			Index:   []string{IndexThreadPin, chat.String(), threadID},
			Version: 7,
			Value: &waSyncAction.SyncActionValue{
				ThreadPinAction: &waSyncAction.ThreadPinAction{
					Pinned: proto.Bool(pinned),
				},
			},
		}},
	}, nil
}

// BuildLabelReordering builds a regular v3 mutation for setting the display order of labels.
// Evidence: WAWebLabelReorderingSync, whatsapp-1057172481, lines 18-25, 31-37; WAWebListsActions, lines 342, 356-364.
func BuildLabelReordering(sortedLabelIDs []int32) (PatchInfo, error) {
	if len(sortedLabelIDs) == 0 {
		return PatchInfo{}, fmt.Errorf("label reordering requires at least one label ID")
	}
	return PatchInfo{
		Type: WAPatchRegular,
		Mutations: []MutationInfo{{
			Index:   []string{IndexLabelReordering},
			Version: 3,
			Value: &waSyncAction.SyncActionValue{
				LabelReorderingAction: &waSyncAction.LabelReorderingAction{
					SortedLabelIDs: slices.Clone(sortedLabelIDs),
				},
			},
		}},
	}, nil
}

// BuildLabelSublist builds a regular v1 SET mutation assigning a chat to a sublist under predefinedID.
// Evidence: WAWebLabelSublistSync, whatsapp-1057172481, lines 23-30, 147-159; WAWebSyncdConst, lines 3, 12, 125.
func BuildLabelSublist(predefinedID int32, target types.JID, subListID int32) (PatchInfo, error) {
	if !isValidChatJID(target) {
		return PatchInfo{}, fmt.Errorf("label sublist requires a valid chat JID")
	}
	return PatchInfo{
		Type: WAPatchRegular,
		Mutations: []MutationInfo{{
			Index:     []string{IndexLabelSublist, strconv.FormatInt(int64(predefinedID), 10), target.String()},
			Version:   1,
			Operation: waServerSync.SyncdMutation_SET,
			Value: &waSyncAction.SyncActionValue{
				LabelSublistAction: &waSyncAction.LabelSublistAction{
					SubListID: proto.Int32(subListID),
				},
			},
		}},
	}, nil
}

// BuildLabelSublistRemove builds a regular v1 REMOVE mutation removing a chat's sublist assignment under predefinedID.
// Sending it fails with ErrMissingPreviousSetValueOperation if there is no assignment stored under the current app state key.
// Evidence: WAWebLabelSublistSync, whatsapp-1057172481, lines 23-30, 164-176.
func BuildLabelSublistRemove(predefinedID int32, target types.JID) (PatchInfo, error) {
	if !isValidChatJID(target) {
		return PatchInfo{}, fmt.Errorf("label sublist removal requires a valid chat JID")
	}
	return PatchInfo{
		Type: WAPatchRegular,
		Mutations: []MutationInfo{{
			Index:     []string{IndexLabelSublist, strconv.FormatInt(int64(predefinedID), 10), target.String()},
			Version:   1,
			Operation: waServerSync.SyncdMutation_REMOVE,
			Value:     &waSyncAction.SyncActionValue{},
		}},
	}, nil
}

// BuildCallLog builds a regular v1 SET mutation for a call log record.
// The fourth index element is "1" when IsIncoming is true and "0" when outgoing (fromMe).
// Evidence: WAWebCallLogSync, whatsapp-1057172481, lines 27-34, 65-100.
func BuildCallLog(record *waSyncAction.CallLogRecord) (PatchInfo, error) {
	if record == nil {
		return PatchInfo{}, fmt.Errorf("call log record is required")
	}
	rawCreator := record.GetCallCreatorJID()
	if strings.Count(rawCreator, "@") != 1 {
		return PatchInfo{}, fmt.Errorf("call log requires a valid call creator JID")
	}
	creatorJID, err := types.ParseJID(rawCreator)
	if err != nil || !isValidChatJID(creatorJID) {
		return PatchInfo{}, fmt.Errorf("call log requires a valid call creator JID")
	}
	if record.GetCallID() == "" {
		return PatchInfo{}, fmt.Errorf("call log requires a call ID")
	}
	if record.IsIncoming == nil {
		return PatchInfo{}, fmt.Errorf("call log requires an explicit incoming direction")
	}
	if record.CallResult == nil {
		return PatchInfo{}, fmt.Errorf("call log requires a call result")
	}
	if record.StartTime == nil {
		return PatchInfo{}, fmt.Errorf("call log requires a start time")
	}
	isIncomingFlag := "0"
	if record.GetIsIncoming() {
		isIncomingFlag = "1"
	}
	return PatchInfo{
		Type: WAPatchRegular,
		Mutations: []MutationInfo{{
			Index:   []string{IndexCallLog, creatorJID.String(), record.GetCallID(), isIncomingFlag},
			Version: 1,
			Value: &waSyncAction.SyncActionValue{
				CallLogAction: &waSyncAction.CallLogAction{
					CallLogRecord: proto.Clone(record).(*waSyncAction.CallLogRecord),
				},
			},
		}},
	}, nil
}
