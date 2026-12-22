// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package appstate

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waChatLockSettings"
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
