// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package appstate

import (
	"github.com/polymorfa/hypermeow/proto/waSyncAction"
	"github.com/polymorfa/hypermeow/types"
)

// BuildStatusMute builds an app state patch for muting or unmuting the status updates of the given contacts.
// It doesn't mute their chats.
//
// This uses the JIDs as they are. Use Client.SetStatusMuted to pick the addresses that WhatsApp Web uses.
func BuildStatusMute(muted bool, targets ...types.JID) PatchInfo {
	patch := PatchInfo{Type: WAPatchRegularHigh}
	for _, target := range targets {
		patch.Mutations = append(patch.Mutations, MutationInfo{
			Index:   []string{IndexUserStatusMute, target.String()},
			Version: 7,
			Value: &waSyncAction.SyncActionValue{
				UserStatusMuteAction: &waSyncAction.UserStatusMuteAction{Muted: &muted},
			},
		})
	}
	return patch
}
