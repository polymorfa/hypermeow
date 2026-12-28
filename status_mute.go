// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"fmt"

	"github.com/polymorfa/hypermeow/appstate"
	"github.com/polymorfa/hypermeow/types"
)

// SetStatusMuted mutes or unmutes the status updates of a contact on all of the user's devices.
// It doesn't mute the chat with the contact.
func (cli *Client) SetStatusMuted(ctx context.Context, contact types.JID, muted bool) error {
	patch, err := cli.buildStatusMute(ctx, contact, muted)
	if err != nil {
		return err
	}
	return cli.SendAppState(ctx, patch)
}

// buildStatusMute picks the addresses like WhatsApp Web: a contact is muted by phone number if it's known,
// but unmuted by both addresses because older mutes may be stored under either.
func (cli *Client) buildStatusMute(ctx context.Context, contact types.JID, muted bool) (patch appstate.PatchInfo, err error) {
	contact = contact.ToNonAD()
	var alternate types.JID
	switch contact.Server {
	case types.DefaultUserServer:
		if !muted {
			alternate, err = cli.Store.LIDs.GetLIDForPN(ctx, contact)
		}
	case types.HiddenUserServer:
		alternate, err = cli.Store.LIDs.GetPNForLID(ctx, contact)
	default:
		return patch, fmt.Errorf("can't mute the status updates of %s", contact)
	}
	if err != nil {
		return patch, fmt.Errorf("failed to get the other address of %s: %w", contact, err)
	} else if alternate.IsEmpty() {
		return appstate.BuildStatusMute(muted, contact), nil
	} else if muted {
		return appstate.BuildStatusMute(muted, alternate), nil
	}
	return appstate.BuildStatusMute(muted, contact, alternate), nil
}
