// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"strconv"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

// handleContactsNotification reports contacts who change their phone number.
func (cli *Client) handleContactsNotification(node *waBinary.Node) {
	// Other children: update, add, remove, sync
	modify, ok := node.GetOptionalChildByTag("modify")
	if !ok {
		cli.Log.Debugf("Unhandled contacts notification: %s", node)
		return
	}
	nodeAG, ag := node.AttrGetter(), modify.AttrGetter()
	evt := events.ContactNumberChange{
		Timestamp: nodeAG.UnixTime("t"),
		OldJID:    ag.JID("old"),
		NewJID:    ag.JID("new"),
		OldLID:    ag.OptionalJIDOrEmpty("old_lid"),
		NewLID:    ag.OptionalJIDOrEmpty("new_lid"),
	}
	if !nodeAG.OK() || !ag.OK() {
		cli.Log.Warnf("Ignoring contact number change with unexpected attributes: %v, %v", nodeAG.Error(), ag.Error())
		return
	} else if evt.OldJID.User == "" || evt.NewJID.User == "" {
		cli.Log.Warnf("Ignoring contact number change without both numbers")
		return
	}
	cli.dispatchEvent(&evt)
}

// parseChangedLID accepts a LID with or without the server part, like WhatsApp Web does.
func parseChangedLID(jid types.JID) (types.JID, bool) {
	if jid.User == "" {
		jid = types.NewJID(jid.Server, types.HiddenUserServer)
	}
	_, err := strconv.ParseUint(jid.User, 10, 64)
	return jid, err == nil && jid.Server == types.HiddenUserServer && jid.Device == 0
}
