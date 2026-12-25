// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"fmt"
	"strings"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

func isGroupUser(jid types.JID) bool {
	return (jid.Server == types.DefaultUserServer || jid.Server == types.HiddenUserServer) &&
		jid.User != "" && !strings.ContainsAny(jid.User, "@.: /\\\t\r\n") && jid == types.NewJID(jid.User, jid.Server)
}

func parseMembershipRequest(node, child *waBinary.Node) (*events.GroupMembershipRequest, error) {
	ag, cg := node.AttrGetter(), child.AttrGetter()
	evt := &events.GroupMembershipRequest{
		JID: ag.JID("from"), Sender: ag.OptionalJIDOrEmpty("participant"),
		SenderPN: ag.OptionalJIDOrEmpty("participant_pn"), Timestamp: ag.UnixTime("t"),
		Action: events.GroupRequestAction(child.Tag), ParentGroup: cg.OptionalJIDOrEmpty("parent_group_jid"),
		SuppressSystemMessage: cg.OptionalBool("suppress_sys_msg"),
	}
	if evt.Action != events.GroupRequestRevoked {
		evt.Method = cg.String("request_method")
		if evt.Method == "" {
			return nil, fmt.Errorf("missing membership request method")
		}
	}
	if !ag.OK() || !cg.OK() || !isGroupJID(evt.JID) || evt.Timestamp.Unix() <= 0 ||
		(!evt.ParentGroup.IsEmpty() && !isGroupJID(evt.ParentGroup)) ||
		(!evt.Sender.IsEmpty() && !isGroupUser(evt.Sender)) ||
		(!evt.SenderPN.IsEmpty() && (!isGroupUser(evt.SenderPN) || evt.SenderPN.Server != types.DefaultUserServer)) {
		return nil, fmt.Errorf("invalid membership request attributes")
	}
	if evt.Action == events.GroupRequestPending {
		return evt, nil
	}
	tag := "participant"
	if evt.Action == events.GroupRequestCreated {
		tag = "requested_user"
		_, isList := child.Content.([]waBinary.Node)
		if (child.Content == nil || (isList && len(child.GetChildren()) == 0)) && isGroupUser(evt.Sender) {
			applicant := types.GroupParticipant{JID: evt.Sender, PhoneNumber: evt.SenderPN}
			if evt.Sender.Server == types.HiddenUserServer {
				applicant.LID = evt.Sender
			} else {
				applicant.PhoneNumber = evt.Sender
			}
			evt.Applicants = []types.GroupParticipant{applicant}
			return evt, nil
		}
	}
	children := child.GetChildren()
	if len(children) == 0 || len(children) > 19999 {
		return nil, fmt.Errorf("invalid membership request count")
	}
	for _, user := range children {
		if user.Tag != tag {
			continue
		}
		attrs := user.AttrGetter()
		applicant := parseParticipant(attrs, &user)
		if !attrs.OK() || !isGroupUser(applicant.JID) || applicant.Error != 0 ||
			(!applicant.PhoneNumber.IsEmpty() && (!isGroupUser(applicant.PhoneNumber) || applicant.PhoneNumber.Server != types.DefaultUserServer)) {
			return nil, fmt.Errorf("invalid membership request applicant")
		}
		evt.Applicants = append(evt.Applicants, applicant)
	}
	if len(evt.Applicants) == 0 {
		return nil, fmt.Errorf("membership request has no applicants")
	}
	return evt, nil
}

func parseGroupsDirty(node, child *waBinary.Node) (*events.GroupsDirty, error) {
	groups := child.GetChildren()
	ag := node.AttrGetter()
	if ag.String("id") == "" || ag.UnixTime("t").Unix() <= 0 || node.Attrs["from"] != types.GroupServerJID || len(groups) == 0 || len(groups) > 10000 {
		return nil, fmt.Errorf("invalid groups_dirty notification")
	}
	evt := &events.GroupsDirty{JIDs: make([]types.JID, 0, len(groups))}
	for _, group := range groups {
		jid, ok := group.Attrs["jid"].(types.JID)
		if group.Tag != "group" || !ok || !isGroupJID(jid) {
			return nil, fmt.Errorf("invalid dirty group")
		}
		evt.JIDs = append(evt.JIDs, jid)
	}
	return evt, nil
}

// Each action can change the same field as its siblings. Apply them in wire
// order and let the caller acknowledge the entire notification once.
func handleGroupActions(ctx context.Context, cli *Client, node *waBinary.Node) (cancelled bool) {
	children := node.GetChildren()
	if len(children) > 19999 {
		cli.Log.Warnf("Too many group notification actions")
		return false
	}
	for i := range children {
		child := &children[i]
		var evt any
		var err error
		switch child.Tag {
		case "membership_approval_request", "created_membership_requests", "revoked_membership_requests":
			evt, err = parseMembershipRequest(node, child)
		case "created_sub_group_suggestion", "revoked_sub_group_suggestions", "change_number":
			evt, err = parseSuggestionChange(node, child)
		case "groups_dirty":
			var dirty *events.GroupsDirty
			dirty, err = parseGroupsDirty(node, child)
			if err == nil {
				cli.groupCacheLock.Lock()
				for _, jid := range dirty.JIDs {
					delete(cli.groupCache, jid)
				}
				cli.groupCacheLock.Unlock()
				evt = dirty
			}
		default:
			action := *node
			if len(children) > 1 {
				action.Content = children[i : i+1]
			}
			evt, err = parseGroupAction(ctx, cli, &action)
		}
		if err != nil {
			cli.Log.Warnf("Failed to parse group notification action %s: %v", child.Tag, err)
			continue
		}
		if cli.dispatchEvent(evt) {
			cancelled = true
		}
	}
	return
}

func parseGroupAction(ctx context.Context, cli *Client, node *waBinary.Node) (any, error) {
	evt, pairs, phones, names, err := cli.parseGroupNotificationWithUsernames(node)
	if err != nil {
		return nil, err
	}
	if len(pairs) > 0 {
		if err := cli.Store.LIDs.PutManyLIDMappings(ctx, pairs); err != nil {
			cli.Log.Errorf("Failed to store LID mappings from group notification: %v", err)
		}
	}
	if len(phones) > 0 {
		if err := cli.Store.Contacts.PutManyRedactedPhones(ctx, phones); err != nil {
			cli.Log.Warnf("Failed to store redacted phones from group notification: %v", err)
		}
	}
	if len(names) > 0 {
		cli.storeContactUsernamesBestEffort(ctx, names)
	}
	return evt, nil
}
