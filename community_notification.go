// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"fmt"
	"strconv"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

func parseSuggestionChange(node, child *waBinary.Node) (*events.SubGroupSuggestionChange, error) {
	ag := node.AttrGetter()
	evt := &events.SubGroupSuggestionChange{Community: ag.JID("from"), Timestamp: ag.UnixTime("t")}
	items := child.GetChildren()
	if !ag.OK() || !isGroupJID(evt.Community) || evt.Timestamp.Unix() <= 0 || len(items) == 0 || len(items) > 1000 {
		return nil, fmt.Errorf("invalid subgroup suggestion change")
	}
	if child.Tag == "change_number" {
		evt.OldOwner = ag.JID("participant")
		evt.NewOwner = child.AttrGetter().JID("jid")
		if !isGroupUser(evt.OldOwner) || !isGroupUser(evt.NewOwner) {
			return nil, fmt.Errorf("invalid subgroup suggestion owners")
		}
	}
	for _, item := range items {
		attrs := item.AttrGetter()
		jid := attrs.JID("jid")
		if item.Tag != "sub_group_suggestion" || !isGroupJID(jid) || jid == evt.Community {
			return nil, fmt.Errorf("invalid subgroup suggestion target")
		}
		switch child.Tag {
		case "created_sub_group_suggestion":
			if len(items) != 1 {
				return nil, fmt.Errorf("expected one new subgroup proposal")
			}
			proposal, err := parseNewSuggestion(&item, jid)
			if err != nil {
				return nil, err
			}
			evt.Created = proposal
		case "revoked_sub_group_suggestions":
			creator, reason := attrs.JID("creator"), attrs.OptionalString("reason")
			if !attrs.OK() || !isGroupUser(creator) {
				return nil, fmt.Errorf("invalid subgroup suggestion revocation")
			}
			evt.Revoked = append(evt.Revoked, events.RevokedSubGroupSuggestion{JID: jid, Creator: creator, Reason: reason})
		case "change_number":
			evt.ChangedOwner = append(evt.ChangedOwner, jid)
		}
	}
	return evt, nil
}

func parseNewSuggestion(item *waBinary.Node, jid types.JID) (*types.CommunitySubGroupSuggestion, error) {
	attrs := item.AttrGetter()
	proposal := &types.CommunitySubGroupSuggestion{JID: jid, Creator: attrs.JID("creator"), CreatedAt: attrs.UnixTime("creation")}
	subject, found := item.GetOptionalChildByTag("subject")
	name, ok := subject.Content.([]byte)
	if !attrs.OK() || !isGroupUser(proposal.Creator) || proposal.CreatedAt.Unix() <= 0 || !found || !ok || len(name) == 0 {
		return nil, fmt.Errorf("invalid new subgroup suggestion")
	}
	proposal.Subject = string(name)
	if existing, found := item.GetOptionalChildByTag("is_existing_group"); found {
		raw, ok := existing.Content.([]byte)
		if !ok || string(raw) != "false" {
			return nil, fmt.Errorf("unsupported subgroup suggestion type")
		}
	}
	if body, found := item.GetOptionalChildByTag("description", "body"); found {
		desc, ok := body.Content.([]byte)
		if !ok {
			return nil, fmt.Errorf("invalid subgroup suggestion description")
		}
		proposal.Description = string(desc)
	}
	if count, found := item.GetOptionalChildByTag("participant_count"); found {
		raw, ok := count.Content.([]byte)
		n, err := strconv.Atoi(string(raw))
		if !ok || err != nil || n < 0 || n > 19999 {
			return nil, fmt.Errorf("invalid subgroup suggestion count")
		}
		proposal.ParticipantCount = &n
	}
	return proposal, nil
}
