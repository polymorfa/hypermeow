// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"fmt"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
)

// RemoveCommunityParticipants removes members from the community and its linked groups.
// Results follow the input order. Check each participant's Error for individual failures.
func (cli *Client) RemoveCommunityParticipants(ctx context.Context, community types.JID, participants []types.JID) ([]types.GroupParticipant, error) {
	if !isGroupJID(community) || len(participants) == 0 || len(participants) > 1024 {
		return nil, fmt.Errorf("invalid community or participant count")
	}
	pending := make(map[types.JID]int, len(participants))
	children := make([]waBinary.Node, len(participants))
	for i, jid := range participants {
		if _, duplicate := pending[jid]; duplicate || !isGroupUser(jid) {
			return nil, fmt.Errorf("invalid or duplicate participant at index %d", i)
		}
		pending[jid] = i
		children[i] = waBinary.Node{Tag: "participant", Attrs: waBinary.Attrs{"jid": jid}}
	}
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "w:g2", Type: iqSet, To: community, NoRetry: true,
		Content: []waBinary.Node{{Tag: "remove", Attrs: waBinary.Attrs{"linked_groups": "true"}, Content: children}},
	})
	if err != nil {
		return nil, err
	}
	remove, ok := resp.GetOptionalChildByTag("remove")
	if !ok || len(remove.GetChildren()) != len(participants) {
		return nil, fmt.Errorf("missing or unexpected community removal results")
	}
	if linked, present := remove.Attrs["linked_groups"]; present && linked != "true" {
		return nil, fmt.Errorf("unexpected linked_groups value in removal response")
	}
	results := make([]types.GroupParticipant, len(participants))
	for _, child := range remove.GetChildren() {
		attrs := child.AttrGetter()
		result := parseParticipant(attrs, &child)
		if child.Tag != "participant" || !attrs.OK() || !isGroupUser(result.JID) {
			return nil, fmt.Errorf("invalid community removal result")
		}
		if code, present := child.Attrs["error"]; present {
			raw, ok := code.(string)
			if !ok || len(raw) != 3 || result.Error < 100 || result.Error > 999 {
				return nil, fmt.Errorf("invalid community removal error code")
			}
		}
		key := result.JID
		index, found := pending[key]
		if !found && key.Server == types.HiddenUserServer && result.PhoneNumber.Server == types.DefaultUserServer {
			key = result.PhoneNumber
			index, found = pending[key]
		}
		if !found {
			return nil, fmt.Errorf("unexpected or duplicate community removal result")
		}
		delete(pending, key)
		results[index] = result
	}
	cli.storeContactUsernamesBestEffort(ctx, groupParticipantUsernames(results))
	return results, nil
}

// LeaveCommunity leaves a community and its linked groups.
func (cli *Client) LeaveCommunity(ctx context.Context, community types.JID) error {
	if !isGroupJID(community) {
		return fmt.Errorf("invalid community JID")
	}
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "w:g2", Type: iqSet, To: types.GroupServerJID, NoRetry: true,
		Content: []waBinary.Node{{Tag: "leave", Content: []waBinary.Node{{Tag: "linked_groups", Attrs: waBinary.Attrs{"parent_group_jid": community}}}}},
	})
	if err != nil {
		return err
	}
	leave, ok := resp.GetOptionalChildByTag("leave")
	if !ok || len(leave.GetChildren()) != 1 {
		return fmt.Errorf("missing or unexpected community leave result")
	}
	result := leave.GetChildren()[0]
	if result.Tag != "linked_groups" || result.Attrs["parent_group_jid"] != community {
		return fmt.Errorf("mismatched community leave result")
	}
	if _, present := result.Attrs["error"]; present {
		code, valid := result.AttrGetter().GetInt64("error", true)
		if !valid || code != 200 {
			return fmt.Errorf("community leave failed with code %d", code)
		}
	}
	return nil
}
