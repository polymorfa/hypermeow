// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/polymorfa/hypermeow/mex"
	"github.com/polymorfa/hypermeow/types"
)

type communityNode struct {
	ID      string `json:"id"`
	Subject struct {
		Value        *string     `json:"value"`
		CreationTime json.Number `json:"creation_time"`
	} `json:"subject"`
	Properties struct {
		General  bool `json:"general_chat"`
		Hidden   bool `json:"hidden_group"`
		Approval bool `json:"membership_approval_mode_enabled"`
	} `json:"properties"`
	Requests struct {
		Count int `json:"total_count"`
	} `json:"membership_approval_requests"`
	Count   *int `json:"total_participants_count"`
	Creator struct {
		ID string `json:"id"`
	} `json:"creator"`
	Description struct {
		Value string `json:"value"`
	} `json:"description"`
	CreationTime json.Number `json:"creation_time"`
	Existing     *bool       `json:"is_existing_group"`
	Hidden       bool        `json:"hidden_group"`
}

type communityConnection struct {
	Edges []struct {
		Node *communityNode `json:"node"`
	} `json:"edges"`
}

func queryCommunity(ctx context.Context, cli *Client, op mex.OperationName, community, hint types.JID) ([]*communityNode, error) {
	if !isGroupJID(community) || (!hint.IsEmpty() && (!isGroupJID(hint) || hint == community)) {
		return nil, fmt.Errorf("invalid community or subgroup hint")
	}
	vars := map[string]any{"group_id": community.String(), "query_context": "INTERACTIVE"}
	if !hint.IsEmpty() {
		vars["sub_group_hint_id"] = hint.String()
	}
	if op == mex.QuerySubgroupParticipantCount {
		input := map[string]any{"group_jid": community.String(), "query_context": "INTERACTIVE"}
		if !hint.IsEmpty() {
			input["sub_group_jid_hint"] = hint.String()
		}
		vars = map[string]any{"input": input}
	}
	binding, ok := mex.Lookup(op)
	if !ok {
		return nil, fmt.Errorf("unknown community query %s", op)
	}
	data, err := cli.sendMexIQ(ctx, binding.DocumentID, vars)
	if err != nil {
		return nil, err
	}
	return decodeCommunity(data, op, community)
}

func decodeCommunity(data json.RawMessage, op mex.OperationName, community types.JID) ([]*communityNode, error) {
	var response struct {
		Group struct {
			ID          string              `json:"id"`
			Default     *communityNode      `json:"default_sub_group"`
			Groups      communityConnection `json:"sub_groups"`
			Suggestions communityConnection `json:"sub_group_suggestions"`
		} `json:"xwa2_group_query_by_id"`
	}
	if len(data) > 4<<20 {
		return nil, fmt.Errorf("community response too large")
	}
	if err := json.Unmarshal(data, &response); err != nil {
		return nil, err
	}
	group := response.Group
	if group.ID != "" && group.ID != community.String() {
		return nil, fmt.Errorf("mismatched community")
	}
	edges := group.Groups.Edges
	if op == mex.FetchSubgroupSuggestions {
		edges = group.Suggestions.Edges
	}
	if edges == nil || len(edges) > 1000 {
		return nil, fmt.Errorf("missing or oversized community result list")
	}
	nodes := make([]*communityNode, 0, len(edges)+1)
	if op == mex.FetchAllSubgroups {
		if group.Default == nil {
			return nil, fmt.Errorf("missing community announcement group")
		}
		nodes = append(nodes, group.Default)
	}
	for _, edge := range edges {
		if edge.Node == nil {
			return nil, fmt.Errorf("missing community result node")
		}
		nodes = append(nodes, edge.Node)
	}
	return nodes, nil
}

func communityGroupID(id string, parent types.JID) (types.JID, error) {
	jid, err := types.ParseJID(id)
	if err != nil || !isGroupJID(jid) || jid.String() != id || jid == parent {
		return types.EmptyJID, fmt.Errorf("invalid community subgroup ID")
	}
	return jid, nil
}

// GetCommunitySubGroups lists the announcement group first, followed by the other
// subgroups. An optional joined subgroup hint can be omitted with types.EmptyJID.
func (cli *Client) GetCommunitySubGroups(ctx context.Context, community, joinedSubGroup types.JID) ([]types.CommunitySubGroup, error) {
	nodes, err := queryCommunity(ctx, cli, mex.FetchAllSubgroups, community, joinedSubGroup)
	if err != nil {
		return nil, err
	}
	groups := make([]types.CommunitySubGroup, len(nodes))
	seen := make(map[types.JID]bool, len(nodes))
	for i, node := range nodes {
		jid, err := communityGroupID(node.ID, community)
		if err != nil || seen[jid] {
			return nil, fmt.Errorf("invalid or duplicate subgroup at index %d", i)
		}
		seen[jid] = true
		ts, err := node.Subject.CreationTime.Int64()
		if err != nil || ts < 0 || ts > 253402300799 || node.Subject.Value == nil || node.Requests.Count < 0 {
			return nil, fmt.Errorf("invalid subgroup metadata at index %d", i)
		}
		group := &groups[i]
		group.JID = jid
		group.Name = *node.Subject.Value
		group.NameSetAt = time.Unix(ts, 0)
		group.IsDefaultSubGroup = i == 0
		group.HiddenGroup = node.Properties.Hidden
		group.GeneralChat = node.Properties.General
		group.IsJoinApprovalRequired = node.Properties.Approval
		group.MembershipApprovalRequest = node.Requests.Count > 0
	}
	return groups, nil
}

// GetSubGroupParticipantCounts returns subgroup sizes without fetching member lists.
// Pass types.EmptyJID if a joined subgroup hint is unavailable.
func (cli *Client) GetSubGroupParticipantCounts(ctx context.Context, community, joinedSubGroup types.JID) (map[types.JID]int, error) {
	nodes, err := queryCommunity(ctx, cli, mex.QuerySubgroupParticipantCount, community, joinedSubGroup)
	if err != nil {
		return nil, err
	}
	result := make(map[types.JID]int, len(nodes))
	for i, node := range nodes {
		jid, err := communityGroupID(node.ID, community)
		_, duplicate := result[jid]
		if err != nil || duplicate || node.Count == nil || *node.Count < 0 || *node.Count > 19999 {
			return nil, fmt.Errorf("invalid subgroup count at index %d", i)
		}
		result[jid] = *node.Count
	}
	return result, nil
}

// GetSubGroupSuggestions lists proposals for new groups using a joined subgroup as a hint.
func (cli *Client) GetSubGroupSuggestions(ctx context.Context, community, joinedSubGroup types.JID) ([]types.CommunitySubGroupSuggestion, error) {
	if joinedSubGroup.IsEmpty() {
		return nil, fmt.Errorf("a joined subgroup is required")
	}
	nodes, err := queryCommunity(ctx, cli, mex.FetchSubgroupSuggestions, community, joinedSubGroup)
	if err != nil {
		return nil, err
	}
	result := make([]types.CommunitySubGroupSuggestion, 0, len(nodes))
	for i, node := range nodes {
		if node.Existing == nil {
			return nil, fmt.Errorf("missing subgroup suggestion type at index %d", i)
		}
		if *node.Existing {
			continue
		}
		jid, err := communityGroupID(node.ID, community)
		if err != nil {
			return nil, err
		}
		creator, err := types.ParseJID(node.Creator.ID)
		if err != nil || !isGroupUser(creator) || creator.String() != node.Creator.ID {
			return nil, fmt.Errorf("invalid subgroup creator at index %d", i)
		}
		ts, err := node.CreationTime.Int64()
		if err != nil || ts < 0 || ts > 253402300799 || (node.Count != nil && (*node.Count < 0 || *node.Count > 19999)) {
			return nil, fmt.Errorf("invalid subgroup suggestion at index %d", i)
		}
		suggestion := types.CommunitySubGroupSuggestion{JID: jid, Creator: creator, CreatedAt: time.Unix(ts, 0), Description: node.Description.Value, HiddenGroup: node.Hidden, ParticipantCount: node.Count}
		if node.Subject.Value != nil {
			suggestion.Subject = *node.Subject.Value
		}
		result = append(result, suggestion)
	}
	return result, nil
}
