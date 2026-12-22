// Copyright (c) 2021 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"

	"go.mau.fi/util/exslices"
	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/mex"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

const InviteLinkPrefix = "https://chat.whatsapp.com/"

func (cli *Client) sendGroupIQ(ctx context.Context, iqType infoQueryType, jid types.JID, content waBinary.Node) (*waBinary.Node, error) {
	return cli.sendIQ(ctx, infoQuery{
		Namespace: "w:g2",
		Type:      iqType,
		To:        jid,
		Content:   []waBinary.Node{content},
	})
}

// ReqCreateGroup contains the request data for CreateGroup.
type ReqCreateGroup struct {
	// Group names are limited to 25 characters. A longer group name will cause a 406 not acceptable error.
	Name string
	// You don't need to include your own JID in the participants array, the WhatsApp servers will add it implicitly.
	Participants []types.JID

	types.GroupEphemeral
	types.GroupAnnounce
	types.GroupLocked
	types.GroupMembershipApprovalMode
	MemberAddMode types.GroupMemberAddMode
	// Set IsParent to true to create a community instead of a normal group.
	// When creating a community, the linked announcement group will be created automatically by the server.
	types.GroupParent
	// Set LinkedParentJID to create a group inside a community.
	types.GroupLinkedParent
}

// CreateGroup creates a group on WhatsApp with the given name and participants.
//
// See ReqCreateGroup for parameters.
func (cli *Client) CreateGroup(ctx context.Context, req ReqCreateGroup) (*types.GroupInfo, error) {
	participantNodes := make([]waBinary.Node, len(req.Participants), len(req.Participants)+1)
	// TODO member_share_group_history_mode
	participantNodes = append(participantNodes, waBinary.Node{
		Tag:     "member_add_mode",
		Content: string(cmp.Or(req.MemberAddMode, types.GroupMemberAddModeAllMember)),
	})
	for i, participant := range req.Participants {
		participant = participant.ToNonAD()
		var participantPN types.JID
		if participant.Server == types.HiddenUserServer {
			var err error
			participantPN, err = cli.Store.LIDs.GetPNForLID(ctx, participant)
			if err != nil {
				return nil, fmt.Errorf("failed to get phone number for participant %s: %v", participant, err)
			}
		}
		participantAttrs := waBinary.Attrs{"jid": participant}
		if !participantPN.IsEmpty() {
			participantAttrs["phone_number"] = participantPN
		}
		participantNodes[i] = waBinary.Node{
			Tag:   "participant",
			Attrs: participantAttrs,
		}
		token, err := cli.ensureTCToken(ctx, participant)
		if err != nil {
			return nil, fmt.Errorf("failed to get privacy token for participant %s: %v", participant, err)
		} else if len(token) > 0 {
			participantNodes[i].Content = []waBinary.Node{{
				Tag:     "privacy",
				Content: token,
			}}
		}
	}
	if req.IsParent {
		if req.DefaultMembershipApprovalMode == "" {
			req.DefaultMembershipApprovalMode = "request_required"
		}
		participantNodes = append(participantNodes, waBinary.Node{
			Tag: "parent",
			Attrs: waBinary.Attrs{
				"default_membership_approval_mode": req.DefaultMembershipApprovalMode,
			},
		})
	} else if !req.LinkedParentJID.IsEmpty() {
		participantNodes = append(participantNodes, waBinary.Node{
			Tag:   "linked_parent",
			Attrs: waBinary.Attrs{"jid": req.LinkedParentJID},
		})
	}
	if req.IsLocked {
		participantNodes = append(participantNodes, waBinary.Node{Tag: "locked"})
	}
	if req.IsAnnounce {
		participantNodes = append(participantNodes, waBinary.Node{Tag: "announcement"})
	}
	if req.IsEphemeral {
		participantNodes = append(participantNodes, waBinary.Node{
			Tag: "ephemeral",
			Attrs: waBinary.Attrs{
				"expiration": req.DisappearingTimer,
				"trigger":    "1", // TODO what's this?
			},
		})
	} else {
		participantNodes = append(participantNodes, waBinary.Node{
			Tag:   "ephemeral",
			Attrs: waBinary.Attrs{"expiration": 0},
		})
	}
	approvalState := "off"
	if req.IsJoinApprovalRequired {
		approvalState = "on"
	}
	participantNodes = append(participantNodes, waBinary.Node{
		Tag: "membership_approval_mode",
		Content: []waBinary.Node{{
			Tag:   "group_join",
			Attrs: waBinary.Attrs{"state": approvalState},
		}},
	})
	createAttrs := waBinary.Attrs{}
	if req.Name != "" {
		createAttrs["subject"] = req.Name
	}
	resp, err := cli.sendGroupIQ(ctx, iqSet, types.GroupServerJID, waBinary.Node{
		Tag:     "create",
		Attrs:   createAttrs,
		Content: participantNodes,
	})
	if err != nil {
		return nil, err
	}
	groupNode, ok := resp.GetOptionalChildByTag("group")
	if !ok {
		return nil, &ElementMissingError{Tag: "group", In: "response to create group query"}
	}
	return cli.parseGroupNodeAndStoreUsernames(ctx, &groupNode)
}

// UnlinkGroup removes a child group from a parent community.
func (cli *Client) UnlinkGroup(ctx context.Context, parent, child types.JID) error {
	_, err := cli.sendGroupIQ(ctx, iqSet, parent, waBinary.Node{
		Tag:   "unlink",
		Attrs: waBinary.Attrs{"unlink_type": string(types.GroupLinkChangeTypeSub)},
		Content: []waBinary.Node{{
			Tag:   "group",
			Attrs: waBinary.Attrs{"jid": child},
		}},
	})
	return err
}

// LinkGroup adds an existing group as a child group in a community.
//
// To create a new group within a community, set LinkedParentJID in the CreateGroup request.
func (cli *Client) LinkGroup(ctx context.Context, parent, child types.JID) error {
	_, err := cli.sendGroupIQ(ctx, iqSet, parent, waBinary.Node{
		Tag: "links",
		Content: []waBinary.Node{{
			Tag:   "link",
			Attrs: waBinary.Attrs{"link_type": string(types.GroupLinkChangeTypeSub)},
			Content: []waBinary.Node{{
				Tag:   "group",
				Attrs: waBinary.Attrs{"jid": child},
			}},
		}},
	})
	return err
}

// LeaveGroup leaves the specified group on WhatsApp.
func (cli *Client) LeaveGroup(ctx context.Context, jid types.JID) error {
	_, err := cli.sendGroupIQ(ctx, iqSet, types.GroupServerJID, waBinary.Node{
		Tag: "leave",
		Content: []waBinary.Node{{
			Tag:   "group",
			Attrs: waBinary.Attrs{"id": jid},
		}},
	})
	return err
}

func validateGroupJID(jid types.JID) (types.JID, error) {
	if jid.IsEmpty() || jid.User == "" || jid.Server != types.GroupServer || jid.RawAgent != 0 || jid.Device != 0 || jid.Integrator != 0 {
		return types.EmptyJID, fmt.Errorf("group JID must use the group server without device parts")
	}
	return jid, nil
}

func validateUserJID(jid types.JID) (types.JID, error) {
	if jid.IsEmpty() || jid.User == "" || (jid.Server != types.DefaultUserServer && jid.Server != types.HiddenUserServer) || jid.RawAgent != 0 || jid.Device != 0 || jid.Integrator != 0 {
		return types.EmptyJID, fmt.Errorf("user JID must use s.whatsapp.net or lid without device parts")
	}
	return jid, nil
}

// DeleteCommunity deactivates a parent community group.
func (cli *Client) DeleteCommunity(ctx context.Context, community types.JID) error {
	if cli == nil {
		return ErrClientIsNil
	}
	community, err := validateGroupJID(community)
	if err != nil {
		return err
	}
	_, err = cli.sendGroupIQ(ctx, iqSet, community, waBinary.Node{
		Tag: "delete_parent",
	})
	if errors.Is(err, ErrIQNotFound) {
		return wrapIQError(ErrGroupNotFound, err)
	}
	return err
}

type transferCommunityOwnershipVariables struct {
	Input transferCommunityOwnershipInput `json:"input"`
}

type transferCommunityOwnershipInput struct {
	GroupID     string                       `json:"group_id"`
	RoleUpdates []communityRoleUpdatePayload `json:"role_updates"`
}

type communityRoleUpdatePayload struct {
	NewRole string `json:"new_role"`
	UserJID string `json:"user_jid"`
}

func buildTransferCommunityOwnershipVariables(community, newOwner types.JID) (transferCommunityOwnershipVariables, error) {
	community, err := validateGroupJID(community)
	if err != nil {
		return transferCommunityOwnershipVariables{}, err
	}
	newOwner, err = validateUserJID(newOwner)
	if err != nil {
		return transferCommunityOwnershipVariables{}, err
	}
	return transferCommunityOwnershipVariables{
		Input: transferCommunityOwnershipInput{
			GroupID: community.String(),
			RoleUpdates: []communityRoleUpdatePayload{{
				NewRole: "SUPERADMIN_MEMBER",
				UserJID: newOwner.String(),
			}},
		},
	}, nil
}

func decodeTransferCommunityOwnershipResponse(data json.RawMessage, community types.JID) error {
	var resp struct {
		Result *struct {
			GroupID string `json:"group_id"`
		} `json:"xwa2_group_update_users_role"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("decode transfer community ownership response: %w", err)
	}
	if resp.Result == nil {
		return fmt.Errorf("transfer community ownership response is missing xwa2_group_update_users_role")
	}
	if resp.Result.GroupID != community.String() {
		return fmt.Errorf("transfer community ownership response group_id %q does not match %q", resp.Result.GroupID, community)
	}
	return nil
}

// TransferCommunityOwnership transfers ownership of a community to another admin via MEX.
func (cli *Client) TransferCommunityOwnership(ctx context.Context, community, newOwner types.JID) error {
	if cli == nil {
		return ErrClientIsNil
	}
	variables, err := buildTransferCommunityOwnershipVariables(community, newOwner)
	if err != nil {
		return err
	}
	binding, ok := mex.Lookup(mex.TransferCommunityOwnership)
	if !ok {
		return fmt.Errorf("missing TransferCommunityOwnership MEX binding")
	}
	data, err := cli.sendMexIQ(ctx, binding.DocumentID, variables)
	if err != nil {
		return fmt.Errorf("transfer community ownership: %w", err)
	}
	return decodeTransferCommunityOwnershipResponse(data, community)
}

// ReqCreateSubGroupSuggestion contains the parameters for suggesting a new subgroup in a community.
type ReqCreateSubGroupSuggestion struct {
	Name                 string
	Description          string
	IsLocked             bool
	IsAnnounce           bool
	IsHidden             bool
	JoinApprovalRequired *bool
	MemberAddMode        types.GroupMemberAddMode
}

// CreateSubGroupSuggestion suggests a new subgroup to be created in a community.
func (cli *Client) CreateSubGroupSuggestion(ctx context.Context, community types.JID, req ReqCreateSubGroupSuggestion) (*types.SubGroupSuggestion, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	community, err := validateGroupJID(community)
	if err != nil {
		return nil, err
	}
	if req.Name == "" {
		return nil, errors.New("subgroup suggestion subject must not be empty")
	}
	children := []waBinary.Node{{
		Tag:     "subject",
		Content: req.Name,
	}}
	if req.Description != "" {
		children = append(children, waBinary.Node{
			Tag: "description",
			Content: []waBinary.Node{{
				Tag:     "body",
				Content: req.Description,
			}},
		})
	}
	if req.IsLocked {
		children = append(children, waBinary.Node{Tag: "locked"})
	}
	if req.IsAnnounce {
		children = append(children, waBinary.Node{Tag: "announcement"})
	}
	if req.IsHidden {
		children = append(children, waBinary.Node{Tag: "hidden_group"})
	}
	if req.JoinApprovalRequired != nil {
		state := "off"
		if *req.JoinApprovalRequired {
			state = "on"
		}
		children = append(children, waBinary.Node{
			Tag: "membership_approval_mode",
			Content: []waBinary.Node{{
				Tag:   "group_join",
				Attrs: waBinary.Attrs{"state": state},
			}},
		})
	}
	if req.MemberAddMode != "" {
		if req.MemberAddMode != types.GroupMemberAddModeAdmin && req.MemberAddMode != types.GroupMemberAddModeAllMember {
			return nil, errors.New("invalid member add mode, must be 'admin_add' or 'all_member_add'")
		}
		children = append(children, waBinary.Node{
			Tag:     "member_add_mode",
			Content: string(req.MemberAddMode),
		})
	}
	resp, err := cli.sendGroupIQ(ctx, iqSet, community, waBinary.Node{
		Tag:     "sub_group_suggestion",
		Content: children,
	})
	if err != nil {
		return nil, err
	}
	suggestion, err := parseCreateSubGroupSuggestionResponse(resp, community, req.Name, req.Description)
	if err != nil {
		return nil, err
	}
	if suggestion.CreatorUsername != "" && suggestion.Creator.Server == types.HiddenUserServer {
		cli.storeContactUsernamesBestEffort(ctx, []store.ContactUsernameEntry{{
			JID:      suggestion.Creator,
			Username: suggestion.CreatorUsername,
		}})
	}
	return suggestion, nil
}

func parseCreateSubGroupSuggestionResponse(resp *waBinary.Node, community types.JID, subject, description string) (*types.SubGroupSuggestion, error) {
	node, ok := resp.GetOptionalChildByTag("sub_group_suggestion")
	if !ok {
		return nil, &ElementMissingError{Tag: "sub_group_suggestion", In: "response to create subgroup suggestion"}
	}
	ag := node.AttrGetter()
	suggestion := &types.SubGroupSuggestion{
		JID:             ag.JID("jid"),
		ParentJID:       community,
		Creator:         ag.JID("creator"),
		CreatorPN:       ag.OptionalJIDOrEmpty("creator_pn"),
		CreatorUsername: ag.OptionalString("creator_username"),
		CreatedAt:       ag.UnixTime("creation"),
		Subject:         subject,
		Description:     description,
	}
	if !ag.OK() {
		return nil, fmt.Errorf("malformed subgroup suggestion response: %w", ag.Error())
	}
	if suggestion.JID.Server != types.GroupServer {
		return nil, fmt.Errorf("subgroup suggestion jid %s is not a group JID", suggestion.JID)
	}
	if descNode, hasDesc := node.GetOptionalChildByTag("description"); hasDesc {
		descAG := descNode.AttrGetter()
		suggestion.DescriptionError = descAG.OptionalInt("error")
		if !descAG.OK() {
			return nil, fmt.Errorf("malformed description element in subgroup suggestion response: %w", descAG.Error())
		}
		if suggestion.DescriptionError != 0 {
			suggestion.Description = ""
		}
	}
	return suggestion, nil
}

// SuggestExistingSubGroups suggests one or more existing groups to link into a community.
func (cli *Client) SuggestExistingSubGroups(ctx context.Context, community types.JID, groups []types.JID) ([]types.SubGroupSuggestionResult, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	community, err := validateGroupJID(community)
	if err != nil {
		return nil, err
	}
	if len(groups) == 0 || len(groups) > 1000 {
		return nil, fmt.Errorf("existing subgroup suggestion requires between 1 and 1000 groups, got %d", len(groups))
	}
	children := make([]waBinary.Node, len(groups))
	for i, groupJID := range groups {
		groupJID, err = validateGroupJID(groupJID)
		if err != nil {
			return nil, fmt.Errorf("invalid subgroup JID at index %d: %w", i, err)
		}
		children[i] = waBinary.Node{
			Tag:   "group",
			Attrs: waBinary.Attrs{"jid": groupJID},
		}
	}
	resp, err := cli.sendGroupIQ(ctx, iqSet, community, waBinary.Node{
		Tag:     "sub_group_suggestion",
		Content: children,
	})
	if err != nil {
		return nil, err
	}
	return parseExistingSubGroupSuggestionsResponse(resp)
}

func parseExistingSubGroupSuggestionsResponse(resp *waBinary.Node) ([]types.SubGroupSuggestionResult, error) {
	node, ok := resp.GetOptionalChildByTag("sub_group_suggestion")
	if !ok {
		return nil, &ElementMissingError{Tag: "sub_group_suggestion", In: "response to existing subgroup suggestions"}
	}
	groupNodes := node.GetChildrenByTag("group")
	if len(groupNodes) == 0 {
		return nil, &ElementMissingError{Tag: "group", In: "response to existing subgroup suggestions"}
	}
	results := make([]types.SubGroupSuggestionResult, len(groupNodes))
	for i := range groupNodes {
		ag := groupNodes[i].AttrGetter()
		jid := ag.JID("jid")
		errCode := ag.OptionalInt("error")
		if !ag.OK() {
			return nil, fmt.Errorf("malformed group element in subgroup suggestion response: %w", ag.Error())
		}
		if jid.Server != types.GroupServer {
			return nil, fmt.Errorf("subgroup suggestion group jid %s is not a group JID", jid)
		}
		results[i] = types.SubGroupSuggestionResult{
			JID:   jid,
			Error: errCode,
		}
	}
	return results, nil
}

// SubGroupSuggestionAction specifies the moderation action for pending community subgroup suggestions.
type SubGroupSuggestionAction string

const (
	SubGroupSuggestionActionApprove SubGroupSuggestionAction = "approve"
	SubGroupSuggestionActionReject  SubGroupSuggestionAction = "reject"
	SubGroupSuggestionActionCancel  SubGroupSuggestionAction = "cancel"
)

// UpdateSubGroupSuggestions approves, rejects, or cancels pending community subgroup suggestions.
//
// Approve and reject require each target to specify both JID and Creator (with optional CreatorPN).
// Cancel requires only JID on each target.
func (cli *Client) UpdateSubGroupSuggestions(ctx context.Context, community types.JID, suggestions []types.SubGroupSuggestionTarget, action SubGroupSuggestionAction) ([]types.SubGroupSuggestionResult, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	community, err := validateGroupJID(community)
	if err != nil {
		return nil, err
	}
	switch action {
	case SubGroupSuggestionActionApprove, SubGroupSuggestionActionReject, SubGroupSuggestionActionCancel:
	default:
		return nil, fmt.Errorf("invalid subgroup suggestion action %q", action)
	}
	if len(suggestions) == 0 || len(suggestions) > 1000 {
		return nil, fmt.Errorf("subgroup suggestion action requires between 1 and 1000 suggestions, got %d", len(suggestions))
	}
	nodes := make([]waBinary.Node, len(suggestions))
	for i, target := range suggestions {
		groupJID, err := validateGroupJID(target.JID)
		if err != nil {
			return nil, fmt.Errorf("invalid suggestion group JID at index %d: %w", i, err)
		}
		attrs := waBinary.Attrs{"jid": groupJID}
		if action != SubGroupSuggestionActionCancel {
			creator, err := validateUserJID(target.Creator)
			if err != nil {
				return nil, fmt.Errorf("invalid suggestion creator JID at index %d: %w", i, err)
			}
			attrs["creator"] = creator
			if !target.CreatorPN.IsEmpty() {
				creatorPN, err := validateUserJID(target.CreatorPN)
				if err != nil {
					return nil, fmt.Errorf("invalid suggestion creator PN at index %d: %w", i, err)
				}
				attrs["creator_pn"] = creatorPN
			}
		}
		nodes[i] = waBinary.Node{
			Tag:   "sub_group_suggestion",
			Attrs: attrs,
		}
	}
	resp, err := cli.sendGroupIQ(ctx, iqSet, community, waBinary.Node{
		Tag: "sub_group_suggestions_action",
		Content: []waBinary.Node{{
			Tag:     string(action),
			Content: nodes,
		}},
	})
	if err != nil {
		return nil, err
	}
	results, usernames, err := parseSubGroupSuggestionsActionResponse(resp, action)
	if err != nil {
		return nil, err
	}
	cli.storeContactUsernamesBestEffort(ctx, usernames)
	return results, nil
}

func parseSubGroupSuggestionsActionResponse(resp *waBinary.Node, action SubGroupSuggestionAction) ([]types.SubGroupSuggestionResult, []store.ContactUsernameEntry, error) {
	wrapper, ok := resp.GetOptionalChildByTag("sub_group_suggestions_action")
	if !ok {
		return nil, nil, &ElementMissingError{Tag: "sub_group_suggestions_action", In: "response to subgroup suggestions action"}
	}
	actionNode, ok := wrapper.GetOptionalChildByTag(string(action))
	if !ok {
		return nil, nil, &ElementMissingError{Tag: string(action), In: "response to subgroup suggestions action"}
	}
	items := actionNode.GetChildrenByTag("sub_group_suggestion")
	if len(items) == 0 {
		return nil, nil, &ElementMissingError{Tag: "sub_group_suggestion", In: "response to subgroup suggestions action"}
	}
	results := make([]types.SubGroupSuggestionResult, len(items))
	var usernames []store.ContactUsernameEntry
	for i := range items {
		ag := items[i].AttrGetter()
		res := types.SubGroupSuggestionResult{
			JID:   ag.JID("jid"),
			Error: ag.OptionalInt("error"),
		}
		if action != SubGroupSuggestionActionCancel {
			res.Creator = ag.JID("creator")
			res.CreatorPN = ag.OptionalJIDOrEmpty("creator_pn")
			res.CreatorUsername = ag.OptionalString("creator_username")
		}
		if !ag.OK() {
			return nil, nil, fmt.Errorf("malformed subgroup suggestion result: %w", ag.Error())
		}
		if res.JID.Server != types.GroupServer {
			return nil, nil, fmt.Errorf("subgroup suggestion result jid %s is not a group JID", res.JID)
		}
		if res.CreatorUsername != "" && res.Creator.Server == types.HiddenUserServer {
			usernames = append(usernames, store.ContactUsernameEntry{
				JID:      res.Creator,
				Username: res.CreatorUsername,
			})
		}
		results[i] = res
	}
	return results, usernames, nil
}

type ParticipantChange string

const (
	ParticipantChangeAdd     ParticipantChange = "add"
	ParticipantChangeRemove  ParticipantChange = "remove"
	ParticipantChangePromote ParticipantChange = "promote"
	ParticipantChangeDemote  ParticipantChange = "demote"
)

// UpdateGroupParticipants can be used to add, remove, promote and demote members in a WhatsApp group.
func (cli *Client) UpdateGroupParticipants(ctx context.Context, jid types.JID, participantChanges []types.JID, action ParticipantChange) ([]types.GroupParticipant, error) {
	content := make([]waBinary.Node, len(participantChanges))
	for i, participantJID := range participantChanges {
		content[i] = waBinary.Node{
			Tag:   "participant",
			Attrs: waBinary.Attrs{"jid": participantJID},
		}
		if participantJID.Server == types.HiddenUserServer && action == ParticipantChangeAdd {
			pn, err := cli.Store.LIDs.GetPNForLID(ctx, participantJID)
			if err != nil {
				return nil, fmt.Errorf("failed to get phone number for LID %s: %v", participantJID, err)
			} else if !pn.IsEmpty() {
				content[i].Attrs["phone_number"] = pn
			}
		}
		if action == ParticipantChangeAdd {
			token, err := cli.ensureTCToken(ctx, participantJID)
			if err != nil {
				return nil, fmt.Errorf("failed to get privacy token for participant %s: %v", participantJID, err)
			} else if len(token) > 0 {
				content[i].Content = []waBinary.Node{{
					Tag:     "privacy",
					Content: token,
				}}
			}
		}
	}
	resp, err := cli.sendGroupIQ(ctx, iqSet, jid, waBinary.Node{
		Tag:     string(action),
		Content: content,
	})
	if err != nil {
		return nil, err
	}
	requestAction, ok := resp.GetOptionalChildByTag(string(action))
	if !ok {
		return nil, &ElementMissingError{Tag: string(action), In: "response to group participants update"}
	}
	requestParticipants := requestAction.GetChildrenByTag("participant")
	participants := make([]types.GroupParticipant, len(requestParticipants))
	for i, child := range requestParticipants {
		participants[i] = parseParticipant(child.AttrGetter(), &child)
	}
	cli.storeContactUsernamesBestEffort(ctx, groupParticipantUsernames(participants))
	return participants, nil
}

// GetGroupRequestParticipants gets the list of participants that have requested to join the group.
func (cli *Client) GetGroupRequestParticipants(ctx context.Context, jid types.JID) ([]types.GroupParticipantRequest, error) {
	resp, err := cli.sendGroupIQ(ctx, iqGet, jid, waBinary.Node{
		Tag: "membership_approval_requests",
	})
	if err != nil {
		return nil, err
	}
	request, ok := resp.GetOptionalChildByTag("membership_approval_requests")
	if !ok {
		return nil, &ElementMissingError{Tag: "membership_approval_requests", In: "response to group request participants query"}
	}
	requestParticipants := request.GetChildrenByTag("membership_approval_request")
	participants, usernames := parseGroupParticipantRequests(requestParticipants)
	cli.storeContactUsernamesBestEffort(ctx, usernames)
	return participants, nil
}

func parseGroupParticipantRequests(nodes []waBinary.Node) ([]types.GroupParticipantRequest, []store.ContactUsernameEntry) {
	participants := make([]types.GroupParticipantRequest, len(nodes))
	usernames := make([]store.ContactUsernameEntry, 0, len(nodes))
	for i := range nodes {
		ag := nodes[i].AttrGetter()
		participant := parseParticipant(ag, &nodes[i])
		participants[i] = types.GroupParticipantRequest{
			JID:         participant.JID,
			RequestedAt: ag.UnixTime("request_time"),
		}
		usernames = append(usernames, groupParticipantUsernames([]types.GroupParticipant{participant})...)
	}
	return participants, usernames
}

type ParticipantRequestChange string

const (
	ParticipantChangeApprove ParticipantRequestChange = "approve"
	ParticipantChangeReject  ParticipantRequestChange = "reject"
)

// UpdateGroupRequestParticipants can be used to approve or reject requests to join the group.
func (cli *Client) UpdateGroupRequestParticipants(ctx context.Context, jid types.JID, participantChanges []types.JID, action ParticipantRequestChange) ([]types.GroupParticipant, error) {
	content := make([]waBinary.Node, len(participantChanges))
	for i, participantJID := range participantChanges {
		content[i] = waBinary.Node{
			Tag:   "participant",
			Attrs: waBinary.Attrs{"jid": participantJID},
		}
	}
	resp, err := cli.sendGroupIQ(ctx, iqSet, jid, waBinary.Node{
		Tag: "membership_requests_action",
		Content: []waBinary.Node{{
			Tag:     string(action),
			Content: content,
		}},
	})
	if err != nil {
		return nil, err
	}
	request, ok := resp.GetOptionalChildByTag("membership_requests_action")
	if !ok {
		return nil, &ElementMissingError{Tag: "membership_requests_action", In: "response to group request participants update"}
	}
	requestAction, ok := request.GetOptionalChildByTag(string(action))
	if !ok {
		return nil, &ElementMissingError{Tag: string(action), In: "response to group request participants update"}
	}
	requestParticipants := requestAction.GetChildrenByTag("participant")
	participants := make([]types.GroupParticipant, len(requestParticipants))
	for i, child := range requestParticipants {
		participants[i] = parseParticipant(child.AttrGetter(), &child)
	}
	cli.storeContactUsernamesBestEffort(ctx, groupParticipantUsernames(participants))
	return participants, nil
}

// CancelGroupMembershipRequests cancels pending join/membership requests for the given participants in a group.
func (cli *Client) CancelGroupMembershipRequests(ctx context.Context, jid types.JID, participants []types.JID) ([]types.GroupParticipant, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	jid, err := validateGroupJID(jid)
	if err != nil {
		return nil, err
	}
	if len(participants) == 0 || len(participants) > 19999 {
		return nil, fmt.Errorf("cancel membership requests requires between 1 and 19999 participants, got %d", len(participants))
	}
	content := make([]waBinary.Node, len(participants))
	for i, participantJID := range participants {
		participantJID, err = validateUserJID(participantJID)
		if err != nil {
			return nil, fmt.Errorf("invalid participant JID at index %d: %w", i, err)
		}
		content[i] = waBinary.Node{
			Tag:   "participant",
			Attrs: waBinary.Attrs{"jid": participantJID},
		}
	}
	resp, err := cli.sendGroupIQ(ctx, iqSet, jid, waBinary.Node{
		Tag:     "cancel_membership_requests",
		Content: content,
	})
	if err != nil {
		return nil, err
	}
	parsed, err := parseStrictParticipantResponse(resp, "cancel_membership_requests", "response to cancel group membership requests")
	if err != nil {
		return nil, err
	}
	cli.storeContactUsernamesBestEffort(ctx, groupParticipantUsernames(parsed))
	return parsed, nil
}

// SetGroupPhoto updates the group picture/icon of the given group on WhatsApp.
// The avatar should be a JPEG photo, other formats may be rejected with ErrInvalidImageFormat.
// The bytes can be nil to remove the photo. Returns the new picture ID.
func (cli *Client) SetGroupPhoto(ctx context.Context, jid types.JID, avatar []byte) (string, error) {
	var content any
	if avatar != nil {
		content = []waBinary.Node{{
			Tag:     "picture",
			Attrs:   waBinary.Attrs{"type": "image"},
			Content: avatar,
		}}
	}
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "w:profile:picture",
		Type:      iqSet,
		To:        types.ServerJID,
		Target:    jid,
		Content:   content,
	})
	if errors.Is(err, ErrIQNotAcceptable) {
		return "", wrapIQError(ErrInvalidImageFormat, err)
	} else if err != nil {
		return "", err
	}
	if avatar == nil {
		return "remove", nil
	}
	pictureID, ok := resp.GetChildByTag("picture").Attrs["id"].(string)
	if !ok {
		return "", fmt.Errorf("didn't find picture ID in response")
	}
	return pictureID, nil
}

// SetGroupName updates the name (subject) of the given group on WhatsApp.
func (cli *Client) SetGroupName(ctx context.Context, jid types.JID, name string) error {
	_, err := cli.sendGroupIQ(ctx, iqSet, jid, waBinary.Node{
		Tag:     "subject",
		Content: []byte(name),
	})
	return err
}

// SetGroupTopic updates the topic (description) of the given group on WhatsApp.
//
// The previousID and newID fields are optional. If the previous ID is not specified, this will
// automatically fetch the current group info to find the previous topic ID. If the new ID is not
// specified, one will be generated with Client.GenerateMessageID().
func (cli *Client) SetGroupTopic(ctx context.Context, jid types.JID, previousID, newID, topic string) error {
	if previousID == "" {
		oldInfo, err := cli.GetGroupInfo(ctx, jid)
		if err != nil {
			return fmt.Errorf("failed to get old group info to update topic: %v", err)
		}
		previousID = oldInfo.TopicID
	}
	if newID == "" {
		newID = cli.GenerateMessageID()
	}
	attrs := waBinary.Attrs{
		"id": newID,
	}
	if previousID != "" {
		attrs["prev"] = previousID
	}
	content := []waBinary.Node{{
		Tag:     "body",
		Content: []byte(topic),
	}}
	if len(topic) == 0 {
		attrs["delete"] = "true"
		content = nil
	}
	_, err := cli.sendGroupIQ(ctx, iqSet, jid, waBinary.Node{
		Tag:     "description",
		Attrs:   attrs,
		Content: content,
	})
	return err
}

// SetGroupLocked changes whether the group is locked (i.e. whether only admins can modify group info).
func (cli *Client) SetGroupLocked(ctx context.Context, jid types.JID, locked bool) error {
	tag := "locked"
	if !locked {
		tag = "unlocked"
	}
	_, err := cli.sendGroupIQ(ctx, iqSet, jid, waBinary.Node{Tag: tag})
	return err
}

// SetGroupAnnounce changes whether the group is in announce mode (i.e. whether only admins can send messages).
func (cli *Client) SetGroupAnnounce(ctx context.Context, jid types.JID, announce bool) error {
	tag := "announcement"
	if !announce {
		tag = "not_announcement"
	}
	_, err := cli.sendGroupIQ(ctx, iqSet, jid, waBinary.Node{Tag: tag})
	return err
}

// SetGroupAllowAdminReports changes whether members can report messages to group admins.
func (cli *Client) SetGroupAllowAdminReports(ctx context.Context, jid types.JID, allow bool) error {
	tag := "allow_admin_reports"
	if !allow {
		tag = "not_allow_admin_reports"
	}
	_, err := cli.sendGroupIQ(ctx, iqSet, jid, waBinary.Node{Tag: tag})
	return err
}

// ReportGroupMessageToAdmins reports a group message to the group admins for review.
func (cli *Client) ReportGroupMessageToAdmins(ctx context.Context, jid types.JID, messageID types.MessageID) error {
	if messageID == "" {
		return errors.New("message ID cannot be empty")
	}
	_, err := cli.sendGroupIQ(ctx, iqSet, jid, waBinary.Node{
		Tag: "reports",
		Content: []waBinary.Node{{
			Tag:   "report",
			Attrs: waBinary.Attrs{"message_id": string(messageID)},
		}},
	})
	return err
}

// GetGroupAdminReports fetches the messages reported to group admins.
func (cli *Client) GetGroupAdminReports(ctx context.Context, jid types.JID) ([]types.GroupAdminReport, error) {
	resp, err := cli.sendGroupIQ(ctx, iqGet, jid, waBinary.Node{Tag: "reports"})
	if err != nil {
		return nil, err
	}
	reports, lidPairs, usernames, err := parseGroupAdminReports(resp)
	if err != nil {
		return nil, err
	}
	if len(lidPairs) > 0 && cli.Store != nil && cli.Store.LIDs != nil {
		if err = cli.Store.LIDs.PutManyLIDMappings(ctx, lidPairs); err != nil {
			cli.Log.Warnf("Failed to store LID mappings from group admin reports: %v", err)
		}
	}
	cli.storeContactUsernamesBestEffort(ctx, usernames)
	return reports, nil
}

func parseGroupAdminReports(resp *waBinary.Node) ([]types.GroupAdminReport, []store.LIDMapping, []store.ContactUsernameEntry, error) {
	reportsNode, ok := resp.GetOptionalChildByTag("reports")
	if !ok {
		return nil, nil, nil, &ElementMissingError{Tag: "reports", In: "response to group admin reports query"}
	}
	reportNodes := reportsNode.GetChildrenByTag("report")
	reports := make([]types.GroupAdminReport, 0, len(reportNodes))
	var lidPairs []store.LIDMapping
	var usernames []store.ContactUsernameEntry
	for _, reportNode := range reportNodes {
		ag := reportNode.AttrGetter()
		msgID := types.MessageID(ag.String("message_id"))
		if !ag.OK() || msgID == "" {
			if !ag.OK() {
				return nil, nil, nil, fmt.Errorf("invalid report node in group admin reports response: %w", ag.Error())
			}
			return nil, nil, nil, fmt.Errorf("report node in group admin reports response has empty message_id")
		}
		reporterNodes := reportNode.GetChildrenByTag("reporter")
		if len(reporterNodes) == 0 {
			return nil, nil, nil, fmt.Errorf("report %s in group admin reports response has no reporters", msgID)
		}
		reporters := make([]types.GroupAdminReporter, 0, len(reporterNodes))
		for _, reporterNode := range reporterNodes {
			rag := reporterNode.AttrGetter()
			jid := rag.JID("jid")
			ts := rag.Int64("timestamp")
			phoneNumber := rag.OptionalJIDOrEmpty("phone_number")
			username := rag.OptionalString("username")
			if !rag.OK() {
				return nil, nil, nil, fmt.Errorf("invalid reporter node in group admin report %s: %w", msgID, rag.Error())
			}
			if jid.IsEmpty() || ts < 0 {
				return nil, nil, nil, fmt.Errorf("invalid reporter node in group admin report %s: jid=%q timestamp=%d", msgID, jid, ts)
			}
			reporters = append(reporters, types.GroupAdminReporter{
				JID:         jid,
				PhoneNumber: phoneNumber,
				Username:    username,
				Timestamp:   time.Unix(ts, 0),
			})
			if jid.Server == types.HiddenUserServer && !phoneNumber.IsEmpty() {
				lidPairs = append(lidPairs, store.LIDMapping{
					LID: jid,
					PN:  phoneNumber,
				})
			}
			if username != "" && jid.Server == types.HiddenUserServer {
				usernames = append(usernames, store.ContactUsernameEntry{
					JID:      jid.ToNonAD(),
					Username: username,
				})
			}
		}
		reports = append(reports, types.GroupAdminReport{
			MessageID: msgID,
			Reporters: reporters,
		})
	}
	return reports, lidPairs, usernames, nil
}

// GetGroupInviteLink requests the invite link to the group from the WhatsApp servers.
//
// If reset is true, then the old invite link will be revoked and a new one generated.
func (cli *Client) GetGroupInviteLink(ctx context.Context, jid types.JID, reset bool) (string, error) {
	iqType := iqGet
	if reset {
		iqType = iqSet
	}
	resp, err := cli.sendGroupIQ(ctx, iqType, jid, waBinary.Node{Tag: "invite"})
	if errors.Is(err, ErrIQNotAuthorized) {
		return "", wrapIQError(ErrGroupInviteLinkUnauthorized, err)
	} else if errors.Is(err, ErrIQNotFound) {
		return "", wrapIQError(ErrGroupNotFound, err)
	} else if errors.Is(err, ErrIQForbidden) {
		return "", wrapIQError(ErrNotInGroup, err)
	} else if err != nil {
		return "", err
	}
	code, ok := resp.GetChildByTag("invite").Attrs["code"].(string)
	if !ok {
		return "", fmt.Errorf("didn't find invite code in response")
	}
	return InviteLinkPrefix + code, nil
}

// GetGroupInfoFromInvite gets the group info from an invite message.
//
// Note that this is specifically for invite messages, not invite links. Use GetGroupInfoFromLink for resolving chat.whatsapp.com links.
func (cli *Client) GetGroupInfoFromInvite(ctx context.Context, jid, inviter types.JID, code string, expiration int64) (*types.GroupInfo, error) {
	resp, err := cli.sendGroupIQ(ctx, iqGet, jid, waBinary.Node{
		Tag: "query",
		Content: []waBinary.Node{{
			Tag: "add_request",
			Attrs: waBinary.Attrs{
				"code":       code,
				"expiration": expiration,
				"admin":      inviter,
			},
		}},
	})
	if err != nil {
		return nil, err
	}
	groupNode, ok := resp.GetOptionalChildByTag("group")
	if !ok {
		return nil, &ElementMissingError{Tag: "group", In: "response to invite group info query"}
	}
	return cli.parseGroupNodeAndStoreUsernames(ctx, &groupNode)
}

// JoinGroupWithInvite joins a group using an invite message.
//
// Note that this is specifically for invite messages, not invite links. Use JoinGroupWithLink for joining with chat.whatsapp.com links.
func (cli *Client) JoinGroupWithInvite(ctx context.Context, jid, inviter types.JID, code string, expiration int64) error {
	_, err := cli.sendGroupIQ(ctx, iqSet, jid, waBinary.Node{
		Tag: "accept",
		Attrs: waBinary.Attrs{
			"code":       code,
			"expiration": expiration,
			"admin":      inviter,
		},
	})
	return err
}

// RevokeGroupRequestCode revokes pending group invite v4 add-request codes for the given participants.
func (cli *Client) RevokeGroupRequestCode(ctx context.Context, jid types.JID, participants []types.JID) ([]types.GroupParticipant, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	jid, err := validateGroupJID(jid)
	if err != nil {
		return nil, err
	}
	if len(participants) == 0 || len(participants) > 1000 {
		return nil, fmt.Errorf("revoke request code requires between 1 and 1000 participants, got %d", len(participants))
	}
	content := make([]waBinary.Node, len(participants))
	for i, participantJID := range participants {
		participantJID, err = validateUserJID(participantJID)
		if err != nil {
			return nil, fmt.Errorf("invalid participant JID at index %d: %w", i, err)
		}
		content[i] = waBinary.Node{
			Tag:   "participant",
			Attrs: waBinary.Attrs{"jid": participantJID},
		}
	}
	resp, err := cli.sendGroupIQ(ctx, iqSet, jid, waBinary.Node{
		Tag:     "revoke",
		Content: content,
	})
	if err != nil {
		return nil, err
	}
	parsed, err := parseStrictParticipantResponse(resp, "revoke", "response to revoke group request code")
	if err != nil {
		return nil, err
	}
	cli.storeContactUsernamesBestEffort(ctx, groupParticipantUsernames(parsed))
	return parsed, nil
}

func parseStrictParticipantResponse(resp *waBinary.Node, tag, contextDesc string) ([]types.GroupParticipant, error) {
	wrapper, ok := resp.GetOptionalChildByTag(tag)
	if !ok {
		return nil, &ElementMissingError{Tag: tag, In: contextDesc}
	}
	nodes := wrapper.GetChildrenByTag("participant")
	if len(nodes) == 0 {
		return nil, &ElementMissingError{Tag: "participant", In: contextDesc}
	}
	participants := make([]types.GroupParticipant, len(nodes))
	for i := range nodes {
		ag := nodes[i].AttrGetter()
		p := parseParticipant(ag, &nodes[i])
		if !ag.OK() {
			return nil, fmt.Errorf("malformed participant in %s: %w", contextDesc, ag.Error())
		}
		participants[i] = p
	}
	return participants, nil
}

// GetGroupInfoFromLink resolves the given invite link and asks the WhatsApp servers for info about the group.
// This will not cause the user to join the group.
func (cli *Client) GetGroupInfoFromLink(ctx context.Context, code string) (*types.GroupInfo, error) {
	resp, err := cli.sendGroupIQ(ctx, iqGet, types.GroupServerJID, waBinary.Node{
		Tag: "invite",
		Attrs: waBinary.Attrs{
			"code": stripURLPrefix(code, InviteLinkPrefix),
		},
	})
	if errors.Is(err, ErrIQGone) {
		return nil, wrapIQError(ErrInviteLinkRevoked, err)
	} else if errors.Is(err, ErrIQNotAcceptable) {
		return nil, wrapIQError(ErrInviteLinkInvalid, err)
	} else if err != nil {
		return nil, err
	}
	groupNode, ok := resp.GetOptionalChildByTag("group")
	if !ok {
		return nil, &ElementMissingError{Tag: "group", In: "response to group link info query"}
	}
	return cli.parseGroupNodeAndStoreUsernames(ctx, &groupNode)
}

// JoinGroupWithLink joins the group using the given invite link.
func (cli *Client) JoinGroupWithLink(ctx context.Context, code string) (types.JID, error) {
	resp, err := cli.sendGroupIQ(ctx, iqSet, types.GroupServerJID, waBinary.Node{
		Tag: "invite",
		Attrs: waBinary.Attrs{
			"code": stripURLPrefix(code, InviteLinkPrefix),
		},
	})
	if errors.Is(err, ErrIQGone) {
		return types.EmptyJID, wrapIQError(ErrInviteLinkRevoked, err)
	} else if errors.Is(err, ErrIQNotAcceptable) {
		return types.EmptyJID, wrapIQError(ErrInviteLinkInvalid, err)
	} else if err != nil {
		return types.EmptyJID, err
	}
	membershipApprovalModeNode, ok := resp.GetOptionalChildByTag("membership_approval_request")
	if ok {
		return membershipApprovalModeNode.AttrGetter().JID("jid"), nil
	}
	groupNode, ok := resp.GetOptionalChildByTag("group")
	if !ok {
		return types.EmptyJID, &ElementMissingError{Tag: "group", In: "response to group link join query"}
	}
	return groupNode.AttrGetter().JID("jid"), nil
}

// GetJoinedGroups returns the list of groups the user is participating in.
func (cli *Client) GetJoinedGroups(ctx context.Context) ([]*types.GroupInfo, error) {
	resp, err := cli.sendGroupIQ(ctx, iqGet, types.GroupServerJID, waBinary.Node{
		Tag: "participating",
		Content: []waBinary.Node{
			{Tag: "participants"},
			{Tag: "description"},
		},
	})
	if err != nil {
		return nil, err
	}
	groups, ok := resp.GetOptionalChildByTag("groups")
	if !ok {
		return nil, &ElementMissingError{Tag: "groups", In: "response to group list query"}
	}
	children := groups.GetChildren()
	infos := make([]*types.GroupInfo, 0, len(children))
	var allLIDPairs []store.LIDMapping
	var allRedactedPhones []store.RedactedPhoneEntry
	var allUsernames []store.ContactUsernameEntry
	for _, child := range children {
		if child.Tag != "group" {
			cli.Log.Debugf("Unexpected child in group list response: %s", &child)
			continue
		}
		parsed, parseErr := cli.parseGroupNode(&child)
		if parseErr != nil {
			cli.Log.Warnf("Error parsing group %s: %v", parsed.JID, parseErr)
		}
		lidPairs, redactedPhones := cli.cacheGroupInfo(parsed, true)
		allLIDPairs = append(allLIDPairs, lidPairs...)
		allRedactedPhones = append(allRedactedPhones, redactedPhones...)
		allUsernames = append(allUsernames, groupContactUsernames(parsed)...)
		infos = append(infos, parsed)
	}
	err = cli.Store.LIDs.PutManyLIDMappings(ctx, allLIDPairs)
	if err != nil {
		cli.Log.Warnf("Failed to store LID mappings from joined groups: %v", err)
	}
	err = cli.Store.Contacts.PutManyRedactedPhones(ctx, allRedactedPhones)
	if err != nil {
		cli.Log.Warnf("Failed to store redacted phones from joined groups: %v", err)
	}
	if err = putContactUsernames(ctx, cli.Store.Contacts, allUsernames); err != nil {
		cli.Log.Warnf("Failed to store usernames from joined groups: %v", err)
	}
	return infos, nil
}

// GetSubGroups gets the subgroups of the given community.
func (cli *Client) GetSubGroups(ctx context.Context, community types.JID) ([]*types.GroupLinkTarget, error) {
	res, err := cli.sendGroupIQ(ctx, iqGet, community, waBinary.Node{Tag: "sub_groups"})
	if err != nil {
		return nil, err
	}
	groups, ok := res.GetOptionalChildByTag("sub_groups")
	if !ok {
		return nil, &ElementMissingError{Tag: "sub_groups", In: "response to subgroups query"}
	}
	var parsedGroups []*types.GroupLinkTarget
	for _, child := range groups.GetChildren() {
		if child.Tag == "group" {
			parsedGroup, err := parseGroupLinkTargetNode(&child)
			if err != nil {
				return parsedGroups, fmt.Errorf("failed to parse group in subgroups list: %w", err)
			}
			parsedGroups = append(parsedGroups, &parsedGroup)
		}
	}
	return parsedGroups, nil
}

// GetLinkedGroupsParticipants gets all the participants in the groups of the given community.
func (cli *Client) GetLinkedGroupsParticipants(ctx context.Context, community types.JID) ([]types.JID, error) {
	res, err := cli.sendGroupIQ(ctx, iqGet, community, waBinary.Node{Tag: "linked_groups_participants"})
	if err != nil {
		return nil, err
	}
	participants, ok := res.GetOptionalChildByTag("linked_groups_participants")
	if !ok {
		return nil, &ElementMissingError{Tag: "linked_groups_participants", In: "response to community participants query"}
	}
	members, lidPairs, usernames := parseParticipantList(&participants)
	if len(lidPairs) > 0 {
		err = cli.Store.LIDs.PutManyLIDMappings(ctx, lidPairs)
		if err != nil {
			cli.Log.Warnf("Failed to store LID mappings for community participants: %v", err)
		}
	}
	cli.storeContactUsernamesBestEffort(ctx, usernames)
	return members, nil
}

// GetGroupInfo requests basic info about a group chat from the WhatsApp servers.
func (cli *Client) GetGroupInfo(ctx context.Context, jid types.JID) (*types.GroupInfo, error) {
	return cli.getGroupInfo(ctx, jid, true)
}

// BatchGroupInfoParams contains optional parameters for BatchGetGroupInfo.
type BatchGroupInfoParams struct {
	// Context sets the optional context attribute on the <query> node
	// (for example "get_participating_groups_paginated").
	Context string
}

// BatchGetGroupInfo fetches metadata for up to 10,000 groups in a single query.
//
// Each entry in the returned slice corresponds to a <group> child in the server response:
// full metadata sets GroupInfo, truncated entries set Truncated and Size, and per-group
// failures (such as 403 or 404) set Error.
func (cli *Client) BatchGetGroupInfo(ctx context.Context, jids []types.JID, params *BatchGroupInfoParams) ([]types.BatchGroupInfoResult, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if len(jids) == 0 || len(jids) > 10000 {
		return nil, fmt.Errorf("batch group info requires between 1 and 10000 group JIDs, got %d", len(jids))
	}
	groupNodes := make([]waBinary.Node, len(jids))
	for i, jid := range jids {
		jid, err := validateGroupJID(jid)
		if err != nil {
			return nil, fmt.Errorf("invalid group JID at index %d: %w", i, err)
		}
		groupNodes[i] = waBinary.Node{
			Tag:   "group",
			Attrs: waBinary.Attrs{"jid": jid},
		}
	}
	queryAttrs := waBinary.Attrs{}
	if params != nil && params.Context != "" {
		queryAttrs["context"] = params.Context
	}
	resp, err := cli.sendGroupIQ(ctx, iqGet, types.GroupServerJID, waBinary.Node{
		Tag:     "query",
		Attrs:   queryAttrs,
		Content: groupNodes,
	})
	if err != nil {
		return nil, err
	}
	return cli.parseBatchGroupInfoResponse(ctx, resp)
}

func (cli *Client) parseBatchGroupInfoResponse(ctx context.Context, resp *waBinary.Node) ([]types.BatchGroupInfoResult, error) {
	groupsNode, ok := resp.GetOptionalChildByTag("groups")
	if !ok {
		return nil, &ElementMissingError{Tag: "groups", In: "response to batch group info query"}
	}
	children := groupsNode.GetChildrenByTag("group")
	if len(children) == 0 {
		return nil, &ElementMissingError{Tag: "group", In: "response to batch group info query"}
	}
	results := make([]types.BatchGroupInfoResult, 0, len(children))
	var allLIDPairs []store.LIDMapping
	var allRedactedPhones []store.RedactedPhoneEntry
	var allUsernames []store.ContactUsernameEntry
	for i := range children {
		child := &children[i]
		ag := child.AttrGetter()
		id := ag.String("id")
		if !ag.OK() || id == "" {
			return nil, fmt.Errorf("malformed group element in batch group info response: %w", ag.Error())
		}
		jid := types.NewJID(id, types.GroupServer)
		if _, hasErr := child.Attrs["error"]; hasErr {
			errCode := ag.Int("error")
			if !ag.OK() {
				return nil, fmt.Errorf("malformed error attribute on group %s: %w", jid, ag.Error())
			}
			results = append(results, types.BatchGroupInfoResult{
				JID:   jid,
				Error: errCode,
			})
			continue
		}
		if ag.OptionalString("truncated") == "true" {
			size := ag.Int("size")
			if !ag.OK() {
				return nil, fmt.Errorf("malformed truncated group %s: %w", jid, ag.Error())
			}
			results = append(results, types.BatchGroupInfoResult{
				JID:       jid,
				Truncated: true,
				Size:      size,
			})
			continue
		}
		parsed, parseErr := cli.parseGroupNode(child)
		if parseErr != nil {
			return nil, fmt.Errorf("failed to parse group %s in batch response: %w", jid, parseErr)
		}
		lidPairs, redactedPhones := cli.cacheGroupInfo(parsed, true)
		allLIDPairs = append(allLIDPairs, lidPairs...)
		allRedactedPhones = append(allRedactedPhones, redactedPhones...)
		allUsernames = append(allUsernames, groupContactUsernames(parsed)...)
		results = append(results, types.BatchGroupInfoResult{
			JID:       parsed.JID,
			GroupInfo: parsed,
			Size:      parsed.ParticipantCount,
		})
	}
	if len(allLIDPairs) > 0 && cli.Store != nil && cli.Store.LIDs != nil {
		if err := cli.Store.LIDs.PutManyLIDMappings(ctx, allLIDPairs); err != nil {
			cli.Log.Warnf("Failed to store LID mappings from batch group info: %v", err)
		}
	}
	if len(allRedactedPhones) > 0 && cli.Store != nil && cli.Store.Contacts != nil {
		if err := cli.Store.Contacts.PutManyRedactedPhones(ctx, allRedactedPhones); err != nil {
			cli.Log.Warnf("Failed to store redacted phones from batch group info: %v", err)
		}
	}
	cli.storeContactUsernamesBestEffort(ctx, allUsernames)
	return results, nil
}

// GetGroupProfilePicturesParams contains optional query-level parameters for GetGroupProfilePictures.
type GetGroupProfilePicturesParams struct {
	// To is the community group JID to send the query to. If empty, the query is sent to g.us.
	To types.JID
	// SubGroupHintJID sets the optional linked_groups_membership_hint attribute on <pictures>.
	SubGroupHintJID types.JID
	// Size sets the optional size attribute on <pictures> when greater than zero.
	Size int
}

// GetGroupProfilePictures queries profile pictures for one or more community parent groups or subgroups.
func (cli *Client) GetGroupProfilePictures(ctx context.Context, targets []types.GroupProfilePictureTarget, params *GetGroupProfilePicturesParams) ([]types.GroupProfilePictureResult, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if len(targets) == 0 || len(targets) > 1000 {
		return nil, fmt.Errorf("group profile pictures query requires between 1 and 1000 targets, got %d", len(targets))
	}
	to := types.GroupServerJID
	picturesAttrs := waBinary.Attrs{}
	if params != nil {
		if !params.To.IsEmpty() {
			var err error
			to, err = validateGroupJID(params.To)
			if err != nil {
				return nil, fmt.Errorf("invalid target community JID: %w", err)
			}
		}
		if !params.SubGroupHintJID.IsEmpty() {
			hint, err := validateGroupJID(params.SubGroupHintJID)
			if err != nil {
				return nil, fmt.Errorf("invalid subgroup hint JID: %w", err)
			}
			picturesAttrs["linked_groups_membership_hint"] = hint
		}
		if params.Size < 0 {
			return nil, fmt.Errorf("group profile pictures size must not be negative, got %d", params.Size)
		}
		if params.Size > 0 {
			picturesAttrs["size"] = params.Size
		}
	}
	pictureNodes := make([]waBinary.Node, len(targets))
	for i, target := range targets {
		jid, err := validateGroupJID(target.JID)
		if err != nil {
			return nil, fmt.Errorf("invalid group JID at index %d: %w", i, err)
		}
		queryKind := target.Query
		if queryKind == "" {
			queryKind = "url"
		}
		if queryKind != "url" && queryKind != "blob" {
			return nil, fmt.Errorf("invalid picture query %q at index %d, must be 'url' or 'blob'", target.Query, i)
		}
		picType := "image"
		if target.Preview {
			picType = "preview"
		}
		attrs := waBinary.Attrs{
			"type":  picType,
			"query": queryKind,
		}
		if target.IsParentGroup {
			attrs["parent_group_jid"] = jid
		} else {
			attrs["sub_group_jid"] = jid
		}
		if target.ExistingID != "" {
			attrs["id"] = target.ExistingID
		}
		pictureNodes[i] = waBinary.Node{
			Tag:   "picture",
			Attrs: attrs,
		}
	}
	resp, err := cli.sendGroupIQ(ctx, iqGet, to, waBinary.Node{
		Tag:     "pictures",
		Attrs:   picturesAttrs,
		Content: pictureNodes,
	})
	if err != nil {
		return nil, err
	}
	return parseGroupProfilePicturesResponse(resp)
}

func parseGroupProfilePicturesResponse(resp *waBinary.Node) ([]types.GroupProfilePictureResult, error) {
	picsNode, ok := resp.GetOptionalChildByTag("pictures")
	if !ok {
		return nil, &ElementMissingError{Tag: "pictures", In: "response to group profile pictures query"}
	}
	children := picsNode.GetChildrenByTag("picture")
	if len(children) == 0 {
		return nil, &ElementMissingError{Tag: "picture", In: "response to group profile pictures query"}
	}
	results := make([]types.GroupProfilePictureResult, len(children))
	for i := range children {
		child := &children[i]
		ag := child.AttrGetter()
		parentJID := ag.OptionalJIDOrEmpty("parent_group_jid")
		subJID := ag.OptionalJIDOrEmpty("sub_group_jid")
		var res types.GroupProfilePictureResult
		switch {
		case !parentJID.IsEmpty() && subJID.IsEmpty():
			res.JID = parentJID
			res.IsParentGroup = true
		case parentJID.IsEmpty() && !subJID.IsEmpty():
			res.JID = subJID
			res.IsParentGroup = false
		default:
			return nil, fmt.Errorf("picture element must contain exactly one of parent_group_jid or sub_group_jid")
		}
		if res.JID.Server != types.GroupServer {
			return nil, fmt.Errorf("picture element jid %s is not a group JID", res.JID)
		}
		if _, hasStatus := child.Attrs["status"]; hasStatus {
			res.Status = ag.Int("status")
			if !ag.OK() {
				return nil, fmt.Errorf("malformed status on picture %s: %w", res.JID, ag.Error())
			}
			results[i] = res
			continue
		}
		picID := ag.String("id")
		picType := ag.String("type")
		if !ag.OK() {
			return nil, fmt.Errorf("malformed picture %s: %w", res.JID, ag.Error())
		}
		if picType != "image" && picType != "preview" {
			return nil, fmt.Errorf("unexpected picture type %q for %s", picType, res.JID)
		}
		info := &types.ProfilePictureInfo{
			ID:         picID,
			Type:       picType,
			URL:        ag.OptionalString("url"),
			DirectPath: ag.OptionalString("direct_path"),
		}
		if !ag.OK() {
			return nil, fmt.Errorf("malformed picture URL attributes for %s: %w", res.JID, ag.Error())
		}
		if blob, ok := child.Content.([]byte); ok && len(blob) > 0 {
			res.Data = blob
		}
		res.Info = info
		results[i] = res
	}
	return results, nil
}

func (cli *Client) cacheGroupInfo(groupInfo *types.GroupInfo, lock bool) ([]store.LIDMapping, []store.RedactedPhoneEntry) {
	participants := make([]types.JID, len(groupInfo.Participants))
	lidPairs := make([]store.LIDMapping, len(groupInfo.Participants))
	redactedPhones := make([]store.RedactedPhoneEntry, 0)
	admins := make([]types.JID, 0)
	for i, part := range groupInfo.Participants {
		participants[i] = part.JID
		if part.IsAdmin || part.IsSuperAdmin {
			admins = append(admins, part.JID)
		}
		if !part.PhoneNumber.IsEmpty() && !part.LID.IsEmpty() {
			lidPairs[i] = store.LIDMapping{
				LID: part.LID,
				PN:  part.PhoneNumber,
			}
		}
		if part.DisplayName != "" && !part.LID.IsEmpty() {
			redactedPhones = append(redactedPhones, store.RedactedPhoneEntry{
				JID:           part.LID,
				RedactedPhone: part.DisplayName,
			})
		}
	}
	if lock {
		cli.groupCacheLock.Lock()
		defer cli.groupCacheLock.Unlock()
	}
	putBoundedCache(ensureMap(&cli.groupCache), groupInfo.JID, &groupMetaCache{
		AddressingMode:             groupInfo.AddressingMode,
		ReadOnly:                   groupInfo.IsAnnounce,
		CommunityAnnouncementGroup: groupInfo.IsAnnounce && groupInfo.IsDefaultSubGroup,
		Members:                    participants,
		Admins:                     admins,
	}, maxGroupCacheEntries)
	return lidPairs, redactedPhones
}

func groupContactUsernames(groupInfo *types.GroupInfo) []store.ContactUsernameEntry {
	return groupParticipantUsernames(groupInfo.Participants)
}

func (cli *Client) parseGroupNodeAndStoreUsernames(ctx context.Context, groupNode *waBinary.Node) (*types.GroupInfo, error) {
	groupInfo, err := cli.parseGroupNode(groupNode)
	if err != nil {
		return groupInfo, err
	}
	cli.storeContactUsernamesBestEffort(ctx, groupContactUsernames(groupInfo))
	return groupInfo, nil
}

func groupParticipantUsernames(participants []types.GroupParticipant) []store.ContactUsernameEntry {
	entries := make([]store.ContactUsernameEntry, 0, len(participants))
	for _, participant := range participants {
		if participant.Username == "" {
			continue
		}
		lid := participant.LID.ToNonAD()
		if lid.IsEmpty() && participant.JID.Server == types.HiddenUserServer {
			lid = participant.JID.ToNonAD()
		}
		if !lid.IsEmpty() {
			entries = append(entries, store.ContactUsernameEntry{JID: lid, Username: participant.Username})
		}
	}
	return entries
}

func (cli *Client) getGroupInfo(ctx context.Context, jid types.JID, lockParticipantCache bool) (*types.GroupInfo, error) {
	res, err := cli.sendGroupIQ(ctx, iqGet, jid, waBinary.Node{
		Tag:   "query",
		Attrs: waBinary.Attrs{"request": "interactive"},
	})
	if errors.Is(err, ErrIQNotFound) {
		return nil, wrapIQError(ErrGroupNotFound, err)
	} else if errors.Is(err, ErrIQForbidden) {
		return nil, wrapIQError(ErrNotInGroup, err)
	} else if err != nil {
		return nil, err
	}

	groupNode, ok := res.GetOptionalChildByTag("group")
	if !ok {
		return nil, &ElementMissingError{Tag: "groups", In: "response to group info query"}
	}
	groupInfo, err := cli.parseGroupNode(&groupNode)
	if err != nil {
		return groupInfo, err
	}
	lidPairs, redactedPhones := cli.cacheGroupInfo(groupInfo, lockParticipantCache)
	err = cli.Store.LIDs.PutManyLIDMappings(ctx, lidPairs)
	if err != nil {
		cli.Log.Warnf("Failed to store LID mappings for members of %s: %v", jid, err)
	}
	err = cli.Store.Contacts.PutManyRedactedPhones(ctx, redactedPhones)
	if err != nil {
		cli.Log.Warnf("Failed to store redacted phones for members of %s: %v", jid, err)
	}
	if err = putContactUsernames(ctx, cli.Store.Contacts, groupContactUsernames(groupInfo)); err != nil {
		cli.Log.Warnf("Failed to store usernames for members of %s: %v", jid, err)
	}
	return groupInfo, nil
}

func (cli *Client) getCachedGroupData(ctx context.Context, jid types.JID) (*groupMetaCache, error) {
	cli.groupCacheLock.Lock()
	defer cli.groupCacheLock.Unlock()
	if val, ok := cli.groupCache[jid]; ok {
		return val.clone(), nil
	}
	_, err := cli.getGroupInfo(ctx, jid, false)
	if err != nil {
		return nil, err
	}
	return cli.groupCache[jid].clone(), nil
}

// clone must be called while holding groupCacheLock. Callers use the result
// after releasing the lock, while notifications may update the cached metadata.
func (gmc *groupMetaCache) clone() *groupMetaCache {
	if gmc == nil {
		return nil
	}
	cloned := *gmc
	cloned.Members = slices.Clone(gmc.Members)
	cloned.Admins = slices.Clone(gmc.Admins)
	return &cloned
}

func parseParticipant(childAG *waBinary.AttrUtility, child *waBinary.Node) types.GroupParticipant {
	pcpType := childAG.OptionalString("type")
	participant := types.GroupParticipant{
		IsAdmin:      pcpType == "admin" || pcpType == "superadmin",
		IsSuperAdmin: pcpType == "superadmin",
		JID:          childAG.JID("jid"),
		DisplayName:  childAG.OptionalString("display_name"),
		Username:     childAG.OptionalString("username"),
	}
	if participant.JID.Server == types.HiddenUserServer {
		participant.LID = participant.JID
		participant.PhoneNumber = childAG.OptionalJIDOrEmpty("phone_number")
	} else if participant.JID.Server == types.DefaultUserServer {
		participant.PhoneNumber = participant.JID
		participant.LID = childAG.OptionalJIDOrEmpty("lid")
	}
	if errorCode := childAG.OptionalInt("error"); errorCode != 0 {
		participant.Error = errorCode
		addRequest, ok := child.GetOptionalChildByTag("add_request")
		if ok {
			addAG := addRequest.AttrGetter()
			participant.AddRequest = &types.GroupParticipantAddRequest{
				Code:       addAG.String("code"),
				Expiration: addAG.UnixTime("expiration"),
			}
		}
	}
	return participant
}

func (cli *Client) parseGroupNode(groupNode *waBinary.Node) (*types.GroupInfo, error) {
	var group types.GroupInfo
	ag := groupNode.AttrGetter()

	group.JID = types.NewJID(ag.String("id"), types.GroupServer)
	group.OwnerJID = ag.OptionalJIDOrEmpty("creator")
	group.OwnerPN = ag.OptionalJIDOrEmpty("creator_pn")

	group.Name = ag.OptionalString("subject")
	group.NameSetAt = ag.OptionalUnixTime("s_t")
	group.NameSetBy = ag.OptionalJIDOrEmpty("s_o")
	group.NameSetByPN = ag.OptionalJIDOrEmpty("s_o_pn")

	group.GroupCreated = ag.OptionalUnixTime("creation")
	group.CreatorCountryCode = ag.OptionalString("creator_country_code")

	group.AnnounceVersionID = ag.OptionalString("a_v_id")
	group.ParticipantVersionID = ag.OptionalString("p_v_id")
	group.ParticipantCount = ag.OptionalInt("size")
	group.AddressingMode = types.AddressingMode(ag.OptionalString("addressing_mode"))

	for _, child := range groupNode.GetChildren() {
		childAG := child.AttrGetter()
		switch child.Tag {
		case "participant":
			group.Participants = append(group.Participants, parseParticipant(childAG, &child))
		case "description":
			body, bodyOK := child.GetOptionalChildByTag("body")
			if bodyOK {
				topicBytes, _ := body.Content.([]byte)
				group.Topic = string(topicBytes)
				group.TopicID = childAG.String("id")
				group.TopicSetBy = childAG.OptionalJIDOrEmpty("participant")
				group.TopicSetByPN = childAG.OptionalJIDOrEmpty("participant_pn") // TODO confirm field name
				group.TopicSetAt = childAG.UnixTime("t")
			}
		case "announcement":
			group.IsAnnounce = true
		case "locked":
			group.IsLocked = true
		case "ephemeral":
			group.IsEphemeral = true
			group.DisappearingTimer = uint32(childAG.Uint64("expiration"))
		case "member_add_mode":
			modeBytes, _ := child.Content.([]byte)
			group.MemberAddMode = types.GroupMemberAddMode(modeBytes)
		case "limit_sharing_enabled":
			group.LimitSharingEnabled = true
		case "linked_parent":
			group.LinkedParentJID = childAG.JID("jid")
		case "default_sub_group":
			group.IsDefaultSubGroup = true
		case "parent":
			group.IsParent = true
			group.DefaultMembershipApprovalMode = childAG.OptionalString("default_membership_approval_mode")
		case "incognito":
			group.IsIncognito = true
		case "membership_approval_mode":
			groupJoin := child.GetChildByTag("group_join")
			group.IsJoinApprovalRequired = groupJoin.AttrGetter().OptionalString("state") != "off"
		case "allow_admin_reports":
			group.AllowAdminReports = true
		case "suspended":
			group.Suspended = true
		default:
			cli.Log.Debugf("Unknown element in group node %s: %s", group.JID.String(), &child)
		}
		if !childAG.OK() {
			cli.Log.Warnf("Possibly failed to parse %s element in group node: %+v", child.Tag, childAG.Errors)
		}
	}

	return &group, ag.Error()
}

func parseGroupLinkTargetNode(groupNode *waBinary.Node) (types.GroupLinkTarget, error) {
	ag := groupNode.AttrGetter()
	jidKey := ag.OptionalJIDOrEmpty("jid")
	if jidKey.IsEmpty() {
		jidKey = types.NewJID(ag.String("id"), types.GroupServer)
	}
	return types.GroupLinkTarget{
		JID: jidKey,
		GroupName: types.GroupName{
			Name:      ag.OptionalString("subject"),
			NameSetAt: ag.OptionalUnixTime("s_t"),
		},
		GroupIsDefaultSub: types.GroupIsDefaultSub{
			IsDefaultSubGroup: groupNode.GetChildByTag("default_sub_group").Tag == "default_sub_group",
		},
	}, ag.Error()
}

func parseParticipantList(node *waBinary.Node) (participants []types.JID, lidPairs []store.LIDMapping, usernames []store.ContactUsernameEntry) {
	children := node.GetChildren()
	participants = make([]types.JID, 0, len(children))
	for _, child := range children {
		jid, ok := child.Attrs["jid"].(types.JID)
		if child.Tag != "participant" || !ok {
			continue
		}
		participants = append(participants, jid)
		participant := parseParticipant(child.AttrGetter(), &child)
		usernames = append(usernames, groupParticipantUsernames([]types.GroupParticipant{participant})...)
		if jid.Server == types.HiddenUserServer {
			phoneNumber, ok := child.Attrs["phone_number"].(types.JID)
			if ok && !phoneNumber.IsEmpty() {
				lidPairs = append(lidPairs, store.LIDMapping{
					LID: jid,
					PN:  phoneNumber,
				})
			}
		} else if jid.Server == types.DefaultUserServer {
			lid, ok := child.Attrs["lid"].(types.JID)
			if ok && !lid.IsEmpty() {
				lidPairs = append(lidPairs, store.LIDMapping{
					LID: lid,
					PN:  jid,
				})
			}
		}
	}
	return
}

func (cli *Client) parseGroupCreate(parentNode, node *waBinary.Node) (*events.JoinedGroup, []store.LIDMapping, []store.RedactedPhoneEntry, error) {
	groupNode, ok := node.GetOptionalChildByTag("group")
	if !ok {
		return nil, nil, nil, fmt.Errorf("group create notification didn't contain group info")
	}
	var evt events.JoinedGroup
	pag := parentNode.AttrGetter()
	ag := node.AttrGetter()
	evt.Reason = ag.OptionalString("reason")
	evt.CreateKey = ag.OptionalString("key")
	evt.Type = ag.OptionalString("type")
	evt.Sender = pag.OptionalJID("participant")
	evt.SenderPN = pag.OptionalJID("participant_pn")
	evt.Notify = pag.OptionalString("notify")
	info, err := cli.parseGroupNode(&groupNode)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to parse group info in create notification: %w", err)
	}
	if info.AddressingMode == "" {
		info.AddressingMode = types.AddressingMode(pag.OptionalString("addressing_mode"))
	}
	evt.GroupInfo = *info
	lidPairs, redactedPhones := cli.cacheGroupInfo(info, true)
	return &evt, lidPairs, redactedPhones, nil
}

func (cli *Client) parseGroupChangeWithUsernames(node *waBinary.Node) (*events.GroupInfo, []store.LIDMapping, []store.ContactUsernameEntry, error) {
	var evt events.GroupInfo
	ag := node.AttrGetter()
	evt.JID = ag.JID("from")
	evt.Notify = ag.OptionalString("notify")
	evt.Sender = ag.OptionalJID("participant")
	evt.SenderPN = ag.OptionalJID("participant_pn")
	evt.Timestamp = ag.UnixTime("t")
	if !ag.OK() {
		return nil, nil, nil, fmt.Errorf("group change doesn't contain required attributes: %w", ag.Error())
	}

	var lidPairs []store.LIDMapping
	var usernames []store.ContactUsernameEntry
	for _, child := range node.GetChildren() {
		cag := child.AttrGetter()
		if child.Tag == "add" || child.Tag == "remove" || child.Tag == "promote" || child.Tag == "demote" || child.Tag == "modify" {
			evt.PrevParticipantVersionID = cag.OptionalString("prev_v_id")
			evt.ParticipantVersionID = cag.OptionalString("v_id")
		}
		switch child.Tag {
		case "add":
			evt.JoinReason = cag.OptionalString("reason")
			participants, pairs, names := parseParticipantList(&child)
			evt.Join = participants
			lidPairs = append(lidPairs, pairs...)
			usernames = append(usernames, names...)
		case "remove":
			participants, pairs, names := parseParticipantList(&child)
			evt.Leave = participants
			lidPairs = append(lidPairs, pairs...)
			usernames = append(usernames, names...)
		case "promote":
			participants, pairs, names := parseParticipantList(&child)
			evt.Promote = participants
			lidPairs = append(lidPairs, pairs...)
			usernames = append(usernames, names...)
		case "demote":
			participants, pairs, names := parseParticipantList(&child)
			evt.Demote = participants
			lidPairs = append(lidPairs, pairs...)
			usernames = append(usernames, names...)
		case "modify":
			participants, pairs, names := parseParticipantList(&child)
			evt.Modify = participants
			lidPairs = append(lidPairs, pairs...)
			usernames = append(usernames, names...)
		case "locked":
			evt.Locked = &types.GroupLocked{IsLocked: true}
		case "unlocked":
			evt.Locked = &types.GroupLocked{IsLocked: false}
		case "delete":
			evt.Delete = &types.GroupDelete{Deleted: true, DeleteReason: cag.OptionalString("reason")}
		case "subject":
			evt.Name = &types.GroupName{
				Name:        cag.String("subject"),
				NameSetAt:   cag.UnixTime("s_t"),
				NameSetBy:   cag.OptionalJIDOrEmpty("s_o"),
				NameSetByPN: cag.OptionalJIDOrEmpty("s_o_pn"),
			}
		case "description":
			var topicStr string
			_, isDelete := child.GetOptionalChildByTag("delete")
			if !isDelete {
				topicChild := child.GetChildByTag("body")
				topicBytes, ok := topicChild.Content.([]byte)
				if !ok {
					return nil, nil, nil, fmt.Errorf("group change description has unexpected body: %s", &topicChild)
				}
				topicStr = string(topicBytes)
			}
			var setBy types.JID
			if evt.Sender != nil {
				setBy = *evt.Sender
			}
			evt.Topic = &types.GroupTopic{
				Topic:        topicStr,
				TopicID:      cag.String("id"),
				TopicSetAt:   evt.Timestamp,
				TopicSetBy:   setBy,
				TopicDeleted: isDelete,
			}
		case "announcement":
			evt.Announce = &types.GroupAnnounce{
				IsAnnounce:        true,
				AnnounceVersionID: cag.String("v_id"),
			}
		case "not_announcement":
			evt.Announce = &types.GroupAnnounce{
				IsAnnounce:        false,
				AnnounceVersionID: cag.String("v_id"),
			}
		case "invite":
			link := InviteLinkPrefix + cag.String("code")
			evt.NewInviteLink = &link
		case "ephemeral":
			timer := uint32(cag.Uint64("expiration"))
			evt.Ephemeral = &types.GroupEphemeral{
				IsEphemeral:       true,
				DisappearingTimer: timer,
			}
		case "not_ephemeral":
			evt.Ephemeral = &types.GroupEphemeral{IsEphemeral: false}
		case "link":
			evt.Link = &types.GroupLinkChange{
				Type: types.GroupLinkChangeType(cag.String("link_type")),
			}
			groupNode, ok := child.GetOptionalChildByTag("group")
			if !ok {
				return nil, nil, nil, &ElementMissingError{Tag: "group", In: "group link"}
			}
			var err error
			evt.Link.Group, err = parseGroupLinkTargetNode(&groupNode)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("failed to parse group link node in group change: %w", err)
			}
		case "unlink":
			evt.Unlink = &types.GroupLinkChange{
				Type:         types.GroupLinkChangeType(cag.String("unlink_type")),
				UnlinkReason: types.GroupUnlinkReason(cag.String("unlink_reason")),
			}
			groupNode, ok := child.GetOptionalChildByTag("group")
			if !ok {
				return nil, nil, nil, &ElementMissingError{Tag: "group", In: "group unlink"}
			}
			var err error
			evt.Unlink.Group, err = parseGroupLinkTargetNode(&groupNode)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("failed to parse group unlink node in group change: %w", err)
			}
		case "membership_approval_mode":
			groupJoin := child.GetChildByTag("group_join")
			evt.MembershipApprovalMode = &types.GroupMembershipApprovalMode{
				IsJoinApprovalRequired: groupJoin.AttrGetter().OptionalString("state") != "off",
			}
		case "allow_admin_reports":
			evt.AllowAdminReports = &types.GroupAllowAdminReports{AllowAdminReports: true}
		case "not_allow_admin_reports":
			evt.AllowAdminReports = &types.GroupAllowAdminReports{AllowAdminReports: false}
		case "reports":
			evt.AdminReportReceived = true
		case "suspended":
			evt.Suspended = true
		case "unsuspended":
			evt.Unsuspended = true
		default:
			evt.UnknownChanges = append(evt.UnknownChanges, &child)
		}
		if !cag.OK() {
			return nil, nil, nil, fmt.Errorf("group change %s element doesn't contain required attributes: %w", child.Tag, cag.Error())
		}
	}
	return &evt, lidPairs, usernames, nil
}

func (cli *Client) parseGroupChange(node *waBinary.Node) (*events.GroupInfo, []store.LIDMapping, error) {
	event, lidPairs, _, err := cli.parseGroupChangeWithUsernames(node)
	return event, lidPairs, err
}

func (cli *Client) updateGroupParticipantCache(evt *events.GroupInfo) {
	// TODO can the addressing mode change here?
	if len(evt.Join) == 0 && len(evt.Leave) == 0 && len(evt.Promote) == 0 && len(evt.Demote) == 0 && len(evt.Modify) == 0 && evt.Announce == nil {
		return
	}
	cli.groupCacheLock.Lock()
	defer cli.groupCacheLock.Unlock()
	cached, ok := cli.groupCache[evt.JID]
	if !ok {
		return
	}
	if evt.Announce != nil {
		cached.ReadOnly = evt.Announce.IsAnnounce
	}
	for _, jid := range evt.Join {
		if !slices.Contains(cached.Members, jid) {
			cached.Members = append(cached.Members, jid)
		}
	}
	for _, jid := range evt.Leave {
		cached.Members = exslices.FastDeleteItem(cached.Members, jid)
		cached.Admins = exslices.FastDeleteItem(cached.Admins, jid)
	}
	for _, jid := range evt.Promote {
		if !slices.Contains(cached.Admins, jid) {
			cached.Admins = append(cached.Admins, jid)
		}
	}
	for _, jid := range evt.Demote {
		cached.Admins = exslices.FastDeleteItem(cached.Admins, jid)
	}
	if len(evt.Modify) == 1 && evt.Sender != nil && !evt.Sender.IsEmpty() {
		oldJID := evt.Sender.ToNonAD()
		newJID := evt.Modify[0].ToNonAD()
		wasAdmin := slices.Contains(cached.Admins, oldJID)
		cached.Members = exslices.FastDeleteItem(cached.Members, oldJID)
		cached.Admins = exslices.FastDeleteItem(cached.Admins, oldJID)
		if !newJID.IsEmpty() && !slices.Contains(cached.Members, newJID) {
			cached.Members = append(cached.Members, newJID)
		}
		if wasAdmin && !newJID.IsEmpty() && !slices.Contains(cached.Admins, newJID) {
			cached.Admins = append(cached.Admins, newJID)
		}
	}
}

func (cli *Client) parseGroupNotificationWithUsernames(node *waBinary.Node) (any, []store.LIDMapping, []store.RedactedPhoneEntry, []store.ContactUsernameEntry, error) {
	children := node.GetChildren()
	if len(children) == 1 && children[0].Tag == "create" {
		event, lidPairs, redactedPhones, err := cli.parseGroupCreate(node, &children[0])
		if err != nil {
			return nil, nil, nil, nil, err
		}
		return event, lidPairs, redactedPhones, groupContactUsernames(&event.GroupInfo), nil
	} else {
		groupChange, lidPairs, usernames, err := cli.parseGroupChangeWithUsernames(node)
		if err != nil {
			return nil, nil, nil, nil, err
		}
		cli.updateGroupParticipantCache(groupChange)
		return groupChange, lidPairs, nil, usernames, nil
	}
}

func (cli *Client) parseGroupNotification(node *waBinary.Node) (any, []store.LIDMapping, []store.RedactedPhoneEntry, error) {
	event, lidPairs, redactedPhones, _, err := cli.parseGroupNotificationWithUsernames(node)
	return event, lidPairs, redactedPhones, err
}

// SetGroupJoinApprovalMode sets the group join approval mode to 'on' or 'off'.
func (cli *Client) SetGroupJoinApprovalMode(ctx context.Context, jid types.JID, mode bool) error {
	modeStr := "off"
	if mode {
		modeStr = "on"
	}

	content := waBinary.Node{
		Tag: "membership_approval_mode",
		Content: []waBinary.Node{
			{
				Tag:   "group_join",
				Attrs: waBinary.Attrs{"state": modeStr},
			},
		},
	}

	_, err := cli.sendGroupIQ(ctx, iqSet, jid, content)
	return err
}

// SetGroupMemberAddMode sets the group member add mode to 'admin_add' or 'all_member_add'.
func (cli *Client) SetGroupMemberAddMode(ctx context.Context, jid types.JID, mode types.GroupMemberAddMode) error {
	if mode != types.GroupMemberAddModeAdmin && mode != types.GroupMemberAddModeAllMember {
		return errors.New("invalid mode, must be 'admin_add' or 'all_member_add'")
	}

	content := waBinary.Node{
		Tag:     "member_add_mode",
		Content: []byte(mode),
	}

	_, err := cli.sendGroupIQ(ctx, iqSet, jid, content)
	return err
}

// Deprecated: duplicate of SetGroupTopic
func (cli *Client) SetGroupDescription(ctx context.Context, jid types.JID, description string) error {
	return cli.SetGroupTopic(ctx, jid, "", "", description)
}

const (
	minGroupMemberTagLen = 2
	maxGroupMemberTagLen = 30
)

func isValidGroupMemberTag(label string) bool {
	if label == "" {
		return true
	}
	if !utf8.ValidString(label) || strings.TrimSpace(label) == "" {
		return false
	}
	utf16Len := 0
	for _, r := range label {
		if unicode.IsControl(r) || strings.ContainsRune("·@#$%/~\\^`", r) {
			return false
		}
		utf16Len += utf16.RuneLen(r)
	}
	return utf16Len >= minGroupMemberTagLen && utf16Len <= maxGroupMemberTagLen
}

// SetGroupMemberTag sets the current user's member tag in a group, or clears it when label is empty.
func (cli *Client) SetGroupMemberTag(ctx context.Context, jid types.JID, label string) (SendResponse, error) {
	if jid.Server != types.GroupServer {
		return SendResponse{}, fmt.Errorf("group member tags can only be set in group chats, got %s", jid)
	}
	if !isValidGroupMemberTag(label) {
		return SendResponse{}, errors.New("invalid group member tag")
	}
	msg := &waE2E.Message{
		ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_GROUP_MEMBER_LABEL_CHANGE.Enum(),
			MemberLabel: &waE2E.MemberLabel{
				Label:          proto.String(label),
				LabelTimestamp: proto.Int64(time.Now().Unix()),
			},
		},
	}
	return cli.SendMessage(ctx, jid, msg)
}

// ClearGroupMemberTag clears the current user's member tag in a group.
func (cli *Client) ClearGroupMemberTag(ctx context.Context, jid types.JID) (SendResponse, error) {
	return cli.SetGroupMemberTag(ctx, jid, "")
}
