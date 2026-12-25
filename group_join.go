// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"fmt"
	"strings"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
)

// GroupJoinOutcome distinguishes admission from a request awaiting approval.
type GroupJoinOutcome string

const (
	GroupJoined      GroupJoinOutcome = "joined"
	GroupJoinPending GroupJoinOutcome = "pending"
)

type GroupJoinResult struct {
	JID     types.JID
	Outcome GroupJoinOutcome
}

func isGroupJID(jid types.JID) bool {
	return jid.User != "" && !strings.ContainsAny(jid.User, "@.: /\\\t\r\n") && jid == types.NewJID(jid.User, types.GroupServer)
}

// JoinGroupWithLinkResult reports whether the link admitted the user or created a request.
func (cli *Client) JoinGroupWithLinkResult(ctx context.Context, code string) (GroupJoinResult, error) {
	resp, err := cli.sendGroupIQ(ctx, iqSet, types.GroupServerJID, waBinary.Node{
		Tag: "invite",
		Attrs: waBinary.Attrs{
			"code": stripURLPrefix(code, InviteLinkPrefix),
		},
	})
	if errors.Is(err, ErrIQGone) {
		return GroupJoinResult{}, wrapIQError(ErrInviteLinkRevoked, err)
	} else if errors.Is(err, ErrIQNotAcceptable) {
		return GroupJoinResult{}, wrapIQError(ErrInviteLinkInvalid, err)
	} else if err != nil {
		return GroupJoinResult{}, err
	}
	return parseGroupJoin(resp, types.EmptyJID)
}

// JoinGroupWithInviteResult accepts a private invitation and reports the join outcome.
func (cli *Client) JoinGroupWithInviteResult(ctx context.Context, jid, inviter types.JID, code string, expiration int64) (GroupJoinResult, error) {
	if !isGroupJID(jid) {
		return GroupJoinResult{}, fmt.Errorf("invalid invite group JID")
	}
	resp, err := cli.sendGroupIQ(ctx, iqSet, jid, waBinary.Node{
		Tag: "accept",
		Attrs: waBinary.Attrs{
			"code":       code,
			"expiration": expiration,
			"admin":      inviter,
		},
	})
	if err != nil {
		return GroupJoinResult{}, err
	}
	return parseGroupJoin(resp, jid)
}

// JoinSubGroup joins a community subgroup. Set defaultSubGroup for its announcement group.
func (cli *Client) JoinSubGroup(ctx context.Context, community, subgroup types.JID, defaultSubGroup bool) (GroupJoinResult, error) {
	if !isGroupJID(community) || !isGroupJID(subgroup) || community == subgroup {
		return GroupJoinResult{}, fmt.Errorf("invalid community or subgroup JID")
	}
	kind := "sub_group"
	if defaultSubGroup {
		kind = "default_sub_group"
	}
	resp, err := cli.sendGroupIQ(ctx, iqSet, community, waBinary.Node{
		Tag: "join_linked_group", Attrs: waBinary.Attrs{"jid": subgroup, "type": kind},
	})
	if err != nil {
		return GroupJoinResult{}, err
	}
	return parseGroupJoin(resp, subgroup)
}

func parseGroupJoin(resp *waBinary.Node, target types.JID) (GroupJoinResult, error) {
	// Private and linked invites can return an empty result IQ. Link joins
	// must identify the group in either result variant.
	children := resp.GetChildren()
	_, isList := resp.Content.([]waBinary.Node)
	if len(children) == 0 && (resp.Content == nil || isList) && !target.IsEmpty() {
		return GroupJoinResult{JID: target, Outcome: GroupJoined}, nil
	}
	if len(children) != 1 {
		return GroupJoinResult{}, fmt.Errorf("expected a single group join outcome")
	}
	child := children[0]
	if _, failed := child.Attrs["error"]; failed {
		return GroupJoinResult{}, fmt.Errorf("group join returned an error")
	}
	var outcome GroupJoinOutcome
	switch child.Tag {
	case "group":
		outcome = GroupJoined
	case "membership_approval_request":
		outcome = GroupJoinPending
	default:
		return GroupJoinResult{}, fmt.Errorf("unexpected group join response %q", child.Tag)
	}
	if _, present := child.Attrs["jid"]; present || target.IsEmpty() {
		jid, ok := child.Attrs["jid"].(types.JID)
		if !ok || !isGroupJID(jid) || (!target.IsEmpty() && jid != target) {
			return GroupJoinResult{}, fmt.Errorf("invalid group JID in join response")
		}
		target = jid
	}
	return GroupJoinResult{JID: target, Outcome: outcome}, nil
}
