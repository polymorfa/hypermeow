// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package events

import (
	"time"

	"github.com/polymorfa/hypermeow/types"
)

type GroupRequestAction string

const (
	GroupRequestPending GroupRequestAction = "membership_approval_request"
	GroupRequestCreated GroupRequestAction = "created_membership_requests"
	// GroupRequestRevoked covers both cancellations and rejections. The server
	// does not distinguish them in this notification.
	GroupRequestRevoked GroupRequestAction = "revoked_membership_requests"
)

// GroupMembershipRequest reports a pending request or a change to the admin queue.
// Applicants is empty for a notification about the local user's own pending request.
type GroupMembershipRequest struct {
	JID                   types.JID
	Sender                types.JID
	SenderPN              types.JID
	Timestamp             time.Time
	Action                GroupRequestAction
	Method                string
	ParentGroup           types.JID
	SuppressSystemMessage bool
	Applicants            []types.GroupParticipant
}

// GroupsDirty lists groups whose cached metadata was invalidated. Membership
// is fetched again the next time the client needs the group's participant list.
type GroupsDirty struct {
	JIDs []types.JID
}

// SubGroupSuggestionChange reports a new proposal, revocations, or an owner
// number change. ChangedOwner lists the proposals moving from OldOwner to NewOwner.
type SubGroupSuggestionChange struct {
	Community    types.JID
	Timestamp    time.Time
	Created      *types.CommunitySubGroupSuggestion
	Revoked      []RevokedSubGroupSuggestion
	ChangedOwner []types.JID
	OldOwner     types.JID
	NewOwner     types.JID
}

type RevokedSubGroupSuggestion struct {
	JID     types.JID
	Creator types.JID
	Reason  string
}
