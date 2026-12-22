// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package types

import (
	"time"

	"github.com/polymorfa/hypermeow/proto/waE2E"
)

// NewsletterStatus represents a status entry returned by channel status queries
// (GetNewsletterStatuses and GetNewsletterStatusUpdates).
type NewsletterStatus struct {
	MessageServerID   MessageServerID
	MessageID         MessageID
	Type              string
	MediaType         string
	Edit              EditAttribute
	IsSender          bool
	Timestamp         time.Time
	ViewsCount        int
	ViewsCountPresent bool
	ViewCounts        []NewsletterViewCount
	ReactionCounts    map[string]int
	Message           *waE2E.Message
}

// NewsletterStatusMyReaction represents the current user's reaction to a channel status.
type NewsletterStatusMyReaction struct {
	MessageServerID MessageServerID
	Code            string
	Timestamp       time.Time
}

// NewsletterStatusMyReactions groups the current user's channel status reactions by channel.
type NewsletterStatusMyReactions struct {
	JID       JID
	Reactions []NewsletterStatusMyReaction
}
