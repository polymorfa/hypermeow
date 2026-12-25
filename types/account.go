// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package types

import "time"

// NewChatQuotaStatus says how close the account is to its limit of new chats. Other values than the constants are possible.
type NewChatQuotaStatus string

const (
	NewChatQuotaStatusNone          NewChatQuotaStatus = "NONE"
	NewChatQuotaStatusFirstWarning  NewChatQuotaStatus = "FIRST_WARNING"
	NewChatQuotaStatusSecondWarning NewChatQuotaStatus = "SECOND_WARNING"
	NewChatQuotaStatusCapped        NewChatQuotaStatus = "CAPPED"
)

// NewChatQuota is the limit of new individual chats that WhatsApp has given the account, exactly as the server sent it.
//
// It's only informational: the counts and the status don't say whether the server will accept a message.
type NewChatQuota struct {
	// The number of new chats allowed and used in the current cycle. They're nil if the server didn't send them.
	// A total of -1 means that there's no limit.
	Total *int64
	Used  *int64

	CycleStart time.Time
	CycleEnd   time.Time
	// The time when the server made this update. Updates can arrive out of order, so ignore older ones.
	ServerSentAt time.Time

	Status    NewChatQuotaStatus
	OTEStatus string // The state of the one-time extension, for example NOT_ELIGIBLE, ELIGIBLE or EXHAUSTED.
	MVStatus  string // The state of Meta Verified, for example NOT_ELIGIBLE, NOT_ACTIVE or ACTIVE.

	// The subscription that affects the limit, or nil if the server didn't send one.
	Subscription *NewChatQuotaSubscription
}

// NewChatQuotaSubscription is the subscription in a NewChatQuota.
type NewChatQuotaSubscription struct {
	Name   string
	Status string
}

// AccountReachoutTimelock is a temporary restriction that stops the account from starting new chats.
type AccountReachoutTimelock struct {
	IsActive        bool
	EnforcementType string
	EndsAt          time.Time // May be the zero time if the server didn't send it.
}

// AccountDisclosureStageAccepted is the stage of a disclosure that the user has accepted.
const AccountDisclosureStageAccepted = 5

// AccountDisclosure is a policy notice that WhatsApp shows to the user.
type AccountDisclosure struct {
	ID        int64
	Version   int64
	Type      int64
	Stage     int64
	Timestamp time.Time
}
