// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package types

import "time"

const (
	// TextStatusDurationInfinite is the sentinel duration (-1s) for a permanent text status
	// (WAWebTextStatusUtils.TEXT_STATUS_DURATION_INFINITE).
	TextStatusDurationInfinite = -time.Second

	// Sentinel values reported in TextStatus.LastUpdateTimeRaw (WAWebTextStatusUtils).
	TextStatusCleared       int64 = 0
	TextStatusNotFetched    int64 = -1
	TextStatusNeverHad      int64 = -2
	TextStatusNotAuthorized int64 = -3
)

// TextStatusQuery identifies a user whose text status (About) should be fetched.
type TextStatusQuery struct {
	JID            JID
	LastUpdateTime *int64
}

// TextStatus represents a user's profile text status (About), including optional emoji
// and ephemeral duration (WAWebMexFetchTextStatusListJob).
type TextStatus struct {
	JID               JID
	Text              string
	Emoji             string
	LastUpdateTime    time.Time
	LastUpdateTimeRaw int64
	EphemeralDuration time.Duration
	HasDuration       bool
}

// IsInfinite reports whether the status has the infinite duration sentinel (-1s).
func (ts TextStatus) IsInfinite() bool {
	return ts.HasDuration && ts.EphemeralDuration == TextStatusDurationInfinite
}

// ExpiryTime returns the expiration timestamp when both LastUpdateTimeRaw and
// EphemeralDuration are positive, or the zero time otherwise.
func (ts TextStatus) ExpiryTime() time.Time {
	if ts.LastUpdateTimeRaw <= 0 || !ts.HasDuration || ts.EphemeralDuration <= 0 {
		return time.Time{}
	}
	return ts.LastUpdateTime.Add(ts.EphemeralDuration)
}
