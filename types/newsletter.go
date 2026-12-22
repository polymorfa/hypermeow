// Copyright (c) 2023 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package types

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/util/jsontime"

	"github.com/polymorfa/hypermeow/proto/waE2E"
)

type NewsletterVerificationState string

func (nvs *NewsletterVerificationState) UnmarshalText(text []byte) error {
	*nvs = NewsletterVerificationState(bytes.ToLower(text))
	return nil
}

const (
	NewsletterVerificationStateVerified   NewsletterVerificationState = "verified"
	NewsletterVerificationStateUnverified NewsletterVerificationState = "unverified"
)

type NewsletterPrivacy string

func (np *NewsletterPrivacy) UnmarshalText(text []byte) error {
	*np = NewsletterPrivacy(bytes.ToLower(text))
	return nil
}

const (
	NewsletterPrivacyPrivate NewsletterPrivacy = "private"
	NewsletterPrivacyPublic  NewsletterPrivacy = "public"
)

type NewsletterReactionsMode string

func (nrm *NewsletterReactionsMode) UnmarshalText(text []byte) error {
	*nrm = NewsletterReactionsMode(bytes.ToLower(text))
	return nil
}

const (
	NewsletterReactionsModeAll       NewsletterReactionsMode = "all"
	NewsletterReactionsModeBasic     NewsletterReactionsMode = "basic"
	NewsletterReactionsModeNone      NewsletterReactionsMode = "none"
	NewsletterReactionsModeBlocklist NewsletterReactionsMode = "blocklist"
)

type NewsletterState string

func (ns *NewsletterState) UnmarshalText(text []byte) error {
	*ns = NewsletterState(bytes.ToLower(text))
	return nil
}

const (
	NewsletterStateActive       NewsletterState = "active"
	NewsletterStateSuspended    NewsletterState = "suspended"
	NewsletterStateGeoSuspended NewsletterState = "geosuspended"
	NewsletterStateDeleted      NewsletterState = "deleted"
	NewsletterStateNonExisting  NewsletterState = "non_existing"
)

type NewsletterMuted struct {
	Muted bool
}

type WrappedNewsletterState struct {
	Type NewsletterState `json:"type"`
}

type NewsletterMuteState string

func (nms *NewsletterMuteState) UnmarshalText(text []byte) error {
	*nms = NewsletterMuteState(bytes.ToLower(text))
	return nil
}

const (
	NewsletterMuteOn  NewsletterMuteState = "on"
	NewsletterMuteOff NewsletterMuteState = "off"
)

type NewsletterRole string

func (nr *NewsletterRole) UnmarshalText(text []byte) error {
	*nr = NewsletterRole(bytes.ToLower(text))
	return nil
}

const (
	NewsletterRoleSubscriber NewsletterRole = "subscriber"
	NewsletterRoleGuest      NewsletterRole = "guest"
	NewsletterRoleAdmin      NewsletterRole = "admin"
	NewsletterRoleOwner      NewsletterRole = "owner"
)

type NewsletterMetadata struct {
	ID         JID                       `json:"id"`
	State      WrappedNewsletterState    `json:"state"`
	ThreadMeta NewsletterThreadMetadata  `json:"thread_metadata"`
	ViewerMeta *NewsletterViewerMetadata `json:"viewer_metadata"`
}

type NewsletterUserSettingType string

const (
	NewsletterUserSettingMuteAdminActivity    NewsletterUserSettingType = "MUTE_ADMIN_ACTIVITY"
	NewsletterUserSettingMuteFollowerActivity NewsletterUserSettingType = "MUTE_FOLLOWER_ACTIVITY"
)

type NewsletterUserSettingValue string

const (
	NewsletterUserSettingOn  NewsletterUserSettingValue = "ON"
	NewsletterUserSettingOff NewsletterUserSettingValue = "OFF"
)

type NewsletterUserSetting struct {
	Type  NewsletterUserSettingType  `json:"type"`
	Value NewsletterUserSettingValue `json:"value"`
}

type NewsletterViewerMetadata struct {
	Mute     NewsletterMuteState     `json:"mute"`
	Role     NewsletterRole          `json:"role"`
	Settings []NewsletterUserSetting `json:"settings,omitempty"`
}

func (nvm *NewsletterViewerMetadata) UnmarshalJSON(data []byte) error {
	type plain NewsletterViewerMetadata
	var decoded plain
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	if decoded.Mute == "" {
		for _, setting := range decoded.Settings {
			if setting.Type != NewsletterUserSettingMuteAdminActivity {
				continue
			}
			switch strings.ToUpper(string(setting.Value)) {
			case string(NewsletterUserSettingOn):
				decoded.Mute = NewsletterMuteOn
			case string(NewsletterUserSettingOff):
				decoded.Mute = NewsletterMuteOff
			}
			break
		}
	}
	*nvm = NewsletterViewerMetadata(decoded)
	return nil
}

type NewsletterPinnedMessage struct {
	ServerID MessageServerID `json:"message_id"`
	Expiry   time.Time       `json:"expiry_ts"`
}

type NewsletterAdminProfile struct {
	ID      string              `json:"id"`
	Name    string              `json:"name"`
	Picture *ProfilePictureInfo `json:"picture,omitempty"`
}

type NewsletterAdminSettings struct {
	AdminProfilesEnabled bool `json:"admin_profiles_enabled"`
}

type NewsletterAdminInfo struct {
	AdminCount           int                     `json:"admin_count"`
	AdminProfile         *NewsletterAdminProfile `json:"admin_profile,omitempty"`
	AdminProfilesEnabled bool                    `json:"admin_profiles_enabled"`
}

type NewsletterCapability string

const (
	NewsletterCapabilityInsights                   NewsletterCapability = "INSIGHTS"
	NewsletterCapabilityPhotoPolls                 NewsletterCapability = "PHOTO_POLLS"
	NewsletterCapabilityQuestions                  NewsletterCapability = "QUESTIONS"
	NewsletterCapabilityInviteAdminsButton         NewsletterCapability = "INVITE_ADMINS_BUTTON"
	NewsletterCapabilityInviteFollowers            NewsletterCapability = "INVITE_FOLLOWERS"
	NewsletterCapabilityAdminNotifications         NewsletterCapability = "ADMIN_NOTIFICATIONS"
	NewsletterCapabilityQuiz                       NewsletterCapability = "QUIZ"
	NewsletterCapabilityShareStickerPacks          NewsletterCapability = "SHARE_STICKER_PACKS"
	NewsletterCapabilityMusic                      NewsletterCapability = "MUSIC"
	NewsletterCapabilityThreadMenu                 NewsletterCapability = "THREAD_MENU"
	NewsletterCapabilityAdminProfile               NewsletterCapability = "ADMIN_PROFILE"
	NewsletterCapabilityChannelStatusProducer      NewsletterCapability = "CHANNEL_STATUS_PRODUCER"
	NewsletterCapabilityPinnedMessages             NewsletterCapability = "PINNED_MESSAGES"
	NewsletterCapabilityChannelStatusMusic         NewsletterCapability = "CHANNEL_STATUS_MUSIC"
	NewsletterCapabilityQuestionsStarring          NewsletterCapability = "QUESTIONS_STARRING"
	NewsletterCapabilityScheduledUpdates           NewsletterCapability = "SCHEDULED_UPDATES"
	NewsletterCapabilityChannelStatusAPI           NewsletterCapability = "CHANNEL_STATUS_API"
	NewsletterCapabilityChannelStatusAdminInsights NewsletterCapability = "CHANNEL_STATUS_ADMIN_INSIGHTS"
	NewsletterCapabilityQuestionResponseLikes      NewsletterCapability = "QUESTION_RESPONSE_LIKES"
	NewsletterCapabilityQuestionsChannelStatus     NewsletterCapability = "QUESTIONS_CHANNEL_STATUS"
)

type NewsletterFollower struct {
	ID           JID
	PhoneNumber  JID
	DisplayName  string
	Username     string
	Role         NewsletterRole
	FollowTime   time.Time
	AdminProfile *NewsletterAdminProfile
}

type NewsletterInsightMetricType string

const (
	NewsletterInsightMetricUniqueVisitors    NewsletterInsightMetricType = "UNIQUE_VISITORS"
	NewsletterInsightMetricNewUniqueVisitors NewsletterInsightMetricType = "NEW_UNIQUE_VISITORS"
	NewsletterInsightMetricFollower          NewsletterInsightMetricType = "FOLLOWER"
	NewsletterInsightMetricNetFollows        NewsletterInsightMetricType = "NET_FOLLOWS"
	NewsletterInsightMetricFollows           NewsletterInsightMetricType = "FOLLOWS"
	NewsletterInsightMetricUnfollows         NewsletterInsightMetricType = "UNFOLLOWS"
)

type NewsletterInsightSurface string

const (
	NewsletterInsightSurfaceChannel       NewsletterInsightSurface = ""
	NewsletterInsightSurfaceAll           NewsletterInsightSurface = "ALL"
	NewsletterInsightSurfaceChannelStatus NewsletterInsightSurface = "CHANNEL_STATUS"
)

type NewsletterInsightGroupBy struct {
	NumberOfDays int  `json:"number_of_days,omitempty"`
	Country      bool `json:"country,omitempty"`
	Role         bool `json:"role,omitempty"`
}

type NewsletterInsightMetricRequest struct {
	ID      int                         `json:"id"`
	Type    NewsletterInsightMetricType `json:"type"`
	GroupBy *NewsletterInsightGroupBy   `json:"group_by,omitempty"`
	Limit   int                         `json:"limit,omitempty"`
	Surface NewsletterInsightSurface    `json:"surface,omitempty"`
}

type NewsletterInsightDataStatus string

const (
	NewsletterInsightStatusOK      NewsletterInsightDataStatus = "OK"
	NewsletterInsightStatusMissing NewsletterInsightDataStatus = "MISSING"
)

type NewsletterInsightValue struct {
	Value     int64
	Country   string
	Role      NewsletterRole
	Timestamp time.Time
}

type NewsletterInsightMetricResult struct {
	ID     int
	Values []NewsletterInsightValue
}

type NewsletterInsights struct {
	NewsletterID   JID
	State          NewsletterState
	LastUpdateTime time.Time
	Status         NewsletterInsightDataStatus
	Metrics        []NewsletterInsightMetricResult
}

func (npm *NewsletterPinnedMessage) UnmarshalJSON(data []byte) error {
	var raw struct {
		MessageID json.RawMessage `json:"message_id"`
		ExpiryTS  json.RawMessage `json:"expiry_ts"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	serverID, err := parsePositiveDecimalJSON(raw.MessageID, "pinned message ID")
	if err != nil {
		return err
	}
	expirySec, err := parsePositiveDecimalJSON(raw.ExpiryTS, "pinned message expiry")
	if err != nil {
		return err
	}
	if int64(int(serverID)) != serverID {
		return fmt.Errorf("pinned message ID %d overflows int", serverID)
	}
	npm.ServerID = int(serverID)
	npm.Expiry = time.Unix(expirySec, 0)
	return nil
}

func parsePositiveDecimalJSON(raw json.RawMessage, field string) (int64, error) {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return 0, fmt.Errorf("missing %s", field)
	}
	if s[0] == '"' {
		if err := json.Unmarshal(raw, &s); err != nil {
			return 0, fmt.Errorf("invalid %s: %w", field, err)
		}
	}
	if s == "" {
		return 0, fmt.Errorf("empty %s", field)
	}
	for _, ch := range s {
		if ch < '0' || ch > '9' {
			return 0, fmt.Errorf("invalid %s %q", field, s)
		}
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("invalid %s %q", field, s)
	}
	return v, nil
}

type NewsletterKeyType string

const (
	NewsletterKeyTypeJID    NewsletterKeyType = "JID"
	NewsletterKeyTypeInvite NewsletterKeyType = "INVITE"
)

type NewsletterReactionSettings struct {
	Value NewsletterReactionsMode `json:"value"`
}

type NewsletterSettings struct {
	ReactionCodes NewsletterReactionSettings `json:"reaction_codes"`
}

type NewsletterThreadMetadata struct {
	CreationTime      jsontime.UnixString         `json:"creation_time"`
	InviteCode        string                      `json:"invite"`
	Name              NewsletterText              `json:"name"`
	Description       NewsletterText              `json:"description"`
	SubscriberCount   int                         `json:"subscribers_count,string"`
	VerificationState NewsletterVerificationState `json:"verification"`
	Picture           *ProfilePictureInfo         `json:"picture"`
	Preview           ProfilePictureInfo          `json:"preview"`
	Settings          NewsletterSettings          `json:"settings"`
	PinnedMessages    []NewsletterPinnedMessage   `json:"pinned_messages,omitempty"`

	//NewsletterMuted `json:"-"`
	//PrivacyType     NewsletterPrivacy       `json:"-"`
	//ReactionsMode   NewsletterReactionsMode `json:"-"`
	//State           NewsletterState         `json:"-"`
}

type NewsletterText struct {
	Text       string                   `json:"text"`
	ID         string                   `json:"id"`
	UpdateTime jsontime.UnixMicroString `json:"update_time"`
}

// NewsletterViewCount preserves the definition reported on a views_count node.
// An empty Type is the legacy definition; "views" is a separate definition.
type NewsletterViewCount struct {
	Type  string
	Count int
}

type NewsletterMessage struct {
	MessageServerID MessageServerID
	MessageID       MessageID
	Type            string
	Timestamp       time.Time
	ViewsCount      int
	ForwardsCount   int
	ReactionCounts  map[string]int
	// Presence distinguishes a reported zero from an absent or malformed count.
	ViewsCountPresent    bool
	ForwardsCountPresent bool
	// ViewCounts retains all reported definitions without choosing an account gate.
	ViewCounts []NewsletterViewCount

	// This is only present when fetching messages, not in live updates
	Message *waE2E.Message
}

type GraphQLErrorExtensions struct {
	ErrorCode   int    `json:"error_code"`
	IsRetryable bool   `json:"is_retryable"`
	Severity    string `json:"severity"`
}

type GraphQLError struct {
	Extensions GraphQLErrorExtensions `json:"extensions"`
	Message    string                 `json:"message"`
	Path       []string               `json:"path"`
}

func (gqle GraphQLError) Error() string {
	return fmt.Sprintf("%d %s (%s)", gqle.Extensions.ErrorCode, gqle.Message, gqle.Extensions.Severity)
}

type GraphQLErrors []GraphQLError

func (gqles GraphQLErrors) Unwrap() []error {
	errs := make([]error, len(gqles))
	for i, gqle := range gqles {
		errs[i] = gqle
	}
	return errs
}

func (gqles GraphQLErrors) Error() string {
	if len(gqles) == 0 {
		return ""
	} else if len(gqles) == 1 {
		return gqles[0].Error()
	} else {
		return fmt.Sprintf("%v (and %d other errors)", gqles[0], len(gqles)-1)
	}
}

type GraphQLResponse struct {
	Data   json.RawMessage `json:"data"`
	Errors GraphQLErrors   `json:"errors"`
}
