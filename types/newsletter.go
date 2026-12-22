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
	StatusMeta *NewsletterStatusMetadata `json:"status_metadata,omitempty"`
}

type NewsletterStatusMetadata struct {
	LastStatusServerID string              `json:"last_status_server_id,omitempty"`
	LastStatusSentTime jsontime.UnixString `json:"last_status_sent_time,omitempty"`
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
	Handle            string                      `json:"handle,omitempty"`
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

type NewsletterDirectoryView string

const (
	NewsletterDirectoryViewRecommended NewsletterDirectoryView = "RECOMMENDED"
	NewsletterDirectoryViewNew         NewsletterDirectoryView = "NEW"
	NewsletterDirectoryViewPopular     NewsletterDirectoryView = "POPULAR"
	NewsletterDirectoryViewFeatured    NewsletterDirectoryView = "FEATURED"
	NewsletterDirectoryViewTrending    NewsletterDirectoryView = "TRENDING"
)

type NewsletterDirectoryCategory string

const (
	NewsletterDirectoryCategoryBusiness       NewsletterDirectoryCategory = "BUSINESS"
	NewsletterDirectoryCategoryEntertainment  NewsletterDirectoryCategory = "ENTERTAINMENT"
	NewsletterDirectoryCategoryLifestyle      NewsletterDirectoryCategory = "LIFESTYLE"
	NewsletterDirectoryCategoryNews           NewsletterDirectoryCategory = "NEWS"
	NewsletterDirectoryCategoryOrganizations  NewsletterDirectoryCategory = "ORGANIZATIONS"
	NewsletterDirectoryCategoryPeople         NewsletterDirectoryCategory = "PEOPLE"
	NewsletterDirectoryCategorySports         NewsletterDirectoryCategory = "SPORTS"
	NewsletterDirectoryCategorySpecialEvents  NewsletterDirectoryCategory = "SPECIAL_EVENTS"
	NewsletterDirectoryCategorySpecialEvents2 NewsletterDirectoryCategory = "SPECIAL_EVENTS_2"
	NewsletterDirectoryCategorySpecialEvents3 NewsletterDirectoryCategory = "SPECIAL_EVENTS_3"
	NewsletterDirectoryCategorySpecialEvents4 NewsletterDirectoryCategory = "SPECIAL_EVENTS_4"
	NewsletterDirectoryCategorySpecialEvents5 NewsletterDirectoryCategory = "SPECIAL_EVENTS_5"
)

type NewsletterDirectoryPageInfo struct {
	HasNextPage     bool   `json:"hasNextPage"`
	HasPreviousPage bool   `json:"hasPreviousPage"`
	StartCursor     string `json:"startCursor"`
	EndCursor       string `json:"endCursor"`
}

type NewsletterDirectoryPage struct {
	PageInfo    *NewsletterDirectoryPageInfo `json:"page_info"`
	Newsletters []*NewsletterMetadata        `json:"result"`
}

type NewsletterDirectoryCategoryPreview struct {
	Category      NewsletterDirectoryCategory `json:"category"`
	CategoryTitle string                      `json:"category_title"`
	Newsletters   []*NewsletterMetadata       `json:"newsletters"`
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

	// Disclosure labels parsed from <meta><ai_content/></meta> and <meta><paid_partnership/></meta>.
	HasAIContentLabel       bool
	HasPaidPartnershipLabel bool
}

type NewsletterPollVoter struct {
	JID       JID
	Timestamp time.Time
}

type NewsletterPollOptionVoters struct {
	VoteHash []byte
	Voters   []NewsletterPollVoter
}

type NewsletterReactionSender struct {
	JID                  JID
	ProfilePicDirectPath string
}

type NewsletterReactionSenders struct {
	ReactionCode string
	Senders      []NewsletterReactionSender
}

type NewsletterQuestionType string

const (
	NewsletterQuestionTypeQuestion NewsletterQuestionType = "question"
	NewsletterQuestionTypeReply    NewsletterQuestionType = "reply"
	NewsletterQuestionTypeResponse NewsletterQuestionType = "response"
)

type NewsletterQuestionResponseFilter string

const (
	NewsletterQuestionResponseFilterAll      NewsletterQuestionResponseFilter = ""
	NewsletterQuestionResponseFilterContacts NewsletterQuestionResponseFilter = "contacts"
	NewsletterQuestionResponseFilterReplied  NewsletterQuestionResponseFilter = "replied"
	NewsletterQuestionResponseFilterStarred  NewsletterQuestionResponseFilter = "starred"
)

type NewsletterQuestionResponseState string

const (
	NewsletterQuestionResponseStateHide   NewsletterQuestionResponseState = "HIDE"
	NewsletterQuestionResponseStateUnhide NewsletterQuestionResponseState = "UNHIDE"
	NewsletterQuestionResponseStateStar   NewsletterQuestionResponseState = "STAR"
	NewsletterQuestionResponseStateUnstar NewsletterQuestionResponseState = "UNSTAR"
)

const NewsletterQuestionResponseLikeReaction = "like"

type NewsletterQuestionResponse struct {
	MessageID               MessageID
	QuestionServerID        MessageServerID
	ResponseServerID        string
	Timestamp               time.Time
	IsSender                bool
	SenderLID               JID
	SenderNotifyName        string
	SenderPictureDirectPath string
	Replied                 bool
	Starred                 bool
	ReactionCode            string
	Text                    string
	Message                 *waE2E.Message
}

type NewsletterQuestionResponseSendResult struct {
	ID               MessageID
	ResponseServerID string
	Timestamp        time.Time
}

type NewsletterLabelMessageType string

const (
	NewsletterLabelMessageTypeMessage NewsletterLabelMessageType = "MESSAGE"
	NewsletterLabelMessageTypeStatus  NewsletterLabelMessageType = "STATUS"
)

type NewsletterEnforcementType string

const (
	NewsletterEnforcementTypeSuspend                NewsletterEnforcementType = "SUSPEND"
	NewsletterEnforcementTypeSuspendInform          NewsletterEnforcementType = "SUSPEND_INFORM"
	NewsletterEnforcementTypeGeosuspend             NewsletterEnforcementType = "GEOSUSPEND"
	NewsletterEnforcementTypeGeosuspendInform       NewsletterEnforcementType = "GEOSUSPEND_INFORM"
	NewsletterEnforcementTypeViolatingMessage       NewsletterEnforcementType = "VIOLATING_MSG"
	NewsletterEnforcementTypeProfilePictureDeletion NewsletterEnforcementType = "PROFILE_PICTURE_DELETION"
	NewsletterEnforcementTypeAdminProfile           NewsletterEnforcementType = "ADMIN_PROFILE"
)

type NewsletterAppealState string

const (
	NewsletterAppealStateNotAppealed        NewsletterAppealState = "NOT_APPEALED"
	NewsletterAppealStateNonAppealable      NewsletterAppealState = "NON_APPEALABLE"
	NewsletterAppealStatePending            NewsletterAppealState = "PENDING"
	NewsletterAppealStateSuccess            NewsletterAppealState = "SUCCESS"
	NewsletterAppealStateReject             NewsletterAppealState = "REJECT"
	NewsletterAppealStateContentUnavailable NewsletterAppealState = "CONTENT_UNAVAILABLE"
)

type NewsletterReportStatus string

const (
	NewsletterReportStatusPending            NewsletterReportStatus = "PENDING"
	NewsletterReportStatusSuccess            NewsletterReportStatus = "SUCCESS"
	NewsletterReportStatusFail               NewsletterReportStatus = "FAIL"
	NewsletterReportStatusContentUnavailable NewsletterReportStatus = "CONTENT_UNAVAILABLE"
)

type NewsletterViolatingContentType string

const (
	NewsletterViolatingContentTypeMessage NewsletterViolatingContentType = "MESSAGE"
	NewsletterViolatingContentTypeStatus  NewsletterViolatingContentType = "STATUS"
)

type NewsletterReportContentType string

const (
	NewsletterReportContentTypeChannel  NewsletterReportContentType = "channel"
	NewsletterReportContentTypeMessage  NewsletterReportContentType = "message"
	NewsletterReportContentTypeStatus   NewsletterReportContentType = "status"
	NewsletterReportContentTypeResponse NewsletterReportContentType = "response"
)

type NewsletterAppealReasonOption struct {
	Reason string `json:"reason"`
	// Label is localized display text for the option, not authoritative state.
	Label string `json:"label"`
}

// NewsletterEnforcementPolicyInfo holds localized display copy returned for the
// requested locale. Do not infer enforcement state or appealability from it;
// use the structured state fields on NewsletterEnforcement instead.
type NewsletterEnforcementPolicyInfo struct {
	Overview        string `json:"overview,omitempty"`
	Headline        string `json:"headline,omitempty"`
	Subtitle        string `json:"subtitle,omitempty"`
	Explanation     string `json:"explanation,omitempty"`
	AdminDisclaimer string `json:"admin_disclaimer,omitempty"`
}

type NewsletterEnforcementTargetContent struct {
	ContentType NewsletterViolatingContentType
	ServerID    MessageServerID
}

type NewsletterEnforcementAdminProfile struct {
	ID                string
	Name              string
	PictureID         string
	PictureDirectPath string
}

type NewsletterIPViolationReportData struct {
	ReportFBID    string
	AppealFormURL string
	ReporterEmail string
	ReporterName  string
}

type NewsletterEnforcementExtraData struct {
	IPViolationReportData *NewsletterIPViolationReportData
	TargetContent         *NewsletterEnforcementTargetContent
	AdminProfile          *NewsletterEnforcementAdminProfile
	AppealFormURL         string
	EnforcingEntityName   string
	OriginWorkflow        string
	OriginLegalBasis      string
}

type NewsletterEnforcement struct {
	EnforcementID     string
	EnforcementType   NewsletterEnforcementType
	CreationTime      time.Time
	AppealCreation    time.Time
	AppealState       NewsletterAppealState
	ViolationCategory string
	EnforcementSource string
	AppealReasons     []NewsletterAppealReasonOption
	ExtraData         *NewsletterEnforcementExtraData
	ViolatingContent  *NewsletterEnforcementTargetContent
	CountryCodes      []string
	// PolicyInformation is localized display text only, not state.
	PolicyInformation *NewsletterEnforcementPolicyInfo
}

type NewsletterEnforcements struct {
	Suspensions             []*NewsletterEnforcement
	GeoSuspensions          []*NewsletterEnforcement
	ViolatingMessages       []*NewsletterEnforcement
	ProfilePictureDeletions []*NewsletterEnforcement
	AdminProfiles           []*NewsletterEnforcement
}

type NewsletterEnforcementAppealResult struct {
	CreationTime time.Time
	State        NewsletterAppealState
}

type NewsletterReportContentData struct {
	ContentType      NewsletterReportContentType
	MessageServerID  MessageServerID
	StatusServerID   string
	ResponseServerID MessageServerID
	QuestionServerID MessageServerID
	NotifyName       string
}

type NewsletterReportAppeal struct {
	State        NewsletterAppealState
	Reason       string
	CreationTime time.Time
	ReportID     string
	AppealID     string
}

type NewsletterReport struct {
	ReportID            string
	Status              NewsletterReportStatus
	CreationTime        time.Time
	LastUpdateTime      time.Time
	ChannelName         string
	ChannelJID          JID
	AppealReasonOptions []NewsletterAppealReasonOption
	ContentData         NewsletterReportContentData
	Appeal              *NewsletterReportAppeal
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
