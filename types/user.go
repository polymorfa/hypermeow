// Copyright (c) 2022 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package types

import (
	"fmt"
	"time"

	"go.mau.fi/util/exslices"
	"go.mau.fi/util/jsontime"

	"github.com/polymorfa/hypermeow/proto/waVnameCert"
)

// AEAAccountType is the end-to-end encryption mode of a business account, as
// reported in <aea_account_type value="..."/> by business profile and usync
// business queries (WAWebAeaAccountState).
type AEAAccountType string

const (
	AEAAccountTypeUnknown    AEAAccountType = ""            // Not reported by the server.
	AEAAccountTypeNotSet     AEAAccountType = "not_set"     // The server reported no AEA mode.
	AEAAccountTypeE2EE       AEAAccountType = "e2ee"        // Messages are end-to-end encrypted.
	AEAAccountTypeHybridE2EE AEAAccountType = "hybrid_e2ee" // Hybrid: some messages are handled outside end-to-end encryption.
	AEAAccountTypeNonE2EE    AEAAccountType = "non_e2ee"    // Messages are not end-to-end encrypted.
)

// IsAEA reports whether the business uses an account-level encryption mode
// other than plain end-to-end encryption (hybrid_e2ee or non_e2ee), matching
// WhatsApp Web's isAeaAccount check.
func (t AEAAccountType) IsAEA() bool {
	return t == AEAAccountTypeHybridE2EE || t == AEAAccountTypeNonE2EE
}

// VerifiedName contains verified WhatsApp business details.
type VerifiedName struct {
	Certificate *waVnameCert.VerifiedNameCertificate
	Details     *waVnameCert.VerifiedNameCertificate_Details

	VerifiedLevel string // One of the VerifiedLevel* constants, or empty when not reported.
	Version       int
	HostStorage   int
	ActualActors  int
	PrivacyModeTS time.Time

	// Serial is the verified_name serial attribute, or the certificate serial when the attribute is absent.
	Serial string
	// Issuer is the certificate issuer: smb:wa for the Business app or ent:wa for the API.
	Issuer VerifiedNameIssuer
	// PrivacyMode is set only when actual_actors, host_storage and
	// privacy_mode_ts are all present with known values, as in WhatsApp Web.
	PrivacyMode *BusinessPrivacyMode
}

// IsAPI reports whether the certificate was issued to a WhatsApp Business API (Cloud API or on-premises) account.
func (vn *VerifiedName) IsAPI() bool {
	return vn != nil && vn.Issuer == VerifiedNameIssuerAPI
}

// IsBusinessApp reports whether the certificate was issued to a WhatsApp Business app account.
func (vn *VerifiedName) IsBusinessApp() bool {
	return vn != nil && vn.Issuer == VerifiedNameIssuerBusinessApp
}

// Verified name levels reported in the verified_level attribute (WAWebHandleMsgCommon MSG_VERIFIED_LEVEL).
const (
	VerifiedLevelUnknown = "unknown"
	VerifiedLevelLow     = "low"
	VerifiedLevelHigh    = "high"
)

// VerifiedNameIssuer is the issuer field of a verified name certificate (WAWebValidateBusinessCertificate).
type VerifiedNameIssuer string

const (
	VerifiedNameIssuerBusinessApp VerifiedNameIssuer = "smb:wa" // WhatsApp Business app
	VerifiedNameIssuerAPI         VerifiedNameIssuer = "ent:wa" // WhatsApp Business API
)

// BusinessActualActors says who handles a business's messages (WAWebHandleMsgTypes ActualActorsEnumType).
type BusinessActualActors int

const (
	BusinessActualActorsSelf BusinessActualActors = 1 // The business itself.
	BusinessActualActorsBSP  BusinessActualActors = 2 // A business solution provider.
	BusinessActualActorsCAPI BusinessActualActors = 3 // Meta's Cloud API.
)

// BusinessHostStorage says where a business's messages are stored (WAWebHandleMsgTypes HostStorageEnumType).
type BusinessHostStorage int

const (
	BusinessHostStorageOnPremise BusinessHostStorage = 1
	BusinessHostStorageFacebook  BusinessHostStorage = 2
)

// BusinessPrivacyMode is the privacy mode a business reports on its verified
// name or on <biz actual_actors host_storage privacy_mode_ts/> in messages.
type BusinessPrivacyMode struct {
	ActualActors BusinessActualActors
	HostStorage  BusinessHostStorage
	Timestamp    time.Time
}

// UserInfo contains info about a WhatsApp user.
type UserInfo struct {
	VerifiedName *VerifiedName
	// AEAAccountType is set when the usync <business> result includes
	// <profile><aea_account_type value="..."/></profile>.
	AEAAccountType AEAAccountType
	Status         string
	PictureID      string
	Devices        []JID
	LID            JID
	Username       string
}

type BotListInfo struct {
	BotJID    JID
	PersonaID string
}

type BotProfileInfo struct {
	JID                 JID
	Name                string
	Attributes          string
	Description         string
	Category            string
	IsDefault           bool
	Prompts             []string
	PersonaID           string
	Commands            []BotProfileCommand
	CommandsDescription string
}

type BotProfileCommand struct {
	Name        string
	Description string
}

// ProfilePictureInfo contains the ID and URL for a WhatsApp user's profile picture or group's photo.
type ProfilePictureInfo struct {
	URL  string `json:"url"`  // The full URL for the image, can be downloaded with a simple HTTP request.
	ID   string `json:"id"`   // The ID of the image. This is the same as UserInfo.PictureID.
	Type string `json:"type"` // The type of image. Known types include "image" (full res) and "preview" (thumbnail).

	DirectPath string `json:"direct_path"` // The path to the image, probably not very useful

	Hash []byte `json:"hash"` // Some kind of hash (format is unknown)
}

// ContactInfo contains the cached names of a WhatsApp user.
type ContactInfo struct {
	Found bool

	FirstName    string
	FullName     string
	PushName     string
	BusinessName string
	Username     string
	// The username the user had before removing it. Only set for LIDs without a known phone number,
	// until the phone number is learned. This is not a current username: the user can't be found with it.
	DeletedUsername string
	// Only for LID members encountered in groups, the phone number in the form "+1∙∙∙∙∙∙∙∙80"
	RedactedPhone string
}

// LocalChatSettings contains the cached local settings for a chat.
type LocalChatSettings struct {
	Found bool

	MutedUntil time.Time
	Pinned     bool
	Archived   bool
}

// IsOnWhatsAppResponse contains information received in response to checking if a phone number is on WhatsApp.
type IsOnWhatsAppResponse struct {
	Query string // The query string used
	JID   JID    // The canonical user ID
	IsIn  bool   // Whether the phone is registered or not.

	PhoneNumber JID
	Username    string

	VerifiedName *VerifiedName // If the phone is a business, the verified business details.

	AEAAccountType AEAAccountType // Set when the usync business result includes an AEA account type.
}

type UsernameResolution struct {
	LID         JID
	Username    string
	KeyRequired bool
}

// UsernameState is the state of the current user's username.
type UsernameState string

const (
	UsernameStateActive   UsernameState = "ACTIVE"
	UsernameStateReserved UsernameState = "RESERVED"
)

// OwnUsernameInfo contains the username settings of the current user.
type OwnUsernameInfo struct {
	Username string        `json:"username"`
	State    UsernameState `json:"state"`
	PIN      string        `json:"pin"` // The username key that others need to find the user by username.
}

// String returns the username settings without the username key.
func (info OwnUsernameInfo) String() string {
	return fmt.Sprintf("{Username:%s State:%s HasPIN:%t}", info.Username, info.State, info.PIN != "")
}

// GoString is like String, for the %#v format.
func (info OwnUsernameInfo) GoString() string {
	return "types.OwnUsernameInfo" + info.String()
}

// UsernameAvailability is the result of checking whether the current user can claim a username.
type UsernameAvailability struct {
	Available   bool
	Suggestions []string
}

// BusinessMessageLinkTarget contains the info that is found using a business message link (see Client.ResolveBusinessMessageLink)
type BusinessMessageLinkTarget struct {
	JID JID // The JID of the business.

	PushName      string // The notify / push name of the business.
	VerifiedName  string // The verified business name.
	IsSigned      bool   // Some boolean, seems to be true?
	VerifiedLevel string // I guess the level of verification, starting from "unknown".

	Message string // The message that WhatsApp clients will pre-fill in the input box when clicking the link.
}

// ContactQRLinkTarget contains the info that is found using a contact QR link (see Client.ResolveContactQRLink)
type ContactQRLinkTarget struct {
	JID      JID    // The JID of the user.
	Type     string // Might always be "contact".
	PushName string // The notify / push name of the user.
}

// PrivacySetting is an individual setting value in the user's privacy settings.
type PrivacySetting string

// Possible privacy setting values.
const (
	PrivacySettingUndefined        PrivacySetting = ""
	PrivacySettingAll              PrivacySetting = "all"
	PrivacySettingContacts         PrivacySetting = "contacts"
	PrivacySettingContactAllowlist PrivacySetting = "contact_allowlist"
	PrivacySettingContactBlacklist PrivacySetting = "contact_blacklist"
	PrivacySettingMatchLastSeen    PrivacySetting = "match_last_seen"
	PrivacySettingKnown            PrivacySetting = "known"
	PrivacySettingNone             PrivacySetting = "none"
	PrivacySettingOnStandard       PrivacySetting = "on_standard"
	PrivacySettingOff              PrivacySetting = "off"
)

// PrivacySettingType is the type of privacy setting.
type PrivacySettingType string

const (
	PrivacySettingTypeGroupAdd     PrivacySettingType = "groupadd"     // Valid values: PrivacySettingAll, PrivacySettingContacts, PrivacySettingContactBlacklist, PrivacySettingNone
	PrivacySettingTypeLastSeen     PrivacySettingType = "last"         // Valid values: PrivacySettingAll, PrivacySettingContacts, PrivacySettingContactBlacklist, PrivacySettingNone
	PrivacySettingTypeStatus       PrivacySettingType = "status"       // Valid values: PrivacySettingAll, PrivacySettingContacts, PrivacySettingContactBlacklist, PrivacySettingNone
	PrivacySettingTypeProfile      PrivacySettingType = "profile"      // Valid values: PrivacySettingAll, PrivacySettingContacts, PrivacySettingContactBlacklist, PrivacySettingNone
	PrivacySettingTypeReadReceipts PrivacySettingType = "readreceipts" // Valid values: PrivacySettingAll, PrivacySettingNone
	PrivacySettingTypeOnline       PrivacySettingType = "online"       // Valid values: PrivacySettingAll, PrivacySettingMatchLastSeen
	PrivacySettingTypeCallAdd      PrivacySettingType = "calladd"      // Valid values: PrivacySettingAll, PrivacySettingKnown
	PrivacySettingTypeMessages     PrivacySettingType = "messages"     // Valid values: PrivacySettingAll, PrivacySettingContacts
	PrivacySettingTypeDefense      PrivacySettingType = "defense"      // Valid values: PrivacySettingOnStandard, PrivacySettingOff
	PrivacySettingTypeStickers     PrivacySettingType = "stickers"     // Valid values: PrivacySettingContacts, PrivacySettingContactAllowlist, PrivacySettingNone
)

// PrivacySettings contains the user's privacy settings.
type PrivacySettings struct {
	GroupAdd     PrivacySetting // Valid values: PrivacySettingAll, PrivacySettingContacts, PrivacySettingContactBlacklist, PrivacySettingNone
	LastSeen     PrivacySetting // Valid values: PrivacySettingAll, PrivacySettingContacts, PrivacySettingContactBlacklist, PrivacySettingNone
	Status       PrivacySetting // Valid values: PrivacySettingAll, PrivacySettingContacts, PrivacySettingContactBlacklist, PrivacySettingNone
	Profile      PrivacySetting // Valid values: PrivacySettingAll, PrivacySettingContacts, PrivacySettingContactBlacklist, PrivacySettingNone
	ReadReceipts PrivacySetting // Valid values: PrivacySettingAll, PrivacySettingNone
	CallAdd      PrivacySetting // Valid values: PrivacySettingAll, PrivacySettingKnown
	Online       PrivacySetting // Valid values: PrivacySettingAll, PrivacySettingMatchLastSeen
	Messages     PrivacySetting // Valid values: PrivacySettingAll, PrivacySettingContacts
	Defense      PrivacySetting // Valid values: PrivacySettingOnStandard, PrivacySettingOff
	Stickers     PrivacySetting // Valid values: PrivacySettingContacts, PrivacySettingContactAllowlist, PrivacySettingNone
}

// StatusPrivacyType is the type of list in StatusPrivacy.
type StatusPrivacyType string

const (
	// StatusPrivacyTypeContacts means statuses are sent to all contacts.
	StatusPrivacyTypeContacts StatusPrivacyType = "contacts"
	// StatusPrivacyTypeBlacklist means statuses are sent to all contacts, except the ones on the list.
	StatusPrivacyTypeBlacklist StatusPrivacyType = "blacklist"
	// StatusPrivacyTypeWhitelist means statuses are only sent to users on the list.
	StatusPrivacyTypeWhitelist StatusPrivacyType = "whitelist"
)

// StatusPrivacy contains the settings for who to send status messages to by default.
type StatusPrivacy struct {
	Type StatusPrivacyType
	List []JID

	IsDefault bool
}

type SetStatusEmoji struct {
	Content string `json:"content"`
}

type SetStatusInput struct {
	Text     *string          `json:"text"`
	Emoji    *SetStatusEmoji  `json:"emoji,omitempty"`
	Duration jsontime.Seconds `json:"ephemeral_duration_sec"`
}

type BlocklistItem struct {
	LID      JID
	PN       JID
	Username string
	Active   bool
}

// Blocklist contains the user's current list of blocked users.
type Blocklist struct {
	AddressingMode AddressingMode

	DHash string // TODO is this just a timestamp?
	Items []BlocklistItem
}

func (bl *Blocklist) LIDs() []JID {
	return exslices.CastFunc[JID](bl.Items, func(item BlocklistItem) JID {
		return item.LID
	})
}

func (bl *Blocklist) IsBlocked(jid JID) bool {
	for _, item := range bl.Items {
		if item.LID == jid || item.PN == jid {
			return true
		}
	}
	return false
}

// BusinessHoursConfig contains business operating hours of a WhatsApp business.
type BusinessHoursConfig struct {
	DayOfWeek string
	Mode      string
	OpenTime  string
	CloseTime string
}

type BusinessHoursDay struct {
	DayOfWeek string
	Mode      string
	OpenTime  int
	CloseTime int
}

type BusinessHoursUpdate struct {
	TimeZone string
	Days     []BusinessHoursDay
}

type BusinessProfileUpdate struct {
	Address     *string
	Email       *string
	Description *string
	Websites    *[]string
	Hours       *BusinessHoursUpdate
}

// Category contains a WhatsApp business category.
type Category struct {
	ID   string
	Name string
}

// BusinessProfile contains the profile information of a WhatsApp business.
type BusinessProfile struct {
	JID                   JID
	AEAAccountType        AEAAccountType // The business's end-to-end encryption mode, if the server reported one.
	Address               string
	Email                 string
	Description           string
	Websites              []string
	CoverPhotoID          string
	Categories            []Category
	ProfileOptions        map[string]string
	BusinessHoursTimeZone string
	BusinessHours         []BusinessHoursConfig
}
