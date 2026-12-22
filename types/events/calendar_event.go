// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package events

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/polymorfa/hypermeow/types"
)

type SharableEventStatus string

const (
	SharableEventStatusActive    SharableEventStatus = "ACTIVE"
	SharableEventStatusCanceled  SharableEventStatus = "CANCELED"
	SharableEventStatusSuspended SharableEventStatus = "SUSPENDED"
)

type SharableEventRSVPStatus string

const (
	SharableEventRSVPStatusGoing      SharableEventRSVPStatus = "GOING"
	SharableEventRSVPStatusMaybe      SharableEventRSVPStatus = "MAYBE"
	SharableEventRSVPStatusNotGoing   SharableEventRSVPStatus = "NOT_GOING"
	SharableEventRSVPStatusNoResponse SharableEventRSVPStatus = "NO_RESPONSE"
)

type SharableEventDeleteReason string

const (
	SharableEventDeleteReasonDeletedByHost SharableEventDeleteReason = "DELETED_BY_HOST"
	SharableEventDeleteReasonExpired       SharableEventDeleteReason = "EXPIRED"
)

type SharableEventReminderType string

const (
	SharableEventReminderTypeEventStarted      SharableEventReminderType = "EVENT_STARTED"
	SharableEventReminderTypeEventStartingSoon SharableEventReminderType = "EVENT_STARTING_SOON"
)

type SharableEventCallLinkMediaType string

const (
	SharableEventCallLinkMediaTypeVideo SharableEventCallLinkMediaType = "VIDEO"
	SharableEventCallLinkMediaTypeAudio SharableEventCallLinkMediaType = "AUDIO"
)

type EventNotificationCoordinates struct {
	Latitude  *float64 `json:"latitude,omitempty"`
	Longitude *float64 `json:"longitude,omitempty"`
}

type EventNotificationLocation struct {
	Name        string                        `json:"name,omitempty"`
	Address     string                        `json:"address,omitempty"`
	WebURL      string                        `json:"web_url,omitempty"`
	Coordinates *EventNotificationCoordinates `json:"coordinates,omitempty"`
}

type EventNotificationCallLink struct {
	Token                string                         `json:"token,omitempty"`
	MediaType            SharableEventCallLinkMediaType `json:"media_type,omitempty"`
	IsWaitingRoomEnabled bool                           `json:"is_waiting_room_enabled,omitzero"`
}

type EventNotificationCoverImage struct {
	Handle        string `json:"handle,omitempty"`
	URI           string `json:"uri,omitempty"`
	IsPresetImage bool   `json:"is_preset_image,omitzero"`
}

// EventNotificationMetadata holds the shared event fields carried by
// NotificationEventInvite and NotificationEventUpdate MEX notifications.
type EventNotificationMetadata struct {
	EventID             string
	EventName           string
	Description         string
	Status              SharableEventStatus
	CreatedAt           time.Time
	UpdatedAtUsec       int64
	StartTime           time.Time
	EndTime             time.Time
	ReminderTime        time.Time
	MaxAdditionalGuests int
	CreatorLID          types.JID
	Location            *EventNotificationLocation
	CallLink            *EventNotificationCallLink
	CoverImage          *EventNotificationCoverImage
}

type wireEventNotificationMetadata struct {
	EventID             string                       `json:"event_id"`
	EventName           string                       `json:"event_name"`
	Description         string                       `json:"description"`
	Status              SharableEventStatus          `json:"event_status"`
	CreatedTsSec        json.RawMessage              `json:"created_ts_sec"`
	UpdatedTsUsec       json.RawMessage              `json:"event_updated_ts_usec"`
	StartTsSec          json.RawMessage              `json:"start_ts_sec"`
	EndTsSec            json.RawMessage              `json:"end_ts_sec"`
	ReminderTsSec       json.RawMessage              `json:"reminder_ts_sec"`
	MaxAdditionalGuests int                          `json:"max_additional_guests"`
	CreatorLID          string                       `json:"creator_lid"`
	Location            *EventNotificationLocation   `json:"location"`
	CallLink            *EventNotificationCallLink   `json:"call_link"`
	CoverImage          *EventNotificationCoverImage `json:"cover_image"`
}

func (m *EventNotificationMetadata) unmarshalWire(data []byte) error {
	var wire wireEventNotificationMetadata
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	if strings.TrimSpace(wire.EventID) == "" {
		return errors.New("event notification missing event_id")
	}
	createdSec, hasCreated, err := parseFlexUint64Field(wire.CreatedTsSec, "created_ts_sec")
	if err != nil {
		return err
	}
	updatedUsec, _, err := parseFlexUint64Field(wire.UpdatedTsUsec, "event_updated_ts_usec")
	if err != nil {
		return err
	}
	startSec, hasStart, err := parseFlexUint64Field(wire.StartTsSec, "start_ts_sec")
	if err != nil {
		return err
	}
	endSec, hasEnd, err := parseFlexUint64Field(wire.EndTsSec, "end_ts_sec")
	if err != nil {
		return err
	}
	reminderSec, hasReminder, err := parseFlexUint64Field(wire.ReminderTsSec, "reminder_ts_sec")
	if err != nil {
		return err
	}
	creatorLID, err := parseEventLID(wire.CreatorLID)
	if err != nil {
		return fmt.Errorf("invalid creator_lid: %w", err)
	}
	*m = EventNotificationMetadata{
		EventID:             wire.EventID,
		EventName:           wire.EventName,
		Description:         wire.Description,
		Status:              wire.Status,
		UpdatedAtUsec:       updatedUsec,
		MaxAdditionalGuests: wire.MaxAdditionalGuests,
		CreatorLID:          creatorLID,
		Location:            wire.Location,
		CallLink:            wire.CallLink,
		CoverImage:          wire.CoverImage,
	}
	if hasCreated && createdSec > 0 {
		m.CreatedAt = time.Unix(createdSec, 0).UTC()
	}
	if hasStart && startSec > 0 {
		m.StartTime = time.Unix(startSec, 0).UTC()
	}
	if hasEnd && endSec > 0 {
		m.EndTime = time.Unix(endSec, 0).UTC()
	}
	if hasReminder && reminderSec > 0 {
		m.ReminderTime = time.Unix(reminderSec, 0).UTC()
	}
	return nil
}

// EventInvite is emitted on NotificationEventInvite (xwa2_notify_event_on_invite).
type EventInvite struct {
	Mex MexNotificationData `json:"-"`
	EventNotificationMetadata
}

func (evt *EventInvite) UnmarshalJSON(data []byte) error {
	return evt.EventNotificationMetadata.unmarshalWire(data)
}

// EventUpdate is emitted on NotificationEventUpdate (xwa2_notify_event_on_update).
type EventUpdate struct {
	Mex MexNotificationData `json:"-"`
	EventNotificationMetadata
}

func (evt *EventUpdate) UnmarshalJSON(data []byte) error {
	return evt.EventNotificationMetadata.unmarshalWire(data)
}

// EventRSVP is emitted on NotificationEventRsvp (xwa2_notify_event_on_rsvp).
type EventRSVP struct {
	Mex        MexNotificationData
	EventID    string
	EventName  string
	CreatorLID types.JID
	InviteeLID types.JID
	RSVPStatus SharableEventRSVPStatus
}

func (evt *EventRSVP) UnmarshalJSON(data []byte) error {
	var wire struct {
		EventID    string                  `json:"event_id"`
		EventName  string                  `json:"event_name"`
		CreatorLID string                  `json:"creator_lid"`
		InviteeLID string                  `json:"invitee_lid"`
		RSVPStatus SharableEventRSVPStatus `json:"rsvp_status"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	if strings.TrimSpace(wire.EventID) == "" {
		return errors.New("event rsvp notification missing event_id")
	}
	creatorLID, err := parseEventLID(wire.CreatorLID)
	if err != nil {
		return fmt.Errorf("invalid creator_lid: %w", err)
	}
	inviteeLID, err := parseEventLID(wire.InviteeLID)
	if err != nil {
		return fmt.Errorf("invalid invitee_lid: %w", err)
	}
	*evt = EventRSVP{
		EventID:    wire.EventID,
		EventName:  wire.EventName,
		CreatorLID: creatorLID,
		InviteeLID: inviteeLID,
		RSVPStatus: wire.RSVPStatus,
	}
	return nil
}

// EventDelete is emitted on NotificationEventDelete (xwa2_notify_event_on_delete).
type EventDelete struct {
	Mex          MexNotificationData
	EventID      string
	EventName    string
	CreatorLID   types.JID
	DeleteReason SharableEventDeleteReason
}

func (evt *EventDelete) UnmarshalJSON(data []byte) error {
	var wire struct {
		EventID      string                    `json:"event_id"`
		EventName    string                    `json:"event_name"`
		CreatorLID   string                    `json:"creator_lid"`
		DeleteReason SharableEventDeleteReason `json:"delete_reason"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	if strings.TrimSpace(wire.EventID) == "" {
		return errors.New("event delete notification missing event_id")
	}
	creatorLID, err := parseEventLID(wire.CreatorLID)
	if err != nil {
		return fmt.Errorf("invalid creator_lid: %w", err)
	}
	*evt = EventDelete{
		EventID:      wire.EventID,
		EventName:    wire.EventName,
		CreatorLID:   creatorLID,
		DeleteReason: wire.DeleteReason,
	}
	return nil
}

// EventReminder is emitted on NotificationEventReminder (xwa2_notify_event_on_reminder).
type EventReminder struct {
	Mex          MexNotificationData
	EventID      string
	EventName    string
	Status       SharableEventStatus
	StartTime    time.Time
	ReminderType SharableEventReminderType
}

func (evt *EventReminder) UnmarshalJSON(data []byte) error {
	var wire struct {
		EventID      string                    `json:"event_id"`
		EventName    string                    `json:"event_name"`
		Status       SharableEventStatus       `json:"event_status"`
		StartTsSec   json.RawMessage           `json:"start_ts_sec"`
		ReminderType SharableEventReminderType `json:"reminder_type"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	if strings.TrimSpace(wire.EventID) == "" {
		return errors.New("event reminder notification missing event_id")
	}
	startSec, hasStart, err := parseFlexUint64Field(wire.StartTsSec, "start_ts_sec")
	if err != nil {
		return err
	}
	*evt = EventReminder{
		EventID:      wire.EventID,
		EventName:    wire.EventName,
		Status:       wire.Status,
		ReminderType: wire.ReminderType,
	}
	if hasStart && startSec > 0 {
		evt.StartTime = time.Unix(startSec, 0).UTC()
	}
	return nil
}

// EventInviteRemove is emitted on NotificationEventInviteRemove (xwa2_notify_event_on_invite_remove).
type EventInviteRemove struct {
	Mex        MexNotificationData
	EventID    string
	EventName  string
	RemovedLID types.JID
	ActorLID   types.JID
}

func (evt *EventInviteRemove) UnmarshalJSON(data []byte) error {
	var wire struct {
		EventID    string `json:"event_id"`
		EventName  string `json:"event_name"`
		RemovedLID string `json:"removed_lid"`
		ActorLID   string `json:"actor_lid"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	if strings.TrimSpace(wire.EventID) == "" {
		return errors.New("event invite remove notification missing event_id")
	}
	removedLID, err := parseEventLID(wire.RemovedLID)
	if err != nil {
		return fmt.Errorf("invalid removed_lid: %w", err)
	}
	actorLID, err := parseEventLID(wire.ActorLID)
	if err != nil {
		return fmt.Errorf("invalid actor_lid: %w", err)
	}
	*evt = EventInviteRemove{
		EventID:    wire.EventID,
		EventName:  wire.EventName,
		RemovedLID: removedLID,
		ActorLID:   actorLID,
	}
	return nil
}

// EventGuestJoinedWA is emitted on NotificationEventGuestJoinedWa (xwa2_notify_event_on_guest_joined_wa).
type EventGuestJoinedWA struct {
	Mex           MexNotificationData
	EventID       string
	EventName     string
	GuestLID      types.JID
	IsUserVisible bool
	Username      string
	PhoneNumber   string
}

func (evt *EventGuestJoinedWA) UnmarshalJSON(data []byte) error {
	var wire struct {
		EventID       string `json:"event_id"`
		EventName     string `json:"event_name"`
		GuestLID      string `json:"guest_lid"`
		IsUserVisible bool   `json:"is_user_visible"`
		Username      string `json:"username"`
		PhoneNumber   string `json:"pn"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	if strings.TrimSpace(wire.EventID) == "" {
		return errors.New("event guest joined WA notification missing event_id")
	}
	guestLID, err := parseEventLID(wire.GuestLID)
	if err != nil {
		return fmt.Errorf("invalid guest_lid: %w", err)
	}
	*evt = EventGuestJoinedWA{
		EventID:       wire.EventID,
		EventName:     wire.EventName,
		GuestLID:      guestLID,
		IsUserVisible: wire.IsUserVisible,
		Username:      wire.Username,
		PhoneNumber:   wire.PhoneNumber,
	}
	return nil
}

// EventHostPushNamePublish is emitted on NotificationEventHostPushNamePublish
// (xwa2_notify_event_on_host_push_name_publish).
type EventHostPushNamePublish struct {
	Mex             MexNotificationData
	HostLID         types.JID
	PushName        string
	PublishedAtUsec int64
}

func (evt *EventHostPushNamePublish) UnmarshalJSON(data []byte) error {
	var wire struct {
		HostLID         string          `json:"host_lid"`
		PushName        string          `json:"push_name"`
		PublishedTsUsec json.RawMessage `json:"published_ts_usec"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	hostLID, err := parseEventLID(wire.HostLID)
	if err != nil {
		return fmt.Errorf("invalid host_lid: %w", err)
	}
	if hostLID.IsEmpty() {
		return errors.New("event host push name notification missing host_lid")
	}
	pushName := strings.TrimSpace(wire.PushName)
	if pushName == "" {
		return errors.New("event host push name notification missing push_name")
	}
	publishedUsec, hasPublished, err := parseFlexUint64Field(wire.PublishedTsUsec, "published_ts_usec")
	if err != nil {
		return err
	}
	if !hasPublished || publishedUsec <= 0 {
		return errors.New("event host push name notification missing positive published_ts_usec")
	}
	*evt = EventHostPushNamePublish{
		HostLID:         hostLID,
		PushName:        pushName,
		PublishedAtUsec: publishedUsec,
	}
	return nil
}

// parseFlexUint64Field decodes a non-negative base-10 integer that may be encoded as
// either a JSON number or a quoted string without passing through float64.
func parseFlexUint64Field(raw json.RawMessage, fieldName string) (int64, bool, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return 0, false, nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return 0, false, fmt.Errorf("invalid %s: %w", fieldName, err)
		}
		trimmed = s
	}
	if trimmed == "" {
		return 0, false, fmt.Errorf("%s cannot be empty string", fieldName)
	}
	for _, r := range trimmed {
		if r < '0' || r > '9' {
			return 0, false, fmt.Errorf("invalid %s value %q", fieldName, trimmed)
		}
	}
	v, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil || v < 0 {
		return 0, false, fmt.Errorf("%s value %q out of range", fieldName, trimmed)
	}
	return v, true, nil
}

// parseEventLID accepts either a full user LID JID ("123@lid") or bare LID user ("123"),
// matching WAWebWidFactory.createUserLidOrThrow(e, "lid").
func parseEventLID(raw string) (types.JID, error) {
	if raw == "" {
		return types.EmptyJID, nil
	}
	if !strings.ContainsRune(raw, '@') {
		if strings.ContainsAny(raw, ":.") {
			return types.EmptyJID, fmt.Errorf("invalid bare LID %q", raw)
		}
		return types.NewJID(raw, types.HiddenUserServer), nil
	}
	parsed, err := types.ParseJID(raw)
	if err != nil {
		return types.EmptyJID, err
	}
	if parsed.User == "" || parsed.Device != 0 {
		return types.EmptyJID, fmt.Errorf("invalid user LID %q", raw)
	}
	switch parsed.Server {
	case types.HiddenUserServer, types.HostedLIDServer:
		return types.NewJID(parsed.User, types.HiddenUserServer), nil
	default:
		return types.EmptyJID, fmt.Errorf("unexpected server %q in LID %q", parsed.Server, raw)
	}
}
