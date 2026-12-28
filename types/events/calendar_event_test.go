// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package events

import (
	"encoding/json"
	"testing"
)

func TestEventInviteAndUpdateUnmarshal(t *testing.T) {
	raw := `{
		"event_id": "evt-123",
		"event_name": "Design review",
		"description": "Walk through mocks",
		"event_status": "ACTIVE",
		"created_ts_sec": "1700000000",
		"event_updated_ts_usec": 1700000000123456,
		"start_ts_sec": 1800000000,
		"end_ts_sec": "1800003600",
		"reminder_ts_sec": "1799999100",
		"max_additional_guests": 2,
		"creator_lid": "100000000000001",
		"location": {
			"name": "Studio",
			"address": "1 Main St",
			"web_url": "https://example.com",
			"coordinates": {"latitude": 37.5, "longitude": -122.1}
		},
		"call_link": {
			"token": "tok-1",
			"media_type": "VIDEO",
			"is_waiting_room_enabled": true
		},
		"cover_image": {
			"handle": "h-1",
			"uri": "https://example.com/cover.jpg",
			"is_preset_image": true
		}
	}`

	var invite EventInvite
	if err := json.Unmarshal([]byte(raw), &invite); err != nil {
		t.Fatalf("EventInvite unmarshal failed: %v", err)
	}
	if invite.EventID != "evt-123" || invite.EventName != "Design review" || invite.Status != SharableEventStatusActive {
		t.Fatalf("unexpected invite identity: %+v", invite)
	}
	if invite.CreatedAt.Unix() != 1700000000 || invite.UpdatedAtUsec != 1700000000123456 ||
		invite.StartTime.Unix() != 1800000000 || invite.EndTime.Unix() != 1800003600 || invite.ReminderTime.Unix() != 1799999100 {
		t.Fatalf("unexpected invite timestamps: %+v", invite)
	}
	if invite.CreatorLID.String() != "100000000000001@lid" {
		t.Fatalf("creator LID = %q, want 100000000000001@lid", invite.CreatorLID.String())
	}
	if invite.Location == nil || invite.Location.Coordinates == nil || *invite.Location.Coordinates.Latitude != 37.5 {
		t.Fatalf("unexpected location: %+v", invite.Location)
	}
	if invite.CallLink == nil || invite.CallLink.MediaType != SharableEventCallLinkMediaTypeVideo || !invite.CallLink.IsWaitingRoomEnabled {
		t.Fatalf("unexpected call_link: %+v", invite.CallLink)
	}
	if invite.CoverImage == nil || invite.CoverImage.Handle != "h-1" || !invite.CoverImage.IsPresetImage {
		t.Fatalf("unexpected cover_image: %+v", invite.CoverImage)
	}

	var update EventUpdate
	if err := json.Unmarshal([]byte(raw), &update); err != nil {
		t.Fatalf("EventUpdate unmarshal failed: %v", err)
	}
	if update.EventID != "evt-123" || update.CreatorLID.String() != "100000000000001@lid" {
		t.Fatalf("unexpected update: %+v", update)
	}
}

func TestEventNotificationsAcceptFullAndBareLIDsAndRejectMalformed(t *testing.T) {
	var rsvp EventRSVP
	if err := json.Unmarshal([]byte(`{"event_id":"e1","event_name":"Party","creator_lid":"111@lid","invitee_lid":"222","rsvp_status":"GOING"}`), &rsvp); err != nil {
		t.Fatalf("EventRSVP failed: %v", err)
	}
	if rsvp.CreatorLID.String() != "111@lid" || rsvp.InviteeLID.String() != "222@lid" || rsvp.RSVPStatus != SharableEventRSVPStatusGoing {
		t.Fatalf("unexpected RSVP: %+v", rsvp)
	}

	var del EventDelete
	if err := json.Unmarshal([]byte(`{"event_id":"e1","event_name":"Party","creator_lid":"111@lid","delete_reason":"DELETED_BY_HOST"}`), &del); err != nil {
		t.Fatalf("EventDelete failed: %v", err)
	}
	if del.DeleteReason != SharableEventDeleteReasonDeletedByHost {
		t.Fatalf("unexpected delete reason: %q", del.DeleteReason)
	}

	var rem EventReminder
	if err := json.Unmarshal([]byte(`{"event_id":"e1","event_name":"Party","event_status":"ACTIVE","start_ts_sec":"1800000000","reminder_type":"EVENT_STARTING_SOON"}`), &rem); err != nil {
		t.Fatalf("EventReminder failed: %v", err)
	}
	if rem.StartTime.Unix() != 1800000000 || rem.ReminderType != SharableEventReminderTypeEventStartingSoon {
		t.Fatalf("unexpected reminder: %+v", rem)
	}

	var invRem EventInviteRemove
	if err := json.Unmarshal([]byte(`{"event_id":"e1","event_name":"Party","removed_lid":"222@lid","actor_lid":"111"}`), &invRem); err != nil {
		t.Fatalf("EventInviteRemove failed: %v", err)
	}
	if invRem.RemovedLID.String() != "222@lid" || invRem.ActorLID.String() != "111@lid" {
		t.Fatalf("unexpected invite remove: %+v", invRem)
	}

	var guest EventGuestJoinedWA
	if err := json.Unmarshal([]byte(`{"event_id":"e1","event_name":"Party","guest_lid":"333@lid","is_user_visible":true,"username":"alice","pn":"15551234567"}`), &guest); err != nil {
		t.Fatalf("EventGuestJoinedWA failed: %v", err)
	}
	if !guest.IsUserVisible || guest.GuestLID.String() != "333@lid" || guest.Username != "alice" || guest.PhoneNumber != "15551234567" {
		t.Fatalf("unexpected guest joined: %+v", guest)
	}

	var hostPN EventHostPushNamePublish
	if err := json.Unmarshal([]byte(`{"host_lid":"111@lid","push_name":"  Host Name  ","published_ts_usec":"1700000000999999"}`), &hostPN); err != nil {
		t.Fatalf("EventHostPushNamePublish failed: %v", err)
	}
	if hostPN.HostLID.String() != "111@lid" || hostPN.PushName != "Host Name" || hostPN.PublishedAtUsec != 1700000000999999 {
		t.Fatalf("unexpected host push name: %+v", hostPN)
	}

	// Malformed inputs must fail cleanly.
	badInputs := []struct {
		name string
		dst  any
		body string
	}{
		{"invite missing event_id", new(EventInvite), `{"event_name":"No ID"}`},
		{"invite negative start_ts_sec", new(EventInvite), `{"event_id":"e1","start_ts_sec":-5}`},
		{"invite non-lid creator", new(EventInvite), `{"event_id":"e1","creator_lid":"123@g.us"}`},
		{"invite device lid", new(EventInvite), `{"event_id":"e1","creator_lid":"123:1@lid"}`},
		{"rsvp missing event_id", new(EventRSVP), `{"invitee_lid":"222@lid"}`},
		{"delete missing event_id", new(EventDelete), `{"delete_reason":"EXPIRED"}`},
		{"reminder bad start_ts_sec", new(EventReminder), `{"event_id":"e1","start_ts_sec":"abc"}`},
		{"invite remove missing event_id", new(EventInviteRemove), `{"removed_lid":"222@lid"}`},
		{"guest joined missing event_id", new(EventGuestJoinedWA), `{"guest_lid":"333@lid"}`},
		{"host push name missing push_name", new(EventHostPushNamePublish), `{"host_lid":"111@lid","push_name":"   ","published_ts_usec":1}`},
		{"host push name zero ts", new(EventHostPushNamePublish), `{"host_lid":"111@lid","push_name":"Host","published_ts_usec":0}`},
	}
	for _, tc := range badInputs {
		t.Run(tc.name, func(t *testing.T) {
			if err := json.Unmarshal([]byte(tc.body), tc.dst); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}
