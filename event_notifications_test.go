// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func TestHandleMexEventNotifications(t *testing.T) {
	cases := []struct {
		name    string
		opName  string
		payload string
		check   func(t *testing.T, evt any)
	}{
		{
			name:    "invite",
			opName:  "NotificationEventInvite",
			payload: `{"data":{"xwa2_notify_event_on_invite":{"event_id":"e1","event_name":"Kickoff","event_status":"ACTIVE","start_ts_sec":1800000000,"creator_lid":"101@lid"}}}`,
			check: func(t *testing.T, evt any) {
				got, ok := evt.(*events.EventInvite)
				if !ok || got.EventID != "e1" || got.EventName != "Kickoff" || got.CreatorLID.String() != "101@lid" || got.Mex.OpName != "NotificationEventInvite" {
					t.Fatalf("unexpected invite event: %T %+v", evt, evt)
				}
			},
		},
		{
			name:    "update",
			opName:  "NotificationEventUpdate",
			payload: `{"data":{"xwa2_notify_event_on_update":{"event_id":"e1","event_name":"Kickoff v2","event_status":"SUSPENDED","start_ts_sec":"1800000000","creator_lid":"101"}}}`,
			check: func(t *testing.T, evt any) {
				got, ok := evt.(*events.EventUpdate)
				if !ok || got.EventID != "e1" || got.Status != events.SharableEventStatusSuspended || got.CreatorLID.String() != "101@lid" || got.Mex.OpName != "NotificationEventUpdate" {
					t.Fatalf("unexpected update event: %T %+v", evt, evt)
				}
			},
		},
		{
			name:    "rsvp",
			opName:  "NotificationEventRsvp",
			payload: `{"data":{"xwa2_notify_event_on_rsvp":{"event_id":"e1","event_name":"Kickoff","creator_lid":"101@lid","invitee_lid":"202@lid","rsvp_status":"MAYBE"}}}`,
			check: func(t *testing.T, evt any) {
				got, ok := evt.(*events.EventRSVP)
				if !ok || got.EventID != "e1" || got.InviteeLID.String() != "202@lid" || got.RSVPStatus != events.SharableEventRSVPStatusMaybe || got.Mex.OpName != "NotificationEventRsvp" {
					t.Fatalf("unexpected rsvp event: %T %+v", evt, evt)
				}
			},
		},
		{
			name:    "delete",
			opName:  "NotificationEventDelete",
			payload: `{"data":{"xwa2_notify_event_on_delete":{"event_id":"e1","event_name":"Kickoff","creator_lid":"101@lid","delete_reason":"EXPIRED"}}}`,
			check: func(t *testing.T, evt any) {
				got, ok := evt.(*events.EventDelete)
				if !ok || got.EventID != "e1" || got.DeleteReason != events.SharableEventDeleteReasonExpired || got.Mex.OpName != "NotificationEventDelete" {
					t.Fatalf("unexpected delete event: %T %+v", evt, evt)
				}
			},
		},
		{
			name:    "reminder",
			opName:  "NotificationEventReminder",
			payload: `{"data":{"xwa2_notify_event_on_reminder":{"event_id":"e1","event_name":"Kickoff","event_status":"ACTIVE","start_ts_sec":1800000000,"reminder_type":"EVENT_STARTED"}}}`,
			check: func(t *testing.T, evt any) {
				got, ok := evt.(*events.EventReminder)
				if !ok || got.EventID != "e1" || got.ReminderType != events.SharableEventReminderTypeEventStarted || got.StartTime.Unix() != 1800000000 || got.Mex.OpName != "NotificationEventReminder" {
					t.Fatalf("unexpected reminder event: %T %+v", evt, evt)
				}
			},
		},
		{
			name:    "invite_remove",
			opName:  "NotificationEventInviteRemove",
			payload: `{"data":{"xwa2_notify_event_on_invite_remove":{"event_id":"e1","event_name":"Kickoff","removed_lid":"202@lid","actor_lid":"101@lid"}}}`,
			check: func(t *testing.T, evt any) {
				got, ok := evt.(*events.EventInviteRemove)
				if !ok || got.EventID != "e1" || got.RemovedLID.String() != "202@lid" || got.ActorLID.String() != "101@lid" || got.Mex.OpName != "NotificationEventInviteRemove" {
					t.Fatalf("unexpected invite remove event: %T %+v", evt, evt)
				}
			},
		},
		{
			name:    "guest_joined_wa",
			opName:  "NotificationEventGuestJoinedWa",
			payload: `{"data":{"xwa2_notify_event_on_guest_joined_wa":{"event_id":"e1","event_name":"Kickoff","guest_lid":"303@lid","is_user_visible":true,"username":"guest1","pn":"15550000003"}}}`,
			check: func(t *testing.T, evt any) {
				got, ok := evt.(*events.EventGuestJoinedWA)
				if !ok || got.EventID != "e1" || got.GuestLID.String() != "303@lid" || !got.IsUserVisible || got.Username != "guest1" || got.Mex.OpName != "NotificationEventGuestJoinedWa" {
					t.Fatalf("unexpected guest joined event: %T %+v", evt, evt)
				}
			},
		},
		{
			name:    "host_push_name_publish",
			opName:  "NotificationEventHostPushNamePublish",
			payload: `{"data":{"xwa2_notify_event_on_host_push_name_publish":{"host_lid":"101@lid","push_name":"Host","published_ts_usec":"1700000000123456"}}}`,
			check: func(t *testing.T, evt any) {
				got, ok := evt.(*events.EventHostPushNamePublish)
				if !ok || got.HostLID.String() != "101@lid" || got.PushName != "Host" || got.PublishedAtUsec != 1700000000123456 || got.Mex.OpName != "NotificationEventHostPushNamePublish" {
					t.Fatalf("unexpected host push name event: %T %+v", evt, evt)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cli := NewClient(&store.Device{}, waLog.Noop)
			var dispatched []any
			cli.AddEventHandler(func(evt any) { dispatched = append(dispatched, evt) })
			cli.handleMexNotification(context.Background(), &waBinary.Node{
				Tag:   "notification",
				Attrs: waBinary.Attrs{"type": "mex", "t": "1700000000"},
				Content: []waBinary.Node{{
					Tag:     "update",
					Attrs:   waBinary.Attrs{"op_name": tc.opName},
					Content: []byte(tc.payload),
				}},
			})
			if len(dispatched) != 1 {
				t.Fatalf("expected 1 dispatched event, got %d", len(dispatched))
			}
			tc.check(t, dispatched[0])
		})
	}
}

func TestHandleMexEventNotificationsDropMalformedPayloads(t *testing.T) {
	badPayloads := []string{
		`{"data":{"xwa2_notify_event_on_invite":{"event_name":"Missing ID"}}}`,
		`{"data":{"xwa2_notify_event_on_rsvp":{"event_id":"e1","creator_lid":"bad@g.us"}}}`,
		`{"data":{"xwa2_notify_event_on_reminder":{"event_id":"e1","start_ts_sec":"not-a-number"}}}`,
		`{"data":{"xwa2_notify_event_on_host_push_name_publish":{"host_lid":"101@lid","push_name":"","published_ts_usec":10}}}`,
		`not json`,
	}
	for _, body := range badPayloads {
		cli := NewClient(&store.Device{}, waLog.Noop)
		var dispatched int
		cli.AddEventHandler(func(any) { dispatched++ })
		cli.handleMexNotification(context.Background(), &waBinary.Node{
			Tag:   "notification",
			Attrs: waBinary.Attrs{"type": "mex", "t": "1700000000"},
			Content: []waBinary.Node{{
				Tag:     "update",
				Attrs:   waBinary.Attrs{"op_name": "NotificationEventInvite"},
				Content: []byte(body),
			}},
		})
		if dispatched != 0 {
			t.Fatalf("malformed payload %s dispatched %d event(s)", body, dispatched)
		}
	}
}
