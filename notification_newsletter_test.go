// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

func dispatchMexNotificationForTest(t *testing.T, opName, payload string) []any {
	t.Helper()
	cli, _, _ := newTestRemote(t)
	var got []any
	cli.AddEventHandler(func(evt any) {
		got = append(got, evt)
	})
	cli.handleMexNotification(context.Background(), &waBinary.Node{
		Tag: "notification",
		Attrs: waBinary.Attrs{
			"type": "mex",
			"t":    "1700000000",
		},
		Content: []waBinary.Node{{
			Tag:     "update",
			Attrs:   waBinary.Attrs{"op_name": opName},
			Content: []byte(payload),
		}},
	})
	return got
}

func TestHandleMexNewsletterNotifications(t *testing.T) {
	nlJID := types.NewJID("120363000000000001", types.NewsletterServer)
	userLID := types.NewJID("11111", types.HiddenUserServer)
	adminLID := types.NewJID("22222", types.HiddenUserServer)

	t.Run("user_setting_change", func(t *testing.T) {
		evts := dispatchMexNotificationForTest(t, "NotificationNewsletterUserSettingChange",
			`{"data":{"xwa2_notify_newsletter_on_user_setting_change":{"id":"120363000000000001@newsletter","setting":{"type":"MUTE_FOLLOWER_ACTIVITY","value":"ON"}}}}`)
		if len(evts) != 1 {
			t.Fatalf("got %d events, want 1", len(evts))
		}
		evt, ok := evts[0].(*events.NewsletterUserSettingChange)
		if !ok || evt.ID != nlJID || evt.Setting.Type != types.NewsletterUserSettingMuteFollowerActivity || evt.Setting.Value != types.NewsletterUserSettingOn || evt.Mex.OpName != "NotificationNewsletterUserSettingChange" {
			t.Fatalf("unexpected event: %#v", evts[0])
		}
	})

	t.Run("state_change", func(t *testing.T) {
		evts := dispatchMexNotificationForTest(t, "NotificationNewsletterStateChange",
			`{"data":{"xwa2_notify_newsletter_on_state_change":{"id":"120363000000000001@newsletter","is_requestor":true,"state":{"type":"DELETED"}}}}`)
		if len(evts) != 1 {
			t.Fatalf("got %d events, want 1", len(evts))
		}
		evt, ok := evts[0].(*events.NewsletterStateChange)
		if !ok || evt.ID != nlJID || !evt.IsRequestor || evt.State.Type != types.NewsletterStateDeleted {
			t.Fatalf("unexpected event: %#v", evts[0])
		}
	})

	t.Run("metadata_update", func(t *testing.T) {
		evts := dispatchMexNotificationForTest(t, "NotificationNewsletterUpdate",
			`{"data":{"xwa2_notify_newsletter_on_metadata_update":{"id":"120363000000000001@newsletter","thread_metadata":{"name":{"id":"1","text":"Updated","update_time":"1700000000000000"},"settings":{"reaction_codes":{"value":"NONE"}},"pinned_messages":[{"message_id":"10","expiry_ts":"1700086400"}]}}}}`)
		if len(evts) != 1 {
			t.Fatalf("got %d events, want 1", len(evts))
		}
		evt, ok := evts[0].(*events.NewsletterMetadataUpdate)
		if !ok || evt.ID != nlJID || evt.ThreadMeta.Name.Text != "Updated" || evt.ThreadMeta.Settings.ReactionCodes.Value != types.NewsletterReactionsModeNone || len(evt.ThreadMeta.PinnedMessages) != 1 || evt.ThreadMeta.PinnedMessages[0].ServerID != 10 {
			t.Fatalf("unexpected event: %#v", evts[0])
		}
	})

	t.Run("admin_metadata_update", func(t *testing.T) {
		evts := dispatchMexNotificationForTest(t, "NotificationNewsletterAdminMetadataUpdate",
			`{"data":{"xwa2_notify_newsletter_on_admin_metadata_update":{"id":"120363000000000001@newsletter","thread_metadata":{"geo_states":[{"country_code":"DE","state":{"type":"GEOSUSPENDED"}}]},"messages":{"edges":[{"node":{"server_id":"42","message_delivery_update":{"issue":{"code":"NEEDS_REVIEW"}}}}]},"admin_settings":{"admin_profiles_enabled":true}}}}`)
		if len(evts) != 1 {
			t.Fatalf("got %d events, want 1", len(evts))
		}
		evt, ok := evts[0].(*events.NewsletterAdminMetadataUpdate)
		if !ok || evt.ID != nlJID || len(evt.GeoStates) != 1 || evt.GeoStates[0].CountryCode != "DE" || evt.GeoStates[0].State.Type != types.NewsletterStateGeoSuspended {
			t.Fatalf("unexpected geo states: %#v", evts[0])
		}
		if len(evt.MessageUpdates) != 1 || evt.MessageUpdates[0].ServerID != 42 || evt.MessageUpdates[0].Issue.Code != "NEEDS_REVIEW" {
			t.Fatalf("unexpected message updates: %#v", evt.MessageUpdates)
		}
		if evt.AdminSettings == nil || !evt.AdminSettings.AdminProfilesEnabled || evt.AdminProfilePresent {
			t.Fatalf("unexpected admin settings/profile flags: %#v", evt)
		}
	})

	t.Run("admin_profile_update_and_clear", func(t *testing.T) {
		evts := dispatchMexNotificationForTest(t, "NotificationNewsletterAdminProfileUpdate",
			`{"data":{"xwa2_notify_newsletter_on_admin_metadata_update":{"id":"120363000000000001@newsletter","admin_profile":null}}}`)
		if len(evts) != 1 {
			t.Fatalf("got %d events, want 1", len(evts))
		}
		evt, ok := evts[0].(*events.NewsletterAdminMetadataUpdate)
		if !ok || evt.ID != nlJID || !evt.AdminProfilePresent || evt.AdminProfile != nil {
			t.Fatalf("expected cleared admin profile, got %#v", evts[0])
		}
	})

	t.Run("owner_metadata_update", func(t *testing.T) {
		evts := dispatchMexNotificationForTest(t, "NotificationNewsletterOwnerUpdate",
			`{"data":{"xwa2_notify_newsletter_owner_on_metadata_update":{"id":"120363000000000001@newsletter","actor":{"id":"22222@lid"},"thread_metadata":{"name":{"id":"1","text":"Renamed","update_time":"1700000000000000"}}}}}`)
		if len(evts) != 1 {
			t.Fatalf("got %d events, want 1", len(evts))
		}
		evt, ok := evts[0].(*events.NewsletterOwnerMetadataUpdate)
		if !ok || evt.ID != nlJID || evt.Actor == nil || evt.Actor.ID != adminLID || evt.ThreadMeta == nil || evt.ThreadMeta.Name.Text != "Renamed" {
			t.Fatalf("unexpected event: %#v", evts[0])
		}
	})

	t.Run("owner_metadata_update_without_actor", func(t *testing.T) {
		evts := dispatchMexNotificationForTest(t, "NotificationNewsletterOwnerUpdate",
			`{"data":{"xwa2_notify_newsletter_owner_on_metadata_update":{"id":"120363000000000001@newsletter","thread_metadata":{"preview":{"direct_path":""}}}}}`)
		if len(evts) != 1 {
			t.Fatalf("got %d events, want 1", len(evts))
		}
		evt, ok := evts[0].(*events.NewsletterOwnerMetadataUpdate)
		if !ok || evt.Actor != nil || evt.ThreadMeta == nil {
			t.Fatalf("unexpected event: %#v", evts[0])
		}
	})

	t.Run("admin_promote", func(t *testing.T) {
		evts := dispatchMexNotificationForTest(t, "NotificationNewsletterAdminPromote",
			`{"data":{"xwa2_notify_newsletter_admin_promote":{"id":"120363000000000001@newsletter","user":{"id":"11111@lid"},"admin":{"id":"22222@lid"},"user_new_role":"ADMIN"}}}`)
		if len(evts) != 1 {
			t.Fatalf("got %d events, want 1", len(evts))
		}
		evt, ok := evts[0].(*events.NewsletterAdminPromote)
		if !ok || evt.ID != nlJID || evt.User.ID != userLID || evt.Admin == nil || evt.Admin.ID != adminLID || evt.UserNewRole != types.NewsletterRoleAdmin {
			t.Fatalf("unexpected event: %#v", evts[0])
		}
	})

	t.Run("admin_demote", func(t *testing.T) {
		evts := dispatchMexNotificationForTest(t, "NotificationNewsletterAdminDemote",
			`{"data":{"xwa2_notify_newsletter_admin_demote":{"id":"120363000000000001@newsletter","user":{"id":"11111@lid"},"admin":{"id":"22222@lid"},"user_new_role":"SUBSCRIBER"}}}`)
		if len(evts) != 1 {
			t.Fatalf("got %d events, want 1", len(evts))
		}
		evt, ok := evts[0].(*events.NewsletterAdminDemote)
		if !ok || evt.ID != nlJID || evt.User.ID != userLID || evt.UserNewRole != types.NewsletterRoleSubscriber {
			t.Fatalf("unexpected event: %#v", evts[0])
		}
	})

	t.Run("admin_invite_revoke", func(t *testing.T) {
		evts := dispatchMexNotificationForTest(t, "NotificationNewsletterAdminInviteRevoke",
			`{"data":{"xwa2_notify_newsletter_admin_invite_revoke":{"id":"120363000000000001@newsletter","actor":{"id":"22222@lid"},"user":{"id":"11111@lid"}}}}`)
		if len(evts) != 1 {
			t.Fatalf("got %d events, want 1", len(evts))
		}
		evt, ok := evts[0].(*events.NewsletterAdminInviteRevoke)
		if !ok || evt.ID != nlJID || evt.Actor.ID != adminLID || evt.User.ID != userLID {
			t.Fatalf("unexpected event: %#v", evts[0])
		}
	})

	t.Run("admin_profile_replace", func(t *testing.T) {
		evts := dispatchMexNotificationForTest(t, "NotificationNewsletterAdminProfileReplace",
			`{"data":{"xwa2_notify_newsletter_on_admin_profile_replace":{"id":"120363000000000001@newsletter","admin_profile":{"id":"p1","name":"News Desk","picture":{"id":"pic1","direct_path":"/v/pic"}}}}}`)
		if len(evts) != 1 {
			t.Fatalf("got %d events, want 1", len(evts))
		}
		evt, ok := evts[0].(*events.NewsletterAdminProfileReplace)
		if !ok || evt.ID != nlJID || evt.AdminProfile == nil || evt.AdminProfile.ID != "p1" || evt.AdminProfile.Name != "News Desk" {
			t.Fatalf("unexpected event: %#v", evts[0])
		}
	})

	t.Run("block_user", func(t *testing.T) {
		evts := dispatchMexNotificationForTest(t, "NotificationNewsletterBlockUser",
			`{"data":{"xwa2_notify_newsletter_block_user":{"newsletter_id":"120363000000000001@newsletter","server_id":"101","response_server_id":202}}}`)
		if len(evts) != 1 {
			t.Fatalf("got %d events, want 1", len(evts))
		}
		evt, ok := evts[0].(*events.NewsletterBlockUser)
		if !ok || evt.ID != nlJID || evt.ServerID != 101 || evt.ResponseServerID != 202 {
			t.Fatalf("unexpected event: %#v", evts[0])
		}
	})
}

func TestHandleMexNewsletterNotificationsIgnoreMalformedPayloads(t *testing.T) {
	cases := []struct {
		name    string
		opName  string
		payload string
	}{
		{"invalid_json", "NotificationNewsletterStateChange", `{not-json`},
		{"user_setting_missing_setting", "NotificationNewsletterUserSettingChange", `{"data":{"xwa2_notify_newsletter_on_user_setting_change":{"id":"120363000000000001@newsletter"}}}`},
		{"state_change_missing_state", "NotificationNewsletterStateChange", `{"data":{"xwa2_notify_newsletter_on_state_change":{"id":"120363000000000001@newsletter"}}}`},
		{"metadata_update_missing_id", "NotificationNewsletterUpdate", `{"data":{"xwa2_notify_newsletter_on_metadata_update":{"thread_metadata":{}}}}`},
		{"admin_metadata_bad_server_id", "NotificationNewsletterAdminMetadataUpdate", `{"data":{"xwa2_notify_newsletter_on_admin_metadata_update":{"id":"120363000000000001@newsletter","messages":{"edges":[{"node":{"server_id":"0","message_delivery_update":{"issue":{"code":"NONE"}}}}]}}}}`},
		{"owner_update_missing_thread_meta", "NotificationNewsletterOwnerUpdate", `{"data":{"xwa2_notify_newsletter_owner_on_metadata_update":{"id":"120363000000000001@newsletter"}}}`},
		{"admin_promote_missing_role", "NotificationNewsletterAdminPromote", `{"data":{"xwa2_notify_newsletter_admin_promote":{"id":"120363000000000001@newsletter","user":{"id":"111@lid"}}}}`},
		{"admin_demote_missing_user", "NotificationNewsletterAdminDemote", `{"data":{"xwa2_notify_newsletter_admin_demote":{"id":"120363000000000001@newsletter","user_new_role":"SUBSCRIBER"}}}`},
		{"invite_revoke_missing_actor", "NotificationNewsletterAdminInviteRevoke", `{"data":{"xwa2_notify_newsletter_admin_invite_revoke":{"id":"120363000000000001@newsletter","user":{"id":"111@lid"}}}}`},
		{"profile_replace_blank_name", "NotificationNewsletterAdminProfileReplace", `{"data":{"xwa2_notify_newsletter_on_admin_profile_replace":{"id":"120363000000000001@newsletter","admin_profile":{"id":"p1","name":""}}}}`},
		{"block_user_bad_response_id", "NotificationNewsletterBlockUser", `{"data":{"xwa2_notify_newsletter_block_user":{"newsletter_id":"120363000000000001@newsletter","server_id":"101","response_server_id":"bad"}}}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			evts := dispatchMexNotificationForTest(t, tc.opName, tc.payload)
			if len(evts) != 0 {
				t.Fatalf("expected malformed payload %s to be ignored, got %#v", tc.name, evts)
			}
		})
	}
}
