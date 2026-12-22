// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/appstate"
	"github.com/polymorfa/hypermeow/proto/waServerSync"
	"github.com/polymorfa/hypermeow/proto/waSyncAction"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

func TestLocaleSettingAppStateEvent(t *testing.T) {
	cli := &Client{}
	ts := int64(1700000000000)
	got := cli.dispatchAppState(context.Background(), appstate.WAPatchCriticalBlock, appstate.Mutation{
		Operation: waServerSync.SyncdMutation_SET,
		Index:     []string{appstate.IndexSettingLocale},
		Action: &waSyncAction.SyncActionValue{
			Timestamp:     proto.Int64(ts),
			LocaleSetting: &waSyncAction.LocaleSetting{Locale: proto.String("en_US")},
		},
	}, true)
	evt, ok := got.(*events.LocaleSetting)
	if !ok || evt.Action.GetLocale() != "en_US" || evt.Timestamp != time.UnixMilli(ts) || !evt.FromFullSync {
		t.Fatalf("event = %#v", got)
	}

	for _, bad := range []appstate.Mutation{
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexSettingLocale, "extra"},
			Action:    &waSyncAction.SyncActionValue{LocaleSetting: &waSyncAction.LocaleSetting{Locale: proto.String("en_US")}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexSettingLocale},
			Action:    &waSyncAction.SyncActionValue{LocaleSetting: &waSyncAction.LocaleSetting{}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexSettingLocale},
			Action:    &waSyncAction.SyncActionValue{},
		},
		{
			Operation: waServerSync.SyncdMutation_REMOVE,
			Index:     []string{appstate.IndexSettingLocale},
			Action:    &waSyncAction.SyncActionValue{LocaleSetting: &waSyncAction.LocaleSetting{Locale: proto.String("en_US")}},
		},
	} {
		if evt := cli.dispatchAppState(context.Background(), appstate.WAPatchCriticalBlock, bad, false); evt != nil {
			t.Fatalf("malformed/unsupported mutation emitted %#v", evt)
		}
	}
}

func TestTimeFormatAppStateEvent(t *testing.T) {
	cli := &Client{}
	ts := int64(1700000001000)
	got := cli.dispatchAppState(context.Background(), appstate.WAPatchRegularLow, appstate.Mutation{
		Operation: waServerSync.SyncdMutation_SET,
		Index:     []string{appstate.IndexTimeFormat},
		Action: &waSyncAction.SyncActionValue{
			Timestamp:        proto.Int64(ts),
			TimeFormatAction: &waSyncAction.TimeFormatAction{IsTwentyFourHourFormatEnabled: proto.Bool(true)},
		},
	}, false)
	evt, ok := got.(*events.TimeFormat)
	if !ok || !evt.Action.GetIsTwentyFourHourFormatEnabled() || evt.Timestamp != time.UnixMilli(ts) || evt.FromFullSync {
		t.Fatalf("event = %#v", got)
	}

	for _, bad := range []appstate.Mutation{
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexTimeFormat, "extra"},
			Action:    &waSyncAction.SyncActionValue{TimeFormatAction: &waSyncAction.TimeFormatAction{IsTwentyFourHourFormatEnabled: proto.Bool(true)}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexTimeFormat},
			Action:    &waSyncAction.SyncActionValue{TimeFormatAction: &waSyncAction.TimeFormatAction{}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexTimeFormat},
			Action:    &waSyncAction.SyncActionValue{},
		},
		{
			Operation: waServerSync.SyncdMutation_REMOVE,
			Index:     []string{appstate.IndexTimeFormat},
			Action:    &waSyncAction.SyncActionValue{TimeFormatAction: &waSyncAction.TimeFormatAction{IsTwentyFourHourFormatEnabled: proto.Bool(false)}},
		},
	} {
		if evt := cli.dispatchAppState(context.Background(), appstate.WAPatchRegularLow, bad, false); evt != nil {
			t.Fatalf("malformed/unsupported mutation emitted %#v", evt)
		}
	}
}

func TestDisableLinkPreviewsSettingAppStateEvent(t *testing.T) {
	cli := &Client{}
	ts := int64(1700000002000)
	got := cli.dispatchAppState(context.Background(), appstate.WAPatchRegular, appstate.Mutation{
		Operation: waServerSync.SyncdMutation_SET,
		Index:     []string{appstate.IndexSettingDisableLinkPreviews},
		Action: &waSyncAction.SyncActionValue{
			Timestamp: proto.Int64(ts),
			PrivacySettingDisableLinkPreviewsAction: &waSyncAction.PrivacySettingDisableLinkPreviewsAction{
				IsPreviewsDisabled: proto.Bool(true),
			},
		},
	}, false)
	evt, ok := got.(*events.DisableLinkPreviewsSetting)
	if !ok || !evt.Action.GetIsPreviewsDisabled() || evt.Timestamp != time.UnixMilli(ts) || evt.FromFullSync {
		t.Fatalf("event = %#v", got)
	}

	for _, bad := range []appstate.Mutation{
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexSettingDisableLinkPreviews, "extra"},
			Action: &waSyncAction.SyncActionValue{
				PrivacySettingDisableLinkPreviewsAction: &waSyncAction.PrivacySettingDisableLinkPreviewsAction{IsPreviewsDisabled: proto.Bool(true)},
			},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexSettingDisableLinkPreviews},
			Action: &waSyncAction.SyncActionValue{
				PrivacySettingDisableLinkPreviewsAction: &waSyncAction.PrivacySettingDisableLinkPreviewsAction{},
			},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexSettingDisableLinkPreviews},
			Action:    &waSyncAction.SyncActionValue{},
		},
		{
			Operation: waServerSync.SyncdMutation_REMOVE,
			Index:     []string{appstate.IndexSettingDisableLinkPreviews},
			Action: &waSyncAction.SyncActionValue{
				PrivacySettingDisableLinkPreviewsAction: &waSyncAction.PrivacySettingDisableLinkPreviewsAction{IsPreviewsDisabled: proto.Bool(false)},
			},
		},
	} {
		if evt := cli.dispatchAppState(context.Background(), appstate.WAPatchRegular, bad, false); evt != nil {
			t.Fatalf("malformed/unsupported mutation emitted %#v", evt)
		}
	}
}

func TestSettingsSyncAppStateEvent(t *testing.T) {
	cli := &Client{}
	ts := int64(1700000003000)

	// App-scoped setting.
	got := cli.dispatchAppState(context.Background(), appstate.WAPatchRegularLow, appstate.Mutation{
		Operation: waServerSync.SyncdMutation_SET,
		Index:     []string{appstate.IndexSettingsSync, "1", "26", appstate.SettingsSyncScopeApp},
		Action: &waSyncAction.SyncActionValue{
			Timestamp: proto.Int64(ts),
			SettingsSyncAction: &waSyncAction.SettingsSyncAction{
				IsEnterToSendEnabled: proto.Bool(true),
			},
		},
	}, true)
	evt, ok := got.(*events.SettingsSync)
	if !ok {
		t.Fatalf("event = %T, want *events.SettingsSync", got)
	}
	if evt.Platform != waSyncAction.SettingsSyncAction_WEB ||
		evt.Key != waSyncAction.SettingsSyncAction_IS_ENTER_TO_SEND_ENABLED ||
		evt.Scope != appstate.SettingsSyncScopeApp ||
		!evt.ChatJID.IsEmpty() ||
		evt.Timestamp != time.UnixMilli(ts) ||
		!evt.FromFullSync ||
		!evt.Action.GetIsEnterToSendEnabled() {
		t.Fatalf("event = %#v", evt)
	}

	// Per-chat setting parses ChatJID from index[3].
	chatJID := types.NewJID("15551234567", types.DefaultUserServer)
	got = cli.dispatchAppState(context.Background(), appstate.WAPatchRegularLow, appstate.Mutation{
		Operation: waServerSync.SyncdMutation_SET,
		Index:     []string{appstate.IndexSettingsSync, "2", "32", chatJID.String()},
		Action: &waSyncAction.SyncActionValue{
			Timestamp: proto.Int64(ts),
			SettingsSyncAction: &waSyncAction.SettingsSyncAction{
				ChatThemeID: proto.String("theme-blue"),
			},
		},
	}, false)
	chatEvt, ok := got.(*events.SettingsSync)
	if !ok {
		t.Fatalf("event = %T, want *events.SettingsSync", got)
	}
	if chatEvt.Platform != waSyncAction.SettingsSyncAction_HYBRID ||
		chatEvt.Key != waSyncAction.SettingsSyncAction_CHAT_THEME_ID ||
		chatEvt.Scope != chatJID.String() ||
		chatEvt.ChatJID != chatJID ||
		chatEvt.FromFullSync ||
		chatEvt.Action.GetChatThemeID() != "theme-blue" {
		t.Fatalf("chat event = %#v", chatEvt)
	}

	// Malformed or unsupported mutations must not emit an event.
	for _, bad := range []appstate.Mutation{
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexSettingsSync, "1", "26"},
			Action:    &waSyncAction.SyncActionValue{SettingsSyncAction: &waSyncAction.SettingsSyncAction{IsEnterToSendEnabled: proto.Bool(true)}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexSettingsSync, "0", "26", "app"},
			Action:    &waSyncAction.SyncActionValue{SettingsSyncAction: &waSyncAction.SettingsSyncAction{IsEnterToSendEnabled: proto.Bool(true)}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexSettingsSync, "99", "26", "app"},
			Action:    &waSyncAction.SyncActionValue{SettingsSyncAction: &waSyncAction.SettingsSyncAction{IsEnterToSendEnabled: proto.Bool(true)}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexSettingsSync, "+1", "26", "app"},
			Action:    &waSyncAction.SyncActionValue{SettingsSyncAction: &waSyncAction.SettingsSyncAction{IsEnterToSendEnabled: proto.Bool(true)}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexSettingsSync, "1", "0", "app"},
			Action:    &waSyncAction.SyncActionValue{SettingsSyncAction: &waSyncAction.SettingsSyncAction{IsEnterToSendEnabled: proto.Bool(true)}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexSettingsSync, "1", "999", "app"},
			Action:    &waSyncAction.SyncActionValue{SettingsSyncAction: &waSyncAction.SettingsSyncAction{IsEnterToSendEnabled: proto.Bool(true)}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexSettingsSync, "1", "26", ""},
			Action:    &waSyncAction.SyncActionValue{SettingsSyncAction: &waSyncAction.SettingsSyncAction{IsEnterToSendEnabled: proto.Bool(true)}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexSettingsSync, "1", "26", "app"},
			Action:    &waSyncAction.SyncActionValue{SettingsSyncAction: &waSyncAction.SettingsSyncAction{Language: proto.String("en")}},
		},
		{
			Operation: waServerSync.SyncdMutation_SET,
			Index:     []string{appstate.IndexSettingsSync, "1", "26", "app"},
			Action:    &waSyncAction.SyncActionValue{},
		},
		{
			Operation: waServerSync.SyncdMutation_REMOVE,
			Index:     []string{appstate.IndexSettingsSync, "1", "26", "app"},
			Action:    &waSyncAction.SyncActionValue{SettingsSyncAction: &waSyncAction.SettingsSyncAction{IsEnterToSendEnabled: proto.Bool(true)}},
		},
	} {
		if evt := cli.dispatchAppState(context.Background(), appstate.WAPatchRegularLow, bad, false); evt != nil {
			t.Fatalf("malformed/unsupported mutation %v emitted %#v", bad.Index, evt)
		}
	}
}
