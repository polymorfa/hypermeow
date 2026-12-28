// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package appstate

import (
	"reflect"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waSyncAction"
)

func TestBuildSettingDisableLinkPreviews(t *testing.T) {
	for _, disabled := range []bool{true, false} {
		patch := BuildSettingDisableLinkPreviews(disabled)
		if patch.Type != WAPatchRegular || len(patch.Mutations) != 1 {
			t.Fatalf("disabled=%v: patch = %#v", disabled, patch)
		}
		mut := patch.Mutations[0]
		if mut.Version != 8 || !reflect.DeepEqual(mut.Index, []string{IndexSettingDisableLinkPreviews}) {
			t.Fatalf("disabled=%v: mutation = %#v", disabled, mut)
		}
		act := mut.Value.GetPrivacySettingDisableLinkPreviewsAction()
		if act == nil || act.IsPreviewsDisabled == nil || act.GetIsPreviewsDisabled() != disabled {
			t.Fatalf("disabled=%v: action = %#v", disabled, act)
		}
	}
}

func TestBuildSettingsSync(t *testing.T) {
	input := &waSyncAction.SettingsSyncAction{
		IsEnterToSendEnabled: proto.Bool(true),
	}
	patch, err := BuildSettingsSync(
		waSyncAction.SettingsSyncAction_WEB,
		waSyncAction.SettingsSyncAction_IS_ENTER_TO_SEND_ENABLED,
		"",
		input,
	)
	if err != nil {
		t.Fatal(err)
	}
	// Mutating caller input must not alter built patch.
	input.IsEnterToSendEnabled = proto.Bool(false)

	if patch.Type != WAPatchRegularLow || len(patch.Mutations) != 1 {
		t.Fatalf("patch = %#v", patch)
	}
	mut := patch.Mutations[0]
	wantIndex := []string{IndexSettingsSync, "1", "26", SettingsSyncScopeApp}
	if mut.Version != 1 || !reflect.DeepEqual(mut.Index, wantIndex) {
		t.Fatalf("mutation = %#v, want index %v v1", mut, wantIndex)
	}
	if !mut.Value.GetSettingsSyncAction().GetIsEnterToSendEnabled() {
		t.Fatalf("action value mutated or unset: %#v", mut.Value.GetSettingsSyncAction())
	}

	// Per-chat scope preserves the chat JID in index[3].
	chatPatch, err := BuildSettingsSync(
		waSyncAction.SettingsSyncAction_HYBRID,
		waSyncAction.SettingsSyncAction_CHAT_THEME_ID,
		"15551234567@s.whatsapp.net",
		&waSyncAction.SettingsSyncAction{ChatThemeID: proto.String("theme-1")},
	)
	if err != nil {
		t.Fatal(err)
	}
	wantChatIndex := []string{IndexSettingsSync, "2", "32", "15551234567@s.whatsapp.net"}
	if !reflect.DeepEqual(chatPatch.Mutations[0].Index, wantChatIndex) {
		t.Fatalf("chat index = %v, want %v", chatPatch.Mutations[0].Index, wantChatIndex)
	}
}

func TestBuildSettingsSyncValidation(t *testing.T) {
	// Every known non-unknown SettingKey must resolve to a protobuf field.
	for num := range waSyncAction.SettingsSyncAction_SettingKey_name {
		key := waSyncAction.SettingsSyncAction_SettingKey(num)
		if key == waSyncAction.SettingsSyncAction_SETTING_KEY_UNKNOWN {
			continue
		}
		if settingsSyncFieldDescriptor(key) == nil {
			t.Fatalf("SettingKey %s (%d) has no matching protobuf field", key, num)
		}
	}

	validAction := &waSyncAction.SettingsSyncAction{Language: proto.String("en")}
	for _, tc := range []struct {
		name     string
		platform waSyncAction.SettingsSyncAction_SettingPlatform
		key      waSyncAction.SettingsSyncAction_SettingKey
		action   *waSyncAction.SettingsSyncAction
	}{
		{
			name:     "unknown platform zero",
			platform: waSyncAction.SettingsSyncAction_PLATFORM_UNKNOWN,
			key:      waSyncAction.SettingsSyncAction_LANGUAGE,
			action:   validAction,
		},
		{
			name:     "unrecognized platform",
			platform: waSyncAction.SettingsSyncAction_SettingPlatform(99),
			key:      waSyncAction.SettingsSyncAction_LANGUAGE,
			action:   validAction,
		},
		{
			name:     "unknown key zero",
			platform: waSyncAction.SettingsSyncAction_WEB,
			key:      waSyncAction.SettingsSyncAction_SETTING_KEY_UNKNOWN,
			action:   validAction,
		},
		{
			name:     "unrecognized key",
			platform: waSyncAction.SettingsSyncAction_WEB,
			key:      waSyncAction.SettingsSyncAction_SettingKey(999),
			action:   validAction,
		},
		{
			name:     "nil action",
			platform: waSyncAction.SettingsSyncAction_WEB,
			key:      waSyncAction.SettingsSyncAction_LANGUAGE,
			action:   nil,
		},
		{
			name:     "missing matching field",
			platform: waSyncAction.SettingsSyncAction_WEB,
			key:      waSyncAction.SettingsSyncAction_LANGUAGE,
			action:   &waSyncAction.SettingsSyncAction{FontSize: proto.Int32(14)},
		},
		{
			name:     "extra field set",
			platform: waSyncAction.SettingsSyncAction_WEB,
			key:      waSyncAction.SettingsSyncAction_LANGUAGE,
			action:   &waSyncAction.SettingsSyncAction{Language: proto.String("en"), FontSize: proto.Int32(14)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := BuildSettingsSync(tc.platform, tc.key, "", tc.action); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}
