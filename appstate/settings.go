// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package appstate

import (
	"fmt"
	"strconv"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/polymorfa/hypermeow/proto/waSyncAction"
)

// SettingsSyncScopeApp is the index scope for app-wide settings_sync mutations.
const SettingsSyncScopeApp = "app"

// BuildSettingDisableLinkPreviews builds an app state patch for enabling or disabling link previews.
func BuildSettingDisableLinkPreviews(disabled bool) PatchInfo {
	return PatchInfo{
		Type: WAPatchRegular,
		Mutations: []MutationInfo{{
			Index:   []string{IndexSettingDisableLinkPreviews},
			Version: 8,
			Value: &waSyncAction.SyncActionValue{
				PrivacySettingDisableLinkPreviewsAction: &waSyncAction.PrivacySettingDisableLinkPreviewsAction{
					IsPreviewsDisabled: proto.Bool(disabled),
				},
			},
		}},
	}
}

func settingsSyncFieldDescriptor(key waSyncAction.SettingsSyncAction_SettingKey) protoreflect.FieldDescriptor {
	if key == waSyncAction.SettingsSyncAction_SETTING_KEY_UNKNOWN {
		return nil
	}
	if _, ok := waSyncAction.SettingsSyncAction_SettingKey_name[int32(key)]; !ok {
		return nil
	}
	return (&waSyncAction.SettingsSyncAction{}).ProtoReflect().Descriptor().Fields().ByNumber(protoreflect.FieldNumber(key))
}

// BuildSettingsSync builds a regular_low v1 settings_sync mutation.
// An empty scope defaults to SettingsSyncScopeApp ("app"); per-chat settings pass the chat JID string.
// action must set only the protobuf field matching key.
func BuildSettingsSync(
	platform waSyncAction.SettingsSyncAction_SettingPlatform,
	key waSyncAction.SettingsSyncAction_SettingKey,
	scope string,
	action *waSyncAction.SettingsSyncAction,
) (PatchInfo, error) {
	if platform == waSyncAction.SettingsSyncAction_PLATFORM_UNKNOWN {
		return PatchInfo{}, fmt.Errorf("settings sync platform is required")
	}
	if _, ok := waSyncAction.SettingsSyncAction_SettingPlatform_name[int32(platform)]; !ok {
		return PatchInfo{}, fmt.Errorf("unknown settings sync platform %d", platform)
	}
	fd := settingsSyncFieldDescriptor(key)
	if fd == nil {
		return PatchInfo{}, fmt.Errorf("unknown settings sync key %d", key)
	}
	if action == nil {
		return PatchInfo{}, fmt.Errorf("settings sync action is required")
	}
	msg := action.ProtoReflect()
	if !msg.Has(fd) {
		return PatchInfo{}, fmt.Errorf("settings sync action does not set field %s for key %s", fd.Name(), key)
	}
	var extra protoreflect.FieldDescriptor
	msg.Range(func(f protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		if f.Number() != fd.Number() {
			extra = f
			return false
		}
		return true
	})
	if extra != nil {
		return PatchInfo{}, fmt.Errorf("settings sync action sets unexpected field %s for key %s", extra.Name(), key)
	}
	if scope == "" {
		scope = SettingsSyncScopeApp
	}
	return PatchInfo{
		Type: WAPatchRegularLow,
		Mutations: []MutationInfo{{
			Index: []string{
				IndexSettingsSync,
				strconv.Itoa(int(platform)),
				strconv.Itoa(int(key)),
				scope,
			},
			Version: 1,
			Value: &waSyncAction.SyncActionValue{
				SettingsSyncAction: proto.Clone(action).(*waSyncAction.SettingsSyncAction),
			},
		}},
	}, nil
}
