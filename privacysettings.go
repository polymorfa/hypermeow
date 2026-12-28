// Copyright (c) 2021 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"strconv"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

// TryFetchPrivacySettings will fetch the user's privacy settings, either from the in-memory cache or from the server.
func (cli *Client) TryFetchPrivacySettings(ctx context.Context, ignoreCache bool) (*types.PrivacySettings, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	} else if val := cli.privacySettingsCache.Load(); val != nil && !ignoreCache {
		return val.(*types.PrivacySettings), nil
	}
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "privacy",
		Type:      iqGet,
		To:        types.ServerJID,
		Content:   []waBinary.Node{{Tag: "privacy"}},
	})
	if err != nil {
		return nil, err
	}
	privacyNode, ok := resp.GetOptionalChildByTag("privacy")
	if !ok {
		return nil, &ElementMissingError{Tag: "privacy", In: "response to privacy settings query"}
	}
	var settings types.PrivacySettings
	cli.parsePrivacySettings(&privacyNode, &settings)
	cli.privacySettingsCache.Store(&settings)
	return &settings, nil
}

// GetPrivacySettings will get the user's privacy settings. If an error occurs while fetching them, the error will be
// logged, but the method will just return an empty struct.
func (cli *Client) GetPrivacySettings(ctx context.Context) (settings types.PrivacySettings) {
	if cli == nil || cli.MessengerConfig != nil {
		return
	}
	settingsPtr, err := cli.TryFetchPrivacySettings(ctx, false)
	if err != nil {
		cli.Log.Errorf("Failed to fetch privacy settings: %v", err)
	} else {
		settings = *settingsPtr
	}
	return
}

// SetPrivacySetting will set the given privacy setting to the given value.
// The privacy settings will be fetched from the server after the change and the new settings will be returned.
// If an error occurs while fetching the new settings, will return an empty struct.
func (cli *Client) SetPrivacySetting(ctx context.Context, name types.PrivacySettingType, value types.PrivacySetting) (settings types.PrivacySettings, err error) {
	settingsPtr, err := cli.TryFetchPrivacySettings(ctx, false)
	if err != nil {
		return settings, err
	}
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "privacy",
		Type:      iqSet,
		To:        types.ServerJID,
		Content: []waBinary.Node{{
			Tag: "privacy",
			Content: []waBinary.Node{{
				Tag: "category",
				Attrs: waBinary.Attrs{
					"name":  string(name),
					"value": string(value),
				},
			}},
		}},
	})
	if err != nil {
		return settings, err
	}
	if _, err = parsePrivacySetResponse(resp); err != nil {
		return settings, err
	}
	settings = *settingsPtr
	applyPrivacySetting(&settings, name, value)
	cli.privacySettingsCache.Store(&settings)
	return
}

// parsePrivacySetResponse returns the category in the response to a privacy change. The server reports a refused change
// as a category with the value "error" inside a successful response.
func parsePrivacySetResponse(resp *waBinary.Node) (category waBinary.Node, err error) {
	category, ok := resp.GetOptionalChildByTag("privacy", "category")
	if ok && category.AttrGetter().OptionalString("value") == "error" {
		return category, parseIQError(&category)
	}
	return category, nil
}

func applyPrivacySetting(settings *types.PrivacySettings, name types.PrivacySettingType, value types.PrivacySetting) {
	switch name {
	case types.PrivacySettingTypeGroupAdd:
		settings.GroupAdd = value
	case types.PrivacySettingTypeLastSeen:
		settings.LastSeen = value
	case types.PrivacySettingTypeStatus:
		settings.Status = value
	case types.PrivacySettingTypeProfile:
		settings.Profile = value
	case types.PrivacySettingTypeReadReceipts:
		settings.ReadReceipts = value
	case types.PrivacySettingTypeOnline:
		settings.Online = value
	case types.PrivacySettingTypeCallAdd:
		settings.CallAdd = value
	case types.PrivacySettingTypeMessages:
		settings.Messages = value
	case types.PrivacySettingTypeDefense:
		settings.Defense = value
	case types.PrivacySettingTypeStickers:
		settings.Stickers = value
	}
}

// SetDefaultDisappearingTimer will set the default disappearing message timer.
func (cli *Client) SetDefaultDisappearingTimer(ctx context.Context, timer time.Duration) (err error) {
	_, err = cli.sendIQ(ctx, infoQuery{
		Namespace: "disappearing_mode",
		Type:      iqSet,
		To:        types.ServerJID,
		Content: []waBinary.Node{{
			Tag: "disappearing_mode",
			Attrs: waBinary.Attrs{
				"duration": strconv.Itoa(int(timer.Seconds())),
			},
		}},
	})
	return
}

func (cli *Client) parsePrivacySettings(privacyNode *waBinary.Node, settings *types.PrivacySettings) *events.PrivacySettings {
	var evt events.PrivacySettings
	for _, child := range privacyNode.GetChildren() {
		if child.Tag != "category" {
			continue
		}
		ag := child.AttrGetter()
		name := types.PrivacySettingType(ag.String("name"))
		value := types.PrivacySetting(ag.String("value"))
		switch name {
		case types.PrivacySettingTypeGroupAdd:
			settings.GroupAdd = value
			evt.GroupAddChanged = true
		case types.PrivacySettingTypeLastSeen:
			settings.LastSeen = value
			evt.LastSeenChanged = true
		case types.PrivacySettingTypeStatus:
			settings.Status = value
			evt.StatusChanged = true
		case types.PrivacySettingTypeProfile:
			settings.Profile = value
			evt.ProfileChanged = true
		case types.PrivacySettingTypeReadReceipts:
			settings.ReadReceipts = value
			evt.ReadReceiptsChanged = true
		case types.PrivacySettingTypeOnline:
			settings.Online = value
			evt.OnlineChanged = true
		case types.PrivacySettingTypeCallAdd:
			settings.CallAdd = value
			evt.CallAddChanged = true
		case types.PrivacySettingTypeMessages:
			settings.Messages = value
			evt.MessagesChanged = true
		case types.PrivacySettingTypeDefense:
			settings.Defense = value
			evt.DefenseChanged = true
		case types.PrivacySettingTypeStickers:
			settings.Stickers = value
			evt.StickersChanged = true
		}
	}
	return &evt
}

func (cli *Client) handlePrivacySettingsNotification(ctx context.Context, privacyNode *waBinary.Node) {
	cli.Log.Debugf("Parsing privacy settings change notification")
	cached, _ := cli.privacySettingsCache.Load().(*types.PrivacySettings)
	_, hasChanges := privacyNode.GetOptionalChildByTag("category")
	fetched, err := cli.TryFetchPrivacySettings(ctx, !hasChanges)
	if err != nil {
		cli.Log.Errorf("Failed to fetch privacy settings when handling change: %v", err)
		return
	}
	// Callers of TryFetchPrivacySettings may be reading the cached struct, so don't modify it.
	settings := *fetched
	evt := cli.parsePrivacySettings(privacyNode, &settings)
	if !hasChanges && cached != nil {
		evt = diffPrivacySettings(cached, &settings)
	}
	evt.NewSettings = settings
	cli.privacySettingsCache.Store(&settings)
	cli.dispatchEvent(evt)
}

func diffPrivacySettings(before, after *types.PrivacySettings) *events.PrivacySettings {
	return &events.PrivacySettings{
		GroupAddChanged:     before.GroupAdd != after.GroupAdd,
		LastSeenChanged:     before.LastSeen != after.LastSeen,
		StatusChanged:       before.Status != after.Status,
		ProfileChanged:      before.Profile != after.Profile,
		ReadReceiptsChanged: before.ReadReceipts != after.ReadReceipts,
		OnlineChanged:       before.Online != after.Online,
		CallAddChanged:      before.CallAdd != after.CallAdd,
		MessagesChanged:     before.Messages != after.Messages,
		DefenseChanged:      before.Defense != after.Defense,
		StickersChanged:     before.Stickers != after.Stickers,
	}
}
