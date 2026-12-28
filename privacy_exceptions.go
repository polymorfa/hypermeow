// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"fmt"
	"slices"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

var (
	// ErrNoPrivacyExceptions is returned for privacy settings that don't have a list of excepted contacts.
	ErrNoPrivacyExceptions = errors.New("that privacy setting doesn't have a list of exceptions")
	// ErrPrivacyExceptionsConflict is returned by UpdatePrivacyExceptions if the list was changed on another device.
	ErrPrivacyExceptionsConflict = errors.New("the list of privacy exceptions was changed on another device")
)

func hasPrivacyExceptions(setting types.PrivacySettingType) bool {
	switch setting {
	case types.PrivacySettingTypeGroupAdd, types.PrivacySettingTypeLastSeen, types.PrivacySettingTypeStatus, types.PrivacySettingTypeProfile:
		return true
	default:
		return false
	}
}

// GetPrivacyExceptions gets the contacts that are excluded from a privacy setting ("my contacts except").
//
// Only the group add, last seen, status (about) and profile picture settings have such a list.
func (cli *Client) GetPrivacyExceptions(ctx context.Context, setting types.PrivacySettingType) (*types.PrivacyExceptions, error) {
	if !hasPrivacyExceptions(setting) {
		return nil, fmt.Errorf("%w: %s", ErrNoPrivacyExceptions, setting)
	}
	list, err := cli.queryPrivacyExceptions(ctx, setting, waBinary.Attrs{"addressing_mode": string(types.AddressingModeLID)})
	var iqErr *IQError
	if errors.As(err, &iqErr) && iqErr.Code != 429 {
		cli.Log.Debugf("Failed to get %s privacy exceptions by LID, trying phone numbers: %v", setting, err)
		list, err = cli.queryPrivacyExceptions(ctx, setting, nil)
	}
	if err != nil {
		return nil, err
	}
	var mappings []store.LIDMapping
	for _, user := range list.Users {
		if !user.LID.IsEmpty() && !user.PN.IsEmpty() {
			mappings = append(mappings, store.LIDMapping{LID: user.LID, PN: user.PN})
		}
	}
	if len(mappings) > 0 {
		if err = cli.Store.LIDs.PutManyLIDMappings(ctx, mappings); err != nil {
			cli.Log.Errorf("Failed to store LID mappings from privacy exceptions: %v", err)
		}
	}
	return list, nil
}

func (cli *Client) queryPrivacyExceptions(ctx context.Context, setting types.PrivacySettingType, attrs waBinary.Attrs) (*types.PrivacyExceptions, error) {
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "privacy",
		Type:      iqGet,
		To:        types.ServerJID,
		Content: []waBinary.Node{{
			Tag:   "privacy",
			Attrs: attrs,
			Content: []waBinary.Node{{
				Tag: "list",
				Attrs: waBinary.Attrs{
					"name":  string(setting),
					"value": string(types.PrivacySettingContactBlacklist),
				},
			}},
		}},
	})
	if err != nil {
		return nil, err
	}
	privacy, ok := resp.GetOptionalChildByTag("privacy")
	if !ok {
		return nil, &ElementMissingError{Tag: "privacy", In: "response to privacy exceptions query"}
	}
	return parsePrivacyExceptions(setting, &privacy)
}

func parsePrivacyExceptions(setting types.PrivacySettingType, privacy *waBinary.Node) (*types.PrivacyExceptions, error) {
	output := &types.PrivacyExceptions{Setting: setting, AddressingMode: types.AddressingModePN}
	if mode := privacy.AttrGetter().OptionalString("addressing_mode"); mode != "" {
		output.AddressingMode = types.AddressingMode(mode)
	}
	list, ok := privacy.GetOptionalChildByTag("list")
	if !ok {
		return output, nil
	}
	listAG := list.AttrGetter()
	output.DHash = listAG.String("dhash")
	if !listAG.OK() {
		return nil, fmt.Errorf("failed to parse privacy exceptions: %w", listAG.Error())
	}
	for _, child := range list.GetChildren() {
		if child.Tag != "user" {
			continue
		}
		ag := child.AttrGetter()
		user := types.PrivacyExceptionUser{Username: ag.OptionalString("username")}
		for _, key := range []string{"jid", "lid", "pn_jid"} {
			switch jid := ag.OptionalJIDOrEmpty(key).ToNonAD(); jid.Server {
			case types.HiddenUserServer:
				user.LID = jid
			case types.DefaultUserServer:
				user.PN = jid
			}
		}
		if !ag.OK() {
			return nil, fmt.Errorf("failed to parse user in privacy exceptions: %w", ag.Error())
		} else if user.LID.IsEmpty() && user.PN.IsEmpty() {
			return nil, fmt.Errorf("user in privacy exceptions has no phone number or LID")
		}
		output.Users = append(output.Users, user)
	}
	return output, nil
}

// UpdatePrivacyExceptions adds users to and removes users from a list returned by GetPrivacyExceptions, and returns
// the new list. It also changes the value of the privacy setting to PrivacySettingContactBlacklist.
//
// If the list was changed on another device in the meantime, nothing is changed: the current list is returned with
// ErrPrivacyExceptionsConflict, so that the caller can decide what to do and try again. The returned list is nil if
// it couldn't be fetched.
//
// The phone numbers of all given users must be known.
func (cli *Client) UpdatePrivacyExceptions(ctx context.Context, list *types.PrivacyExceptions, add, remove []types.JID) (*types.PrivacyExceptions, error) {
	if list == nil {
		return nil, fmt.Errorf("the current privacy exceptions are required")
	} else if !hasPrivacyExceptions(list.Setting) {
		return nil, fmt.Errorf("%w: %s", ErrNoPrivacyExceptions, list.Setting)
	}
	added, err := cli.resolvePrivacyExceptions(ctx, list, add)
	if err != nil {
		return nil, err
	}
	removed, err := cli.resolvePrivacyExceptions(ctx, list, remove)
	if err != nil {
		return nil, err
	}

	// WhatsApp Web uses phone numbers for the whole request if it doesn't know the LID of every user.
	mode := types.AddressingModeLID
	noLID := func(user types.PrivacyExceptionUser) bool { return user.LID.IsEmpty() }
	if slices.ContainsFunc(added, noLID) || slices.ContainsFunc(removed, noLID) {
		mode = types.AddressingModePN
	}
	userNodes := make([]waBinary.Node, 0, len(added)+len(removed))
	addNodes := func(action string, users []types.PrivacyExceptionUser) {
		for _, user := range users {
			attrs := waBinary.Attrs{"action": action, "jid": user.PN}
			if mode == types.AddressingModeLID {
				attrs["jid"] = user.LID
				attrs["pn_jid"] = user.PN
			}
			userNodes = append(userNodes, waBinary.Node{Tag: "user", Attrs: attrs})
		}
	}
	addNodes("add", added)
	addNodes("remove", removed)
	var privacyAttrs waBinary.Attrs
	if mode == types.AddressingModeLID {
		privacyAttrs = waBinary.Attrs{"addressing_mode": string(mode)}
	}
	dhash := list.DHash
	if dhash == "" {
		dhash = "none"
	}
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "privacy",
		Type:      iqSet,
		To:        types.ServerJID,
		Content: []waBinary.Node{{
			Tag:   "privacy",
			Attrs: privacyAttrs,
			Content: []waBinary.Node{{
				Tag: "category",
				Attrs: waBinary.Attrs{
					"name":  string(list.Setting),
					"value": string(types.PrivacySettingContactBlacklist),
					"dhash": dhash,
				},
				Content: userNodes,
			}},
		}},
	})
	var category waBinary.Node
	if err == nil {
		category, err = parsePrivacySetResponse(resp)
	}
	var iqErr *IQError
	if errors.As(err, &iqErr) && iqErr.Code == 409 {
		current, fetchErr := cli.GetPrivacyExceptions(ctx, list.Setting)
		if fetchErr != nil {
			return nil, fmt.Errorf("%w: failed to get the current list: %w", ErrPrivacyExceptionsConflict, fetchErr)
		}
		return current, ErrPrivacyExceptionsConflict
	} else if err != nil {
		return nil, err
	}
	ag := category.AttrGetter()
	if name := ag.OptionalString("name"); name != string(list.Setting) {
		return nil, fmt.Errorf("unexpected category %q in response to privacy exceptions update", name)
	}
	if cached, ok := cli.privacySettingsCache.Load().(*types.PrivacySettings); ok {
		settings := *cached
		applyPrivacySetting(&settings, list.Setting, types.PrivacySettingContactBlacklist)
		cli.privacySettingsCache.Store(&settings)
	}
	newHash := ag.OptionalString("dhash")
	if newHash == "" {
		return cli.GetPrivacyExceptions(ctx, list.Setting)
	}
	return applyPrivacyExceptions(list, added, removed, mode, newHash), nil
}

// resolvePrivacyExceptions fills in both addresses of the given users. The LID may stay empty if it isn't known.
func (cli *Client) resolvePrivacyExceptions(ctx context.Context, list *types.PrivacyExceptions, jids []types.JID) ([]types.PrivacyExceptionUser, error) {
	users := make([]types.PrivacyExceptionUser, 0, len(jids))
	for _, jid := range jids {
		jid = jid.ToNonAD()
		var user types.PrivacyExceptionUser
		if existing := list.Find(jid); existing != nil {
			user = *existing
		}
		var err error
		switch jid.Server {
		case types.DefaultUserServer:
			user.PN = jid
			if user.LID.IsEmpty() {
				user.LID, err = cli.Store.LIDs.GetLIDForPN(ctx, jid)
			}
		case types.HiddenUserServer:
			user.LID = jid
			if user.PN.IsEmpty() {
				user.PN, err = cli.Store.LIDs.GetPNForLID(ctx, jid)
			}
		default:
			return nil, fmt.Errorf("%s can't be a privacy exception", jid)
		}
		if err != nil {
			return nil, fmt.Errorf("failed to resolve %s: %w", jid, err)
		} else if user.PN.IsEmpty() {
			return nil, fmt.Errorf("the phone number of %s is not known", jid)
		}
		users = append(users, user)
	}
	return users, nil
}

func applyPrivacyExceptions(list *types.PrivacyExceptions, added, removed []types.PrivacyExceptionUser, mode types.AddressingMode, dhash string) *types.PrivacyExceptions {
	gone := types.PrivacyExceptions{Users: removed}
	output := &types.PrivacyExceptions{
		Setting:        list.Setting,
		AddressingMode: mode,
		DHash:          dhash,
		Users: slices.DeleteFunc(slices.Clone(list.Users), func(user types.PrivacyExceptionUser) bool {
			return gone.Find(user.LID) != nil || gone.Find(user.PN) != nil
		}),
	}
	for _, user := range added {
		if output.Find(user.LID) == nil && output.Find(user.PN) == nil {
			output.Users = append(output.Users, user)
		}
	}
	return output
}
