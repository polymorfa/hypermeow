// Copyright (c) 2022 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

func (cli *Client) getBroadcastListParticipants(ctx context.Context, jid types.JID) ([]types.JID, error) {
	if jid != types.StatusBroadcastJID {
		return nil, ErrBroadcastListUnsupported
	}
	list, err := cli.getStatusBroadcastRecipients(ctx)
	if err != nil {
		return nil, err
	}
	ownID := cli.getOwnLID().ToNonAD()
	if ownID.IsEmpty() {
		ownID = cli.getOwnID().ToNonAD()
	}
	if ownID.IsEmpty() {
		return nil, ErrNotLoggedIn
	}
	return append(list, ownID), nil
}

// getStatusBroadcastRecipients returns the LIDs of the status audience without the own account.
func (cli *Client) getStatusBroadcastRecipients(ctx context.Context) ([]types.JID, error) {
	statusPrivacyOptions, err := cli.GetStatusPrivacy(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get status privacy: %w", err)
	}
	statusPrivacy := statusPrivacyOptions[0]
	var excluded []types.JID
	switch statusPrivacy.Type {
	case types.StatusPrivacyTypeWhitelist:
		return resolveStatusAudience(cli, ctx, statusPrivacy.List, nil)
	case types.StatusPrivacyTypeBlacklist:
		excluded = statusPrivacy.List
	case types.StatusPrivacyTypeContacts:
	default:
		return nil, fmt.Errorf("unsupported status privacy type %q", statusPrivacy.Type)
	}

	// Blacklist or all contacts mode. Find all contacts from database, then filter them appropriately.
	contacts, err := cli.Store.Contacts.GetAllContacts(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get contact list from db: %w", err)
	}
	contactsArray := make([]types.JID, 0, len(contacts))
	for jid, contact := range contacts {
		// TODO should there be a better way to separate contacts and found push names in the db?
		if len(contact.FullName) > 0 {
			contactsArray = append(contactsArray, jid)
		}
	}
	return resolveStatusAudience(cli, ctx, contactsArray, excluded)
}

// statusUser returns the account behind any form of a user JID as a phone
// number or LID without device, and whether jid is such a form.
func statusUser(jid types.JID) (types.JID, bool) {
	jid, err := types.ParseJID(jid.String()) // the user part may contain a device
	if err != nil || jid.User == "" || strings.Trim(jid.User, "0123456789") != "" {
		return jid, false
	}
	switch jid.Server {
	case types.DefaultUserServer, types.LegacyUserServer, types.HostedServer:
		return types.NewJID(jid.User, types.DefaultUserServer), true
	case types.HiddenUserServer, types.HostedLIDServer:
		return types.NewJID(jid.User, types.HiddenUserServer), true
	default:
		return jid, false
	}
}

// statusUsers returns a mapping of the LID store to users of server with every
// JID as statusUser returns it. The store may use other forms.
func statusUsers(mapping map[types.JID]types.JID, server string) map[types.JID]types.JID {
	users := make(map[types.JID]types.JID, len(mapping))
	for from, to := range mapping {
		from, _ = statusUser(from)
		if user, ok := statusUser(to); ok && user.Server == server {
			users[from] = user
		}
	}
	return users
}

// resolveStatusAudience returns the LIDs of audience without the own account
// and the excluded people. An exclusion matches both the LID and the phone
// number (WAWebUserPrefsStatus.getStatusList). Contacts without a LID are left
// out (WAWebEncryptAndSendStatusMsg). It returns an error if that leaves nobody.
func resolveStatusAudience(cli *Client, ctx context.Context, audienceList, excludedList []types.JID) ([]types.JID, error) {
	excluded := make([]types.JID, len(excludedList))
	for i, jid := range excludedList {
		var ok bool
		if excluded[i], ok = statusUser(jid); !ok {
			return nil, fmt.Errorf("unsupported JID %q in the list of people excluded from the status", jid)
		}
	}
	audience := make([]types.JID, 0, len(audienceList))
	for _, jid := range audienceList {
		if user, ok := statusUser(jid); ok {
			audience = append(audience, user)
		}
	}
	unsupported := len(audienceList) - len(audience)
	if unsupported > 0 {
		cli.Log.Warnf("Leaving %d contacts out of the status audience: unsupported JID", unsupported)
	}
	skip := map[types.JID]struct{}{
		cli.getOwnID().ToNonAD():  {},
		cli.getOwnLID().ToNonAD(): {},
	}
	lids, err := findStatusLIDs(cli, ctx, slices.Concat(audience, excluded), skip)
	if err != nil {
		return nil, fmt.Errorf("failed to get LIDs of status audience: %w", err)
	}
	excludedWithoutLID := false
	for _, jid := range excluded {
		if jid.Server == types.DefaultUserServer {
			if lid := lids[jid]; !lid.IsEmpty() {
				skip[lid] = struct{}{}
			} else if _, ok := skip[jid]; !ok {
				excludedWithoutLID = true
			}
		}
		skip[jid] = struct{}{}
	}
	var pns map[types.JID]types.JID
	if excludedWithoutLID {
		if pns, err = findStatusPhoneNumbers(cli, ctx, audience); err != nil {
			return nil, fmt.Errorf("failed to get phone numbers of status audience: %w", err)
		}
	}

	recipients := make([]types.JID, 0, len(audience)+1)
	added := make(map[types.JID]struct{}, len(audience))
	withoutLID, maybeExcluded := 0, 0
	for _, jid := range audience {
		if _, ok := skip[jid]; ok {
			continue
		}
		lid := jid
		if jid.Server == types.DefaultUserServer {
			lid = lids[jid]
		} else if excludedWithoutLID {
			if pn := pns[jid]; pn.IsEmpty() {
				// This may be the person behind an excluded phone number.
				maybeExcluded++
				continue
			} else if _, ok := skip[pn]; ok {
				continue
			}
		}
		if lid.IsEmpty() {
			withoutLID++
			continue
		} else if _, ok := skip[lid]; ok {
			continue
		} else if jid != lid {
			// The fanout only sees the LID, so it can not find these sessions. They
			// may exist also if the contact is saved by LID too.
			if err = moveSessionsToLID(cli, ctx, jid, lid); err != nil {
				return nil, fmt.Errorf("failed to prepare sessions of %s: %w", jid, err)
			}
		}
		if _, ok := added[lid]; !ok {
			added[lid] = struct{}{}
			recipients = append(recipients, lid)
		}
	}
	if withoutLID > 0 {
		cli.Log.Warnf("Leaving %d contacts out of the status audience: no LID is known for them", withoutLID)
	}
	if maybeExcluded > 0 {
		cli.Log.Warnf("Leaving %d contacts out of the status audience: their phone number is not known and no LID is known for an excluded phone number", maybeExcluded)
	}
	if unresolved := unsupported + withoutLID + maybeExcluded; unresolved > 0 && len(recipients) == 0 {
		return nil, fmt.Errorf("none of the %d people in the status audience can receive it: no LID is known for them, or they may be an excluded person", unresolved)
	}
	return recipients, nil
}

// findStatusLIDs returns the LIDs of the phone numbers in jids that are not in
// skip. It asks the server for the ones that are not stored.
func findStatusLIDs(cli *Client, ctx context.Context, jids []types.JID, skip map[types.JID]struct{}) (map[types.JID]types.JID, error) {
	var pns []types.JID
	for _, jid := range jids {
		if _, ok := skip[jid]; !ok && jid.Server == types.DefaultUserServer {
			pns = append(pns, jid)
		}
	}
	lids, err := cli.Store.LIDs.GetManyLIDsForPNs(ctx, pns)
	if err != nil {
		return nil, err
	}
	lids = statusUsers(lids, types.HiddenUserServer)
	var missing []types.JID
	for _, pn := range pns {
		if lids[pn].IsEmpty() && needsLID(pn) {
			missing = append(missing, pn)
		}
	}
	if len(missing) == 0 {
		return lids, nil
	}
	if found, err := lookUpMissingLIDs(cli, ctx, missing); err != nil || !found {
		return lids, err
	}
	lids, err = cli.Store.LIDs.GetManyLIDsForPNs(ctx, pns)
	return statusUsers(lids, types.HiddenUserServer), err
}

// findStatusPhoneNumbers returns the known phone numbers of the LIDs in jids.
func findStatusPhoneNumbers(cli *Client, ctx context.Context, jids []types.JID) (map[types.JID]types.JID, error) {
	var lids []types.JID
	for _, jid := range jids {
		if jid.Server == types.HiddenUserServer {
			lids = append(lids, jid)
		}
	}
	if batch, ok := cli.Store.LIDs.(store.LIDBatchReverseStore); ok {
		pns, err := batch.GetManyPNsForLIDs(ctx, lids)
		return statusUsers(pns, types.DefaultUserServer), err
	}
	pns := make(map[types.JID]types.JID)
	for _, lid := range lids {
		pn, err := cli.Store.LIDs.GetPNForLID(ctx, lid)
		if err != nil {
			return nil, err
		} else if !pn.IsEmpty() {
			pns[lid] = pn
		}
	}
	return statusUsers(pns, types.DefaultUserServer), nil
}

var DefaultStatusPrivacy = []types.StatusPrivacy{{
	Type:      types.StatusPrivacyTypeContacts,
	IsDefault: true,
}}

// GetStatusPrivacy gets the user's status privacy settings (who to send status broadcasts to).
//
// There can be multiple different stored settings, the first one is always the default.
func (cli *Client) GetStatusPrivacy(ctx context.Context) ([]types.StatusPrivacy, error) {
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "status",
		Type:      iqGet,
		To:        types.ServerJID,
		Content: []waBinary.Node{{
			Tag: "privacy",
		}},
	})
	if err != nil {
		if errors.Is(err, ErrIQNotFound) {
			return DefaultStatusPrivacy, nil
		}
		return nil, err
	}
	privacyLists, ok := resp.GetOptionalChildByTag("privacy")
	if !ok {
		return nil, &ElementMissingError{Tag: "privacy", In: "response to status privacy query"}
	}
	var outputs []types.StatusPrivacy
	for _, list := range privacyLists.GetChildren() {
		if list.Tag != "list" {
			continue
		}

		ag := list.AttrGetter()
		var out types.StatusPrivacy
		out.IsDefault = ag.OptionalBool("default")
		out.Type = types.StatusPrivacyType(ag.String("type"))
		children := list.GetChildren()
		if len(children) > 0 {
			out.List = make([]types.JID, 0, len(children))
			for _, child := range children {
				if child.Tag != "user" {
					continue
				}
				userAttrs := child.AttrGetter()
				out.List = append(out.List, userAttrs.JID("jid"))
				if !userAttrs.OK() {
					return nil, fmt.Errorf("unexpected user in %s status privacy list: %w", out.Type, userAttrs.Error())
				}
			}
		}
		outputs = append(outputs, out)
		if out.IsDefault {
			// Move default to always be first in the list
			outputs[len(outputs)-1] = outputs[0]
			outputs[0] = out
		}
		if len(ag.Errors) > 0 {
			return nil, ag.Error()
		}
	}
	if len(outputs) == 0 {
		return DefaultStatusPrivacy, nil
	}
	return outputs, nil
}
