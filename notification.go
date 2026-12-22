// Copyright (c) 2021 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/appstate"
	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

func (cli *Client) handleEncryptNotification(ctx context.Context, node *waBinary.Node) {
	from := node.AttrGetter().JID("from")
	if from == types.ServerJID {
		if _, hasCount := node.GetOptionalChildByTag("count"); hasCount {
			cli.Log.Infof("Got prekey count from server: %s", node)
			cli.handlePreKeyLowNotification(ctx)
			return
		}
		if _, hasPQCount := node.GetOptionalChildByTag("pq_count"); hasPQCount {
			cli.Log.Infof("Got PQ prekey count from server: %s", node)
			if err := cli.replenishPQPreKeys(ctx); err != nil {
				cli.Log.Warnf("Failed to replenish PQ prekeys: %v", err)
			}
			return
		}
		cli.Log.Warnf("Didn't get number of OTKs left in encryption notification %s", node)
	} else if _, ok := node.GetOptionalChildByTag("identity"); ok {
		cli.Log.Debugf("Got identity change for %s: %s, deleting all identities/sessions for that number", from, node)
		cli.deleteIdentityChangeState(ctx, from)
		ts := node.AttrGetter().UnixTime("t")
		storageLID := cli.resolveTCTokenStorageLID(ctx, from)
		pt, err := cli.Store.PrivacyTokens.GetPrivacyToken(ctx, storageLID)
		if err != nil {
			cli.Log.Debugf("Failed to load tctoken for identity change re-issue %s: %v", storageLID, err)
		}
		storedSenderTS := time.Time{}
		if pt != nil {
			storedSenderTS = pt.SenderTimestamp
		}
		if cli.validateAndSetTCTokenSenderTS(storageLID, storedSenderTS) {
			senderTS := cli.getTCTokenSenderTS(storageLID)
			if !senderTS.IsZero() {
				cli.Log.Debugf("Identity changed for %s, re-issuing tctoken", from)
				go cli.issuePrivacyTokenAndSave(storageLID, senderTS)
			}
		}
		cli.dispatchEvent(&events.IdentityChange{JID: from, Timestamp: ts})
	} else {
		cli.Log.Debugf("Got unknown encryption notification from server: %s", node)
	}
}

func (cli *Client) deleteIdentityChangeState(ctx context.Context, from types.JID) {
	if cli.isRemoteSignal() {
		cli.forgetRemoteIdentity(ctx, from)
		return
	}
	users := identityChangeSignalUsers(from)
	if cli.Store.LIDs != nil {
		var alternate types.JID
		var err error
		switch from.Server {
		case types.DefaultUserServer, types.HostedServer:
			alternate, err = cli.Store.LIDs.GetLIDForPN(ctx, types.NewJID(from.User, types.DefaultUserServer))
		case types.HiddenUserServer, types.HostedLIDServer:
			alternate, err = cli.Store.LIDs.GetPNForLID(ctx, types.NewJID(from.User, types.HiddenUserServer))
		}
		if err != nil {
			cli.Log.Warnf("Failed to resolve alternate JID for identity change from %s: %v", from, err)
		} else if !alternate.IsEmpty() {
			users = append(users, identityChangeSignalUsers(alternate)...)
		}
	}
	users = slices.Compact(users)
	for _, user := range users {
		if err := cli.Store.Identities.DeleteAllIdentities(ctx, user); err != nil {
			cli.Log.Warnf("Failed to delete identities for %s after identity change from %s: %v", user, from, err)
		}
		if err := cli.Store.Sessions.DeleteAllSessions(ctx, user); err != nil {
			cli.Log.Warnf("Failed to delete sessions for %s after identity change from %s: %v", user, from, err)
		}
	}
}

func identityChangeSignalUsers(jid types.JID) []string {
	switch jid.Server {
	case types.DefaultUserServer, types.HostedServer:
		return []string{jid.User, jid.User + "_128"}
	case types.HiddenUserServer, types.HostedLIDServer:
		return []string{jid.User + "_1", jid.User + "_129"}
	default:
		return []string{jid.SignalAddressUser()}
	}
}

func (cli *Client) handleAppStateNotification(ctx context.Context, node *waBinary.Node) bool {
	if _, ok := node.GetOptionalChildByTag("delete_all_data"); ok {
		cli.Log.Warnf("Got server sync notification with delete_all_data")
		if cli.dispatchEvent(&events.AppStateDeleteAllData{
			Timestamp: node.AttrGetter().OptionalUnixTime("t"),
		}) {
			return false
		}
	}
	for _, collection := range node.GetChildrenByTag("collection") {
		ag := collection.AttrGetter()
		name := appstate.WAPatchName(ag.String("name"))
		version := ag.Uint64("version")
		cli.Log.Debugf("Got server sync notification that app state %s has updated to version %d", name, version)
		err := cli.FetchAppState(ctx, name, false, false)
		if errors.Is(err, ErrIQDisconnected) || errors.Is(err, ErrNotConnected) {
			// There are some app state changes right before a remote logout, so stop syncing if we're disconnected.
			cli.Log.Debugf("Failed to sync app state after notification: %v, not trying to sync other states", err)
			return false
		} else if errors.Is(err, ErrAppStateRateLimited) {
			cli.Log.Debugf("Not syncing app state after notification: %v", err)
		} else if err != nil {
			cli.Log.Errorf("Failed to sync app state after notification: %v", err)
		}
	}
	return true
}

func (cli *Client) handlePictureNotification(ctx context.Context, node *waBinary.Node) {
	ts := node.AttrGetter().UnixTime("t")
	for _, child := range node.GetChildren() {
		ag := child.AttrGetter()
		var evt events.Picture
		evt.Timestamp = ts
		evt.JID = ag.JID("jid")
		evt.Author = ag.OptionalJIDOrEmpty("author")
		if child.Tag == "delete" {
			evt.Remove = true
		} else if child.Tag == "add" {
			evt.PictureID = ag.String("id")
		} else if child.Tag == "set" {
			// TODO sometimes there's a hash and no ID?
			evt.PictureID = ag.String("id")
		} else {
			continue
		}
		if !ag.OK() {
			cli.Log.Debugf("Ignoring picture change notification with unexpected attributes: %v", ag.Error())
			continue
		}
		cli.dispatchEvent(&evt)
	}
}

func (cli *Client) handleDeviceNotification(ctx context.Context, node *waBinary.Node) {
	cli.userDevicesCacheLock.Lock()
	defer cli.userDevicesCacheLock.Unlock()
	ag := node.AttrGetter()
	from := ag.JID("from")
	fromLID := ag.OptionalJID("lid")
	if fromLID != nil {
		cli.StoreLIDPNMapping(ctx, *fromLID, from)
	}
	cached, hasCachedPN := cli.userDevicesCache[from]
	var cachedLID deviceCache
	var cachedLIDHash string
	var hasCachedLID bool
	if fromLID != nil {
		cachedLID, hasCachedLID = cli.userDevicesCache[*fromLID]
		cachedLIDHash = participantListHashV2(cachedLID.devices)
	}
	if !hasCachedPN && !hasCachedLID {
		cli.Log.Debugf("No device list cached for %s, ignoring device list notification", from)
		return
	}
	cachedParticipantHash := participantListHashV2(cached.devices)
	for _, child := range node.GetChildren() {
		cag := child.AttrGetter()
		deviceHash := cag.String("device_hash")
		deviceLIDHash := cag.OptionalString("device_lid_hash")
		deviceChild, _ := child.GetOptionalChildByTag("device")
		changedDeviceJID := deviceChild.AttrGetter().JID("jid")
		changedDeviceLID := deviceChild.AttrGetter().OptionalJID("lid")
		switch child.Tag {
		case "add":
			if hasCachedLID && (changedDeviceLID == nil || deviceLIDHash == "") {
				delete(cli.userDevicesCache, *fromLID)
				hasCachedLID = false
			}
			if hasCachedPN {
				cached.devices = append(cached.devices, changedDeviceJID)
			}
			if hasCachedLID && changedDeviceLID != nil {
				cachedLID.devices = append(cachedLID.devices, *changedDeviceLID)
			}
		case "remove":
			if hasCachedLID && (changedDeviceLID == nil || deviceLIDHash == "") {
				delete(cli.userDevicesCache, *fromLID)
				hasCachedLID = false
			}
			if hasCachedPN {
				cached.devices = slices.DeleteFunc(cached.devices, func(existing types.JID) bool {
					return existing == changedDeviceJID
				})
			}
			if hasCachedLID && changedDeviceLID != nil {
				cachedLID.devices = slices.DeleteFunc(cachedLID.devices, func(existing types.JID) bool {
					return existing == *changedDeviceLID
				})
			}
		case "update":
			// Exact meaning of "update" is unknown, clear device list cache to be safe
			cli.Log.Debugf("%s's device list updated, dropping cached devices", from)
			delete(cli.userDevicesCache, from)
			if fromLID != nil {
				delete(cli.userDevicesCache, *fromLID)
			}
			continue
		default:
			cli.Log.Debugf("Unknown device list change tag %s", child.Tag)
			continue
		}
		if hasCachedPN {
			newParticipantHash := participantListHashV2(cached.devices)
			if newParticipantHash == deviceHash {
				cli.Log.Debugf("%s's device list hash changed from %s to %s (%s). New hash matches", from, cachedParticipantHash, deviceHash, child.Tag)
				putBoundedCache(ensureMap(&cli.userDevicesCache), from, cached, maxUserDeviceCacheEntries)
			} else {
				cli.Log.Warnf("%s's device list hash changed from %s to %s (%s). New hash doesn't match (%s)", from, cachedParticipantHash, deviceHash, child.Tag, newParticipantHash)
				delete(cli.userDevicesCache, from)
			}
		}
		if fromLID != nil && hasCachedLID && changedDeviceLID != nil && deviceLIDHash != "" {
			newLIDParticipantHash := participantListHashV2(cachedLID.devices)
			if newLIDParticipantHash == deviceLIDHash {
				cli.Log.Debugf("%s's device list hash changed from %s to %s (%s). New hash matches", fromLID, cachedLIDHash, deviceLIDHash, child.Tag)
				putBoundedCache(ensureMap(&cli.userDevicesCache), *fromLID, cachedLID, maxUserDeviceCacheEntries)
			} else {
				cli.Log.Warnf("%s's device list hash changed from %s to %s (%s). New hash doesn't match (%s)", fromLID, cachedLIDHash, deviceLIDHash, child.Tag, newLIDParticipantHash)
				delete(cli.userDevicesCache, *fromLID)
			}
		}
	}
}

func (cli *Client) handleFBDeviceNotification(ctx context.Context, node *waBinary.Node) {
	cli.userDevicesCacheLock.Lock()
	defer cli.userDevicesCacheLock.Unlock()
	jid := node.AttrGetter().JID("from")
	userDevices := parseFBDeviceList(jid, node.GetChildByTag("devices"))
	putBoundedCache(ensureMap(&cli.userDevicesCache), jid, userDevices, maxUserDeviceCacheEntries)
}

func (cli *Client) handleOwnDevicesNotification(ctx context.Context, node *waBinary.Node, fromJID types.JID) {
	cli.userDevicesCacheLock.Lock()
	defer cli.userDevicesCacheLock.Unlock()
	ownLID := cli.getOwnLID().ToNonAD()
	ownID := cli.getOwnID().ToNonAD()
	if ownID.IsEmpty() {
		cli.Log.Debugf("Ignoring own device change notification, session was deleted")
		return
	}
	fromJIDPlain := fromJID.ToNonAD()
	var altJID types.JID
	switch fromJIDPlain {
	case ownID:
		altJID = ownLID
	case ownLID:
		altJID = ownID
	default:
		cli.Log.Warnf("Unexpected own device notification sender %s", fromJID)
		return
	}
	var oldHash string
	if cached, ok := cli.userDevicesCache[fromJIDPlain]; ok {
		oldHash = participantListHashV2(cached.devices)
	}
	expectedNewHash := node.AttrGetter().String("dhash")
	var newDeviceList, altDeviceList []types.JID
	for _, child := range node.GetChildren() {
		jid := child.AttrGetter().JID("jid")
		if child.Tag == "device" && !jid.IsEmpty() {
			newDeviceList = append(newDeviceList, jid)
			altDeviceJID := altJID
			altDeviceJID.Device = jid.Device
			altDeviceList = append(altDeviceList, altDeviceJID)
		}
	}
	newHash := participantListHashV2(newDeviceList)
	if newHash != expectedNewHash {
		cli.Log.Debugf("Received own device list change notification %s -> %s from %s, but expected hash was %s", oldHash, newHash, fromJID, expectedNewHash)
		delete(cli.userDevicesCache, ownID)
		delete(cli.userDevicesCache, ownLID)
	} else {
		cli.Log.Debugf("Received own device list change notification %s -> %s from %s", oldHash, newHash, fromJID)
		putBoundedCache(ensureMap(&cli.userDevicesCache), fromJIDPlain, deviceCache{devices: newDeviceList, dhash: expectedNewHash}, maxUserDeviceCacheEntries)
		putBoundedCache(ensureMap(&cli.userDevicesCache), altJID, deviceCache{devices: altDeviceList, dhash: participantListHashV2(altDeviceList)}, maxUserDeviceCacheEntries)
	}
}

func (cli *Client) handleBlocklist(ctx context.Context, node *waBinary.Node) {
	ag := node.AttrGetter()
	evt := events.Blocklist{
		Action:    events.BlocklistAction(ag.OptionalString("action")),
		DHash:     ag.String("dhash"),
		PrevDHash: ag.OptionalString("prev_dhash"),
	}
	for _, child := range node.GetChildren() {
		ag := child.AttrGetter()
		change := events.BlocklistChange{
			JID:    ag.JID("jid"),
			Action: events.BlocklistChangeAction(ag.String("action")),
		}
		if !ag.OK() {
			cli.Log.Warnf("Unexpected data in blocklist event child %s: %v", &child, ag.Error())
			continue
		}
		evt.Changes = append(evt.Changes, change)
	}
	cli.dispatchEvent(&evt)
}

func (cli *Client) handleAccountSyncNotification(ctx context.Context, node *waBinary.Node) {
	for _, child := range node.GetChildren() {
		switch child.Tag {
		case "privacy":
			cli.handlePrivacySettingsNotification(ctx, &child)
		case "devices":
			cli.handleOwnDevicesNotification(ctx, &child, node.AttrGetter().JID("from"))
		case "picture":
			cli.dispatchEvent(&events.Picture{
				Timestamp: node.AttrGetter().UnixTime("t"),
				JID:       cli.getOwnID().ToNonAD(),
			})
		case "blocklist":
			cli.handleBlocklist(ctx, &child)
		default:
			cli.Log.Debugf("Unhandled account sync item %s", child.Tag)
		}
	}
}

func (cli *Client) handlePrivacyTokenNotification(ctx context.Context, node *waBinary.Node) {
	if cli.getOwnID().IsEmpty() {
		cli.Log.Debugf("Ignoring privacy token notification, session was deleted")
		return
	}
	tokens := node.GetChildByTag("tokens")
	if tokens.Tag != "tokens" {
		cli.Log.Warnf("privacy_token notification didn't contain <tokens> tag")
		return
	}
	parentAG := node.AttrGetter()
	sender := parentAG.JID("from").ToNonAD()
	senderLID := parentAG.OptionalJIDOrEmpty("sender_lid").ToNonAD()
	if senderLID.IsEmpty() {
		senderLID = cli.resolveTCTokenStorageLID(ctx, sender)
	}
	if !parentAG.OK() {
		cli.Log.Warnf("privacy_token notification didn't have a sender (%v)", parentAG.Error())
		return
	}
	for _, child := range tokens.GetChildren() {
		ag := child.AttrGetter()
		if child.Tag != "token" {
			cli.Log.Warnf("privacy_token notification contained unexpected <%s> tag", child.Tag)
			continue
		}
		if tokenType := ag.String("type"); tokenType != "trusted_contact" {
			cli.Log.Warnf("privacy_token notification contained unexpected token type %s", tokenType)
			continue
		}
		token, ok := child.Content.([]byte)
		if !ok {
			cli.Log.Warnf("privacy_token notification contained non-binary token")
			continue
		}
		timestamp := ag.UnixTime("t")
		if !ag.OK() {
			cli.Log.Warnf("privacy_token notification is missing some fields: %v", ag.Error())
		}
		err := cli.Store.PrivacyTokens.PutPrivacyTokens(ctx, store.PrivacyToken{
			User:      senderLID,
			Token:     token,
			Timestamp: timestamp,
		})
		if err != nil {
			cli.Log.Errorf("Failed to save privacy token from %s: %v", senderLID, err)
		} else {
			cli.Log.Debugf("Received privacy token from %s (ts: %v)", senderLID, timestamp)
		}
	}
}

func (cli *Client) parseNewsletterMessages(node *waBinary.Node) []*types.NewsletterMessage {
	children := node.GetChildren()
	output := make([]*types.NewsletterMessage, 0, len(children))
	for _, child := range children {
		if child.Tag != "message" {
			continue
		}
		ag := child.AttrGetter()
		msg := types.NewsletterMessage{
			MessageServerID: ag.Int("server_id"),
			MessageID:       ag.String("id"),
			Type:            ag.String("type"),
			Timestamp:       ag.UnixTime("t"),
			ViewsCount:      0,
			ReactionCounts:  nil,
		}
		children := child.GetChildren()
		if !parseNewsletterObservations(&msg, children) {
			cli.Log.Warnf("Ignoring malformed newsletter observation counters")
		}
		for _, subchild := range children {
			switch subchild.Tag {
			case "plaintext":
				byteContent, ok := subchild.Content.([]byte)
				if ok {
					msg.Message = new(waE2E.Message)
					err := proto.Unmarshal(byteContent, msg.Message)
					if err != nil {
						cli.Log.Warnf("Failed to unmarshal newsletter message: %v", err)
						msg.Message = nil
					}
				}
			case "meta":
				if _, ok := subchild.GetOptionalChildByTag("ai_content"); ok {
					msg.HasAIContentLabel = true
				}
				if _, ok := subchild.GetOptionalChildByTag("paid_partnership"); ok {
					msg.HasPaidPartnershipLabel = true
				}
			}
		}
		output = append(output, &msg)
	}
	return output
}

func (cli *Client) handleNewsletterNotification(ctx context.Context, node *waBinary.Node) {
	ag := node.AttrGetter()
	if qrr, ok := node.GetOptionalChildByTag("question_response_reaction"); ok {
		cli.handleNewsletterQuestionResponseReactionNotification(node, &qrr)
		return
	}
	liveUpdates := node.GetChildByTag("live_updates")
	messages, ok := liveUpdates.GetOptionalChildByTag("messages")
	if !ok {
		messages = liveUpdates
	}
	cli.dispatchEvent(&events.NewsletterLiveUpdate{
		JID:      ag.JID("from"),
		Time:     ag.UnixTime("t"),
		Messages: cli.parseNewsletterMessages(&messages),
	})
}

func (cli *Client) handleNewsletterQuestionResponseReactionNotification(node, qrr *waBinary.Node) {
	ag := node.AttrGetter()
	from := ag.JID("from")
	ts := ag.UnixTime("t")
	offline := ag.OptionalString("offline") != ""
	qag := qrr.AttrGetter()
	responseID := types.MessageID(qag.String("id"))
	serverID := types.MessageServerID(qag.Int("server_id"))
	reactionNode, ok := qrr.GetOptionalChildByTag("reaction")
	if !ok || !ag.OK() || !qag.OK() || from.Server != types.NewsletterServer || responseID == "" || serverID <= 0 {
		cli.Log.Warnf("Ignoring malformed newsletter question response reaction notification")
		return
	}
	evt := &events.NewsletterQuestionResponseReaction{
		JID:              from,
		Time:             ts,
		QuestionServerID: serverID,
		ResponseID:       responseID,
		ReactionCode:     reactionNode.AttrGetter().OptionalString("code"),
		Offline:          offline,
	}
	if plaintext, ok := qrr.GetOptionalChildByTag("plaintext"); ok {
		if body, ok := plaintext.Content.([]byte); ok && len(body) > 0 {
			msg := new(waE2E.Message)
			if err := proto.Unmarshal(body, msg); err != nil {
				cli.Log.Warnf("Failed to unmarshal newsletter question response reaction message: %v", err)
			} else {
				evt.Message = msg
			}
		}
	}
	cli.dispatchEvent(evt)
}

type mexNotificationWrapper struct {
	Data mexNotificationData `json:"data"`
}

type mexNotificationData struct {
	Join                          *events.NewsletterJoin                        `json:"xwa2_notify_newsletter_on_join"`
	Leave                         *events.NewsletterLeave                       `json:"xwa2_notify_newsletter_on_leave"`
	MuteChange                    *events.NewsletterMuteChange                  `json:"xwa2_notify_newsletter_on_mute_change"`
	Milestone                     *events.NewsletterMilestone                   `json:"xwa2_notify_newsletter_milestone"`
	UserSettingChange             *events.NewsletterUserSettingChange           `json:"xwa2_notify_newsletter_on_user_setting_change"`
	StateChange                   *events.NewsletterStateChange                 `json:"xwa2_notify_newsletter_on_state_change"`
	MetadataUpdate                *events.NewsletterMetadataUpdate              `json:"xwa2_notify_newsletter_on_metadata_update"`
	AdminMetadataUpdate           *events.NewsletterAdminMetadataUpdate         `json:"xwa2_notify_newsletter_on_admin_metadata_update"`
	OwnerMetadataUpdate           *events.NewsletterOwnerMetadataUpdate         `json:"xwa2_notify_newsletter_owner_on_metadata_update"`
	AdminPromote                  *events.NewsletterAdminPromote                `json:"xwa2_notify_newsletter_admin_promote"`
	AdminDemote                   *events.NewsletterAdminDemote                 `json:"xwa2_notify_newsletter_admin_demote"`
	AdminInviteRevoke             *events.NewsletterAdminInviteRevoke           `json:"xwa2_notify_newsletter_admin_invite_revoke"`
	AdminProfileReplace           *events.NewsletterAdminProfileReplace         `json:"xwa2_notify_newsletter_on_admin_profile_replace"`
	BlockUser                     *events.NewsletterBlockUser                   `json:"xwa2_notify_newsletter_block_user"`
	AIContentUpdate               *events.NewsletterAIContentUpdate             `json:"xwa2_notify_newsletter_ai_content_update"`
	PaidPartnershipUpdate         *events.NewsletterPaidPartnershipUpdate       `json:"xwa2_notify_newsletter_paid_partnership_update"`
	QuestionResponseStateChange   *events.NewsletterQuestionResponseStateChange `json:"xwa2_notify_newsletter_response_state_update"`
	NotifyAccountReachoutTimelock *events.NotifyAccountReachoutTimelock         `json:"xwa2_notify_account_reachout_timelock"`
	CommunityOwnerUpdate          *mexCommunityOwnerUpdatePayload               `json:"xwa2_notify_group_on_participants_roles_change"`
	EventInvite                   *events.EventInvite                           `json:"xwa2_notify_event_on_invite"`
	EventUpdate                   *events.EventUpdate                           `json:"xwa2_notify_event_on_update"`
	EventRSVP                     *events.EventRSVP                             `json:"xwa2_notify_event_on_rsvp"`
	EventDelete                   *events.EventDelete                           `json:"xwa2_notify_event_on_delete"`
	EventReminder                 *events.EventReminder                         `json:"xwa2_notify_event_on_reminder"`
	EventInviteRemove             *events.EventInviteRemove                     `json:"xwa2_notify_event_on_invite_remove"`
	EventGuestJoinedWA            *events.EventGuestJoinedWA                    `json:"xwa2_notify_event_on_guest_joined_wa"`
	EventHostPushNamePublish      *events.EventHostPushNamePublish              `json:"xwa2_notify_event_on_host_push_name_publish"`
	ScheduledMessagePost          *events.ScheduledMessagePost                  `json:"xwa2_notify_scheduled_message_post"`
	ScheduledMessageReveal        *events.ScheduledMessageReveal                `json:"xwa2_notify_scheduled_message_reveal"`
	TextStatusUpdate              *mexTextStatusRecord                          `json:"xwa2_notify_text_status_on_update"`
	TextStatusSideSub             *mexTextStatusSideSub                         `json:"xwa2_notify_text_status_on_update_side_sub"`
}

type mexGroupUpdatedBy struct {
	ID         string `json:"id"`
	NotifyName string `json:"notify_name"`
	PN         string `json:"pn"`
}

type mexCommunityOwnerUpdatePayload struct {
	ID          string             `json:"id"`
	UpdateTime  json.RawMessage    `json:"update_time"`
	UpdatedBy   *mexGroupUpdatedBy `json:"updated_by"`
	RoleUpdates []struct {
		NewRole string `json:"new_role"`
		UserJID string `json:"user_jid"`
		User    *struct {
			JID string `json:"jid"`
		} `json:"user"`
	} `json:"role_updates"`
}

func parseMexMillisTimestamp(raw json.RawMessage) (time.Time, bool) {
	if len(raw) == 0 {
		return time.Time{}, false
	}
	var asString string
	if err := json.Unmarshal(raw, &asString); err == nil {
		ms, err := strconv.ParseInt(asString, 10, 64)
		if err != nil {
			return time.Time{}, false
		}
		return time.UnixMilli(ms), true
	}
	var asInt int64
	if err := json.Unmarshal(raw, &asInt); err == nil {
		return time.UnixMilli(asInt), true
	}
	return time.Time{}, false
}

func parseCommunityOwnerUpdateNotification(payload *mexCommunityOwnerUpdatePayload, mnd events.MexNotificationData) (*events.CommunityOwnerUpdate, bool) {
	if payload == nil || payload.ID == "" || len(payload.RoleUpdates) == 0 {
		return nil, false
	}
	groupJID, err := types.ParseJID(payload.ID)
	if err != nil || groupJID.Server != types.GroupServer {
		return nil, false
	}
	ts, ok := parseMexMillisTimestamp(payload.UpdateTime)
	if !ok {
		return nil, false
	}
	update := payload.RoleUpdates[0]
	if update.NewRole != "SUPERADMIN_MEMBER" {
		return nil, false
	}
	newOwnerRaw := update.UserJID
	if update.User != nil && update.User.JID != "" {
		newOwnerRaw = update.User.JID
	}
	newOwner, err := types.ParseJID(newOwnerRaw)
	if err != nil || (newOwner.Server != types.DefaultUserServer && newOwner.Server != types.HiddenUserServer) {
		return nil, false
	}
	evt := &events.CommunityOwnerUpdate{
		Mex:       mnd,
		JID:       groupJID,
		NewOwner:  newOwner,
		Timestamp: ts,
	}
	if payload.UpdatedBy != nil {
		evt.Notify = payload.UpdatedBy.NotifyName
		if payload.UpdatedBy.ID != "" {
			if parsed, err := types.ParseJID(payload.UpdatedBy.ID); err == nil {
				evt.OldOwner = parsed
			}
		}
		if payload.UpdatedBy.PN != "" {
			if parsed, err := types.ParseJID(payload.UpdatedBy.PN); err == nil {
				evt.OldOwnerPN = parsed
			}
		}
	}
	return evt, true
}

func (cli *Client) handleMexNotification(ctx context.Context, node *waBinary.Node) {
	for _, child := range node.GetChildren() {
		if child.Tag != "update" {
			continue
		}
		mnd := events.MexNotificationData{
			Timestamp: node.AttrGetter().OptionalUnixTime("t"),
			OpName:    child.AttrGetter().OptionalString("op_name"),
		}
		childData, ok := child.Content.([]byte)
		if !ok {
			continue
		}
		if mnd.OpName == "NotificationGroupLimitSharingPropertyUpdate" {
			evt, err := parseGroupLimitSharingMexNotification(node.AttrGetter().OptionalJIDOrEmpty("from"), mnd, childData)
			if err != nil {
				cli.Log.Errorf("Failed to parse group limit sharing mex notification: %v", err)
				continue
			}
			cli.dispatchEvent(evt)
			continue
		}
		var wrapper mexNotificationWrapper
		err := json.Unmarshal(childData, &wrapper)
		if err != nil {
			cli.Log.Errorf("Failed to unmarshal JSON in mex event: %v", err)
			continue
		}
		switch {
		case wrapper.Data.Join != nil:
			wrapper.Data.Join.Mex = mnd
			cli.dispatchEvent(wrapper.Data.Join)
		case wrapper.Data.Leave != nil:
			wrapper.Data.Leave.Mex = mnd
			cli.dispatchEvent(wrapper.Data.Leave)
		case wrapper.Data.MuteChange != nil:
			wrapper.Data.MuteChange.Mex = mnd
			cli.dispatchEvent(wrapper.Data.MuteChange)
		case wrapper.Data.UserSettingChange != nil:
			evt := wrapper.Data.UserSettingChange
			if evt.ID.IsEmpty() || evt.Setting.Type == "" || evt.Setting.Value == "" {
				cli.Log.Warnf("Ignoring incomplete newsletter user setting notification")
				continue
			}
			evt.Mex = mnd
			cli.dispatchEvent(evt)
		case wrapper.Data.StateChange != nil:
			evt := wrapper.Data.StateChange
			if evt.ID.IsEmpty() || evt.State.Type == "" {
				cli.Log.Warnf("Ignoring incomplete newsletter state change notification")
				continue
			}
			evt.Mex = mnd
			cli.dispatchEvent(evt)
		case wrapper.Data.MetadataUpdate != nil:
			evt := wrapper.Data.MetadataUpdate
			if evt.ID.IsEmpty() {
				cli.Log.Warnf("Ignoring newsletter metadata update notification without id")
				continue
			}
			evt.Mex = mnd
			cli.dispatchEvent(evt)
		case wrapper.Data.AdminMetadataUpdate != nil:
			evt := wrapper.Data.AdminMetadataUpdate
			if evt.ID.IsEmpty() {
				cli.Log.Warnf("Ignoring newsletter admin metadata update notification without id")
				continue
			}
			evt.Mex = mnd
			cli.dispatchEvent(evt)
		case wrapper.Data.OwnerMetadataUpdate != nil:
			evt := wrapper.Data.OwnerMetadataUpdate
			if evt.ID.IsEmpty() || evt.ThreadMeta == nil {
				cli.Log.Warnf("Ignoring incomplete newsletter owner metadata update notification")
				continue
			}
			evt.Mex = mnd
			cli.dispatchEvent(evt)
		case wrapper.Data.AdminPromote != nil:
			evt := wrapper.Data.AdminPromote
			if evt.ID.IsEmpty() || evt.User.ID.IsEmpty() || evt.UserNewRole == "" {
				cli.Log.Warnf("Ignoring incomplete newsletter admin promote notification")
				continue
			}
			evt.Mex = mnd
			cli.dispatchEvent(evt)
		case wrapper.Data.AdminDemote != nil:
			evt := wrapper.Data.AdminDemote
			if evt.ID.IsEmpty() || evt.User.ID.IsEmpty() || evt.UserNewRole == "" {
				cli.Log.Warnf("Ignoring incomplete newsletter admin demote notification")
				continue
			}
			evt.Mex = mnd
			cli.dispatchEvent(evt)
		case wrapper.Data.AdminInviteRevoke != nil:
			evt := wrapper.Data.AdminInviteRevoke
			if evt.ID.IsEmpty() || evt.Actor.ID.IsEmpty() || evt.User.ID.IsEmpty() {
				cli.Log.Warnf("Ignoring incomplete newsletter admin invite revoke notification")
				continue
			}
			evt.Mex = mnd
			cli.dispatchEvent(evt)
		case wrapper.Data.AdminProfileReplace != nil:
			evt := wrapper.Data.AdminProfileReplace
			if evt.ID.IsEmpty() || evt.AdminProfile == nil || evt.AdminProfile.ID == "" || evt.AdminProfile.Name == "" {
				cli.Log.Warnf("Ignoring incomplete newsletter admin profile replace notification")
				continue
			}
			evt.Mex = mnd
			cli.dispatchEvent(evt)
		case wrapper.Data.BlockUser != nil:
			evt := wrapper.Data.BlockUser
			if evt.ID.IsEmpty() || evt.ServerID <= 0 || evt.ResponseServerID <= 0 {
				cli.Log.Warnf("Ignoring incomplete newsletter block user notification")
				continue
			}
			evt.Mex = mnd
			cli.dispatchEvent(evt)
		case wrapper.Data.Milestone != nil:
			wrapper.Data.Milestone.Mex = mnd
			cli.dispatchEvent(wrapper.Data.Milestone)
		case wrapper.Data.AIContentUpdate != nil:
			wrapper.Data.AIContentUpdate.Mex = mnd
			cli.dispatchEvent(wrapper.Data.AIContentUpdate)
		case wrapper.Data.PaidPartnershipUpdate != nil:
			wrapper.Data.PaidPartnershipUpdate.Mex = mnd
			cli.dispatchEvent(wrapper.Data.PaidPartnershipUpdate)
		case wrapper.Data.QuestionResponseStateChange != nil:
			wrapper.Data.QuestionResponseStateChange.Mex = mnd
			cli.dispatchEvent(wrapper.Data.QuestionResponseStateChange)
		case wrapper.Data.NotifyAccountReachoutTimelock != nil:
			wrapper.Data.NotifyAccountReachoutTimelock.Mex = mnd
			cli.dispatchEvent(wrapper.Data.NotifyAccountReachoutTimelock)
		case wrapper.Data.CommunityOwnerUpdate != nil:
			if evt, ok := parseCommunityOwnerUpdateNotification(wrapper.Data.CommunityOwnerUpdate, mnd); ok {
				cli.dispatchEvent(evt)
			} else {
				cli.Log.Warnf("Ignoring malformed community owner update mex notification")
			}
		case wrapper.Data.EventInvite != nil:
			wrapper.Data.EventInvite.Mex = mnd
			cli.dispatchEvent(wrapper.Data.EventInvite)
		case wrapper.Data.EventUpdate != nil:
			wrapper.Data.EventUpdate.Mex = mnd
			cli.dispatchEvent(wrapper.Data.EventUpdate)
		case wrapper.Data.EventRSVP != nil:
			wrapper.Data.EventRSVP.Mex = mnd
			cli.dispatchEvent(wrapper.Data.EventRSVP)
		case wrapper.Data.EventDelete != nil:
			wrapper.Data.EventDelete.Mex = mnd
			cli.dispatchEvent(wrapper.Data.EventDelete)
		case wrapper.Data.EventReminder != nil:
			wrapper.Data.EventReminder.Mex = mnd
			cli.dispatchEvent(wrapper.Data.EventReminder)
		case wrapper.Data.EventInviteRemove != nil:
			wrapper.Data.EventInviteRemove.Mex = mnd
			cli.dispatchEvent(wrapper.Data.EventInviteRemove)
		case wrapper.Data.EventGuestJoinedWA != nil:
			wrapper.Data.EventGuestJoinedWA.Mex = mnd
			cli.dispatchEvent(wrapper.Data.EventGuestJoinedWA)
		case wrapper.Data.EventHostPushNamePublish != nil:
			wrapper.Data.EventHostPushNamePublish.Mex = mnd
			cli.dispatchEvent(wrapper.Data.EventHostPushNamePublish)
		case wrapper.Data.ScheduledMessagePost != nil:
			wrapper.Data.ScheduledMessagePost.Mex = mnd
			cli.dispatchEvent(wrapper.Data.ScheduledMessagePost)
		case wrapper.Data.ScheduledMessageReveal != nil:
			wrapper.Data.ScheduledMessageReveal.Mex = mnd
			cli.dispatchEvent(wrapper.Data.ScheduledMessageReveal)
		case wrapper.Data.TextStatusUpdate != nil:
			if mnd.OpName != "" && mnd.OpName != "TextStatusUpdateNotification" {
				cli.Log.Warnf("Ignoring text status update payload under unexpected op_name %q", mnd.OpName)
				continue
			}
			parsed, err := parseTextStatusRecord(wrapper.Data.TextStatusUpdate)
			if err != nil {
				cli.Log.Warnf("Ignoring malformed text status update notification: %v", err)
				continue
			}
			cli.dispatchEvent(&events.TextStatusUpdate{
				Mex:        mnd,
				TextStatus: parsed,
			})
		case wrapper.Data.TextStatusSideSub != nil:
			if mnd.OpName != "" && mnd.OpName != "TextStatusUpdateNotificationSideSub" {
				cli.Log.Warnf("Ignoring text status side-sub payload under unexpected op_name %q", mnd.OpName)
				continue
			}
			if wrapper.Data.TextStatusSideSub.Hash == "" {
				cli.Log.Warnf("Ignoring text status side-sub notification with empty hash")
				continue
			}
			cli.dispatchEvent(&events.TextStatusSideSubUpdate{
				Mex:  mnd,
				Hash: wrapper.Data.TextStatusSideSub.Hash,
			})
		}
	}
}

func (cli *Client) handleStatusNotification(ctx context.Context, node *waBinary.Node) {
	ag := node.AttrGetter()
	child, found := node.GetOptionalChildByTag("set")
	if !found {
		cli.Log.Debugf("Status notifcation did not contain child with tag 'set'")
		return
	}
	status, ok := child.Content.([]byte)
	if !ok {
		cli.Log.Warnf("Set status notification has unexpected content (%T)", child.Content)
		return
	}
	cli.dispatchEvent(&events.UserAbout{
		JID:       ag.JID("from"),
		Timestamp: ag.UnixTime("t"),
		Status:    string(status),
	})
}

func (cli *Client) handleNotification(ctx context.Context, node *waBinary.Node) {
	if cli.deferServerABProps(ctx, node, func() { cli.sendAck(ctx, node, 0) }) {
		return
	}
	if node.AttrGetter().OptionalString("type") == "link_code_companion_reg" {
		cli.handleCodePairNotificationStanza(ctx, node)
		return
	}
	var cancelled bool
	defer cli.maybeDeferredAck(ctx, node)(&cancelled)
	ag := node.AttrGetter()
	notifType := ag.String("type")
	if !ag.OK() {
		return
	}
	switch notifType {
	case "encrypt":
		go cli.handleEncryptNotification(ctx, node)
	case "server_sync":
		if cli.SynchronousAck {
			cancelled = !cli.handleAppStateNotification(ctx, node)
		} else {
			go cli.handleAppStateNotification(ctx, node)
		}
	case "account_sync":
		go cli.handleAccountSyncNotification(ctx, node)
	case "devices":
		cli.handleDeviceNotification(ctx, node)
	case "fbid:devices":
		cli.handleFBDeviceNotification(ctx, node)
	case "w:gp2":
		evt, lidPairs, redactedPhones, usernames, err := cli.parseGroupNotificationWithUsernames(node)
		if err != nil {
			cli.Log.Errorf("Failed to parse group notification: %v", err)
		} else {
			err = cli.Store.LIDs.PutManyLIDMappings(ctx, lidPairs)
			if err != nil {
				cli.Log.Errorf("Failed to store LID mappings from group notification: %v", err)
			}
			err = cli.Store.Contacts.PutManyRedactedPhones(ctx, redactedPhones)
			if err != nil {
				cli.Log.Warnf("Failed to store redacted phones from group notification: %v", err)
			}
			cli.storeContactUsernamesBestEffort(ctx, usernames)
			cancelled = cli.dispatchEvent(evt)
		}
	case "picture":
		cli.handlePictureNotification(ctx, node)
	case "mediaretry":
		cli.handleMediaRetryNotification(ctx, node)
	case "privacy_token":
		cli.handlePrivacyTokenNotification(ctx, node)
	case "newsletter":
		cli.handleNewsletterNotification(ctx, node)
	case "mex":
		cli.handleMexNotification(ctx, node)
	case "status":
		cli.handleStatusNotification(ctx, node)
	case "passkey_prologue_request":
		cli.handlePasskeyNotification(ctx, node)
	case "business":
		cli.handleQueuedBusinessCatalogNotification(node)
	case "crsc_continuation":
		go cli.tryHandlePasskeyContinuationNotification(ctx, node)
	case "companion_reg_refresh":
		_, refresh := node.GetOptionalChildByTag("companion_reg_refresh")
		_, rotateQR := node.GetOptionalChildByTag("pair-device-rotate-qr")
		if refresh || rotateQR {
			cli.rotateADVSecret(ctx)
		} else {
			cli.Log.Debugf("Unrecognized companion reg refresh notification: %s", node)
		}
	// Other types: disappearing_mode, server, status, pay, psa
	default:
		cli.Log.Debugf("Unhandled notification with type %s", notifType)
	}
}

// Only the server/abprops notification takes this path. In-flight duplicate
// IDs share the task and ack. A later redelivery may start a fresh task.
func (cli *Client) deferServerABProps(ctx context.Context, node *waBinary.Node, ack func()) bool {
	if cli.ServerABPropsSync == nil || node == nil || node.Tag != "notification" || node.Attrs["type"] != "server" {
		return false
	}
	if _, ok := node.GetOptionalChildByTag("abprops"); !ok {
		return false
	}
	ag := node.AttrGetter()
	id := ag.String("id")
	from := ag.JID("from")
	if !ag.OK() || id == "" || from.IsEmpty() {
		return false
	}
	key := from.String() + "/" + id
	cli.serverABPropsMu.Lock()
	if cli.serverABPropsPending == nil {
		cli.serverABPropsPending = make(map[string]struct{})
	}
	if _, exists := cli.serverABPropsPending[key]; exists {
		cli.serverABPropsMu.Unlock()
		return true
	}
	if len(cli.serverABPropsPending) >= 256 {
		cli.serverABPropsMu.Unlock()
		return true
	}
	cli.serverABPropsPending[key] = struct{}{}
	cli.serverABPropsMu.Unlock()
	go func() {
		// Allow three 30-second attempts, two retry waits and durable completion.
		taskCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		defer func() {
			cli.serverABPropsMu.Lock()
			delete(cli.serverABPropsPending, key)
			cli.serverABPropsMu.Unlock()
		}()
		if ctx.Err() != nil {
			return
		}
		if err := cli.ServerABPropsSync(taskCtx); err == nil && taskCtx.Err() == nil {
			ack()
		}
	}()
	return true
}
