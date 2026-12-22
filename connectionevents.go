// Copyright (c) 2021 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"math"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

func (cli *Client) handleStreamError(ctx context.Context, node *waBinary.Node) {
	cli.isLoggedIn.Store(false)
	cli.clearResponseWaiters(node)
	code, _ := node.Attrs["code"].(string)
	conflict, hasConflict := node.GetOptionalChildByTag("conflict")
	conflictType := conflict.AttrGetter().OptionalString("type")
	switch {
	case hasConflict && conflictType == "replaced":
		cli.expectDisconnect()
		cli.Log.Infof("Got replaced stream error, sending StreamReplaced event")
		go cli.dispatchConnectionEvent(ctx, &events.StreamReplaced{})
	case hasConflict && conflictType != "":
		cli.expectDisconnect()
		cli.Log.Infof("Got %s conflict stream error, sending LoggedOut event and deleting session", conflictType)
		go cli.dispatchConnectionEvent(ctx, &events.LoggedOut{OnConnect: false, Reason: events.ConnectFailureLoggedOut})
		err := cli.Store.Delete(ctx)
		if err != nil {
			cli.Log.Warnf("Failed to delete store after %s conflict error: %v", conflictType, err)
		}
	case hasConflict:
		cli.Log.Errorf("Unknown stream error: %s", node)
		go cli.dispatchEvent(&events.StreamError{Code: code, Raw: node})
	case code == "515":
		if cli.DisableLoginAutoReconnect {
			cli.Log.Infof("Got 515 code, but login autoreconnect is disabled, not reconnecting")
			cli.dispatchEvent(&events.ManualLoginReconnect{})
			return
		}
		cli.Log.Infof("Got 515 code, reconnecting...")
		go func() {
			cli.Disconnect()
			err := cli.connect(ctx)
			if err != nil {
				cli.Log.Errorf("Failed to reconnect after 515 code: %v", err)
			}
		}()
	case code == "516":
		cli.expectDisconnect()
		cli.Log.Infof("Got 516 stream error, sending LoggedOut event and deleting session")
		go cli.dispatchConnectionEvent(ctx, &events.LoggedOut{OnConnect: false, Reason: events.ConnectFailureLoggedOut})
		err := cli.Store.Delete(ctx)
		if err != nil {
			cli.Log.Warnf("Failed to delete store after 516 error: %v", err)
		}
	case code == "503":
		// This seems to happen when the server wants to restart or something.
		// The disconnection will be emitted as an events.Disconnected and then the auto-reconnect will do its thing.
		cli.Log.Warnf("Got 503 stream error, assuming automatic reconnect will handle it")
	case code == events.ConnectFailureCATInvalid.NumberString() || code == events.ConnectFailureCATExpired.NumberString():
		cli.Log.Infof("Got %s stream error, refreshing CAT before reconnecting...", code)
		cli.socketLock.RLock()
		defer cli.socketLock.RUnlock()
		cli.refreshCAT(ctx)
	default:
		cli.Log.Errorf("Unknown stream error: %s", node)
		go cli.dispatchEvent(&events.StreamError{Code: code, Raw: node})
	}
}

func (cli *Client) handleIB(ctx context.Context, node *waBinary.Node) {
	children := node.GetChildren()
	for _, child := range children {
		ag := child.AttrGetter()
		switch child.Tag {
		case "downgrade_webclient":
			go cli.dispatchEvent(&events.QRScannedWithoutMultidevice{})
		case "offline_preview":
			cli.startOfflineSync()
			cli.beginOfflineDelivery()
			cli.dispatchEvent(&events.OfflineSyncPreview{
				Total:          ag.Int("count"),
				AppDataChanges: ag.Int("appdata"),
				Messages:       ag.Int("message"),
				Notifications:  ag.Int("notification"),
				Receipts:       ag.Int("receipt"),
			})
		case "offline":
			cli.finishOfflineSync()
			cli.endOfflineDelivery()
			cli.dispatchEvent(&events.OfflineSyncCompleted{
				Count: ag.Int("count"),
			})
		case "dirty":
			//ts := ag.UnixTime("timestamp")
			//typ := ag.String("type") // account_sync
			//go func() {
			//	err := cli.MarkNotDirty(ctx, typ, ts)
			//	zerolog.Ctx(ctx).Debug().Err(err).Msg("Marked dirty item as clean")
			//}()
		}
	}
}

func (cli *Client) handleConnectFailure(ctx context.Context, node *waBinary.Node) {
	ag := node.AttrGetter()
	reason := events.ConnectFailureReason(ag.Int("reason"))
	message := ag.OptionalString("message")
	location := ag.OptionalString("location")
	logoutHeader := ag.OptionalString("logout_message_header")
	logoutSubtext := ag.OptionalString("logout_message_subtext")
	logoutLocale := ag.OptionalString("logout_message_locale")
	logoutIcon := ag.OptionalString("logout_icon")
	violationReason := ag.OptionalString("violation_reason")
	appealToken := ag.OptionalString("appeal_token")
	ageCollection := ag.OptionalString("age_collection")
	regInfo := ag.OptionalString("reg_info")
	scope := ag.OptionalString("scope")
	isEU := ag.OptionalString("is_eu") == "true"
	willAutoReconnect := true
	switch {
	default:
		// By default, expect a disconnect (i.e. prevent auto-reconnect)
		cli.expectDisconnect()
		willAutoReconnect = false
	case reason == events.ConnectFailureServiceUnavailable || reason == events.ConnectFailureInternalServerError:
		// Auto-reconnect for 503s
	case reason == events.ConnectFailureCATInvalid || reason == events.ConnectFailureCATExpired:
		// Auto-reconnect when rotating CAT, lock socket to ensure refresh goes through before reconnect
		cli.socketLock.RLock()
		defer cli.socketLock.RUnlock()
	}
	if reason == 403 {
		cli.Log.Debugf(
			"Message for 403 connect failure: %s / %s",
			logoutHeader,
			logoutSubtext,
		)
	}
	if reason.IsLoggedOut() {
		cli.Log.Infof("Got %s connect failure, sending LoggedOut event and deleting session", reason)
		go cli.dispatchConnectionEvent(ctx, &events.LoggedOut{
			OnConnect:                           true,
			Reason:                              reason,
			Location:                            location,
			LogoutMessageHeader:                 logoutHeader,
			LogoutMessageSubtext:                logoutSubtext,
			LogoutMessageLocale:                 logoutLocale,
			LogoutIcon:                          logoutIcon,
			LogoutMainButtonText:                ag.OptionalString("logout_main_button_text"),
			LogoutMainButtonURL:                 ag.OptionalString("logout_main_button_url"),
			LogoutSecondaryButtonText:           ag.OptionalString("logout_secondary_button_text"),
			LogoutSecondaryButtonURL:            ag.OptionalString("logout_secondary_button_url"),
			LogoutSecondaryButtonCHEntrypointID: ag.OptionalString("logout_secondary_button_ch_entrypoint_id"),
			ViolationReason:                     violationReason,
			AppealToken:                         appealToken,
			AgeCollection:                       ageCollection,
			RegInfo:                             regInfo,
			Scope:                               scope,
			IsEU:                                isEU,
		})
		err := cli.Store.Delete(ctx)
		if err != nil {
			cli.Log.Warnf("Failed to delete store after %d failure: %v", int(reason), err)
		}
	} else if reason == events.ConnectFailureTempBanned {
		cli.Log.Warnf("Temporary ban connect failure: %s", node)
		go cli.dispatchEvent(&events.TemporaryBan{
			Code:     events.TempBanReason(ag.OptionalInt("code")),
			Expire:   optionalNonNegDurationSeconds(ag, "expire"),
			Message:  message,
			URL:      ag.OptionalString("url"),
			Location: location,
		})
	} else if reason == events.ConnectFailureClientOutdated {
		cli.Log.Errorf("Client outdated (405) connect failure (client version: %s)", store.GetWAVersion().String())
		go cli.dispatchEvent(&events.ClientOutdated{})
	} else if reason == events.ConnectFailureCATInvalid || reason == events.ConnectFailureCATExpired {
		cli.Log.Infof("Got %d/%s connect failure, refreshing CAT before reconnecting...", int(reason), message)
		cli.refreshCAT(ctx)
	} else if willAutoReconnect {
		cli.Log.Warnf("Got %d/%s connect failure, assuming automatic reconnect will handle it", int(reason), message)
	} else {
		cli.Log.Warnf("Unknown connect failure: %s", node)
		ts, _ := optionalNonNegUnixTime(ag, "t")
		go cli.dispatchEvent(&events.ConnectFailure{
			Reason:          reason,
			Message:         message,
			Raw:             node,
			Location:        location,
			Code:            ag.OptionalString("code"),
			URL:             ag.OptionalString("url"),
			Expire:          optionalNonNegDurationSeconds(ag, "expire"),
			Retry:           optionalNonNegDurationSeconds(ag, "retry"),
			Timestamp:       ts,
			HasOffline:      ag.OptionalString("has_offline") == "true",
			LogoutIcon:      logoutIcon,
			ViolationReason: violationReason,
			AppealToken:     appealToken,
			AgeCollection:   ageCollection,
			RegInfo:         regInfo,
			Scope:           scope,
			IsEU:            isEU,
		})
	}
}

func (cli *Client) refreshCAT(ctx context.Context) {
	err := ErrCATRefreshUnavailable
	if cli.RefreshCAT != nil {
		err = cli.RefreshCAT(ctx)
	}
	if err != nil {
		cli.Log.Errorf("Failed to refresh CAT: %v", err)
		cli.expectDisconnect()
		go cli.dispatchConnectionEvent(ctx, &events.CATRefreshError{Error: err})
	}
}

func (cli *Client) handleConnectSuccess(ctx context.Context, node *waBinary.Node) {
	if !cli.paired.Load() {
		cli.Log.Warnf("Received connect success without pairing, ignoring")
		return
	}
	cli.Log.Infof("Successfully authenticated")
	cli.LastSuccessfulConnect = time.Now()
	cli.AutoReconnectErrors = 0
	cli.isLoggedIn.Store(true)
	ag := node.AttrGetter()
	nodeLID := ag.OptionalJIDOrEmpty("lid")
	serverTime, hasServerTime := optionalNonNegUnixTime(ag, "t")
	if hasServerTime && !serverTime.IsZero() {
		cli.serverTimeOffset.Store(int64(serverTime.Sub(time.Now().Round(time.Second))))
	}
	creationTime, _ := optionalNonNegUnixTime(ag, "creation")
	connectedEvt := &events.Connected{
		Timestamp:    serverTime,
		Location:     ag.OptionalString("location"),
		DisplayName:  ag.OptionalString("display_name"),
		Props:        optionalIntRange(ag, "props", 0, math.MaxInt),
		ABProps:      optionalIntRange(ag, "abprops", 0, math.MaxInt),
		GroupABProps: optionalIntRange(ag, "group_abprops", 0, math.MaxInt),
		ShardCount:   optionalIntRange(ag, "shard_count", 0, 65535),
		Creation:     creationTime,
		ISO:          ag.OptionalString("iso"),
		CC:           ag.OptionalString("cc"),
		MCEPVersion:  optionalIntRange(ag, "mc_ep_version", 0, math.MaxInt),
	}

	if !cli.Store.LID.IsEmpty() && !nodeLID.IsEmpty() && cli.Store.LID != nodeLID {
		// This should probably never happen, but check just in case.
		cli.Log.Warnf("Stored LID doesn't match one in connect success: %s != %s", cli.Store.LID, nodeLID)
		cli.Store.LID = types.EmptyJID
	}
	if cli.Store.LID.IsEmpty() && !nodeLID.IsEmpty() {
		cli.Store.LID = nodeLID
		err := cli.Store.Save(ctx)
		if err != nil {
			cli.Log.Warnf("Failed to save device after updating LID: %v", err)
		} else {
			cli.Log.Infof("Updated LID to %s", cli.Store.LID)
		}
		cli.StoreLIDPNMapping(ctx, cli.Store.GetLID(), cli.Store.GetJID())
	}
	cli.deleteExpiredPrivacyTokens()
	go func() {
		if dbCount, err := cli.Store.PreKeys.UploadedPreKeyCount(ctx); err != nil {
			cli.Log.Errorf("Failed to get number of prekeys in database: %v", err)
		} else if serverCount, err := cli.getServerPreKeyCount(ctx); err != nil {
			cli.Log.Warnf("Failed to get number of prekeys on server: %v", err)
		} else {
			cli.Log.Debugf("Database has %d prekeys, server says we have %d", dbCount, serverCount)
			if serverCount < MinPreKeyCount || dbCount < MinPreKeyCount {
				cli.uploadPreKeysWith(ctx, preKeyUploadOptions{initial: dbCount == 0 && serverCount == 0, skipPQ: true})
				sc, _ := cli.getServerPreKeyCount(ctx)
				cli.Log.Debugf("Prekey count after upload: %d", sc)
			}
		}
		// WhatsApp Web sends `passive: false` in the login payload itself
		// (WAWebGetClientPayloadForLogin.js:14-19) and never sends this IQ.
		// A client that logs in passive and then immediately asks to become
		// active does something no real page does, so a caller that already
		// carries the right value in its payload turns this off.
		if !cli.DisablePostConnectPassiveIQ {
			err := cli.SetPassive(ctx, false)
			if err != nil {
				cli.Log.Warnf("Failed to send post-connect passive IQ: %v", err)
			}
		}
		cli.dispatchConnectionEvent(ctx, connectedEvt)
		cli.closeSocketWaitChan()
		// WAWebRegisterPassiveTasks runs the PQ upload after the classic one.
		// It can take several round trips, so it runs after the client reports
		// itself connected.
		go func() {
			if err := cli.EnsurePQPreKeys(ctx); err != nil {
				cli.Log.Warnf("Failed to upload PQ prekeys: %v", err)
			}
		}()
		if cli.UnifiedSessionInterval > 0 {
			cli.sendUnifiedSession(true)
		}
	}()
}

// SetPassive tells the WhatsApp server whether this device is passive or not.
//
// This seems to mostly affect whether the device receives certain events.
// By default, whatsmeow will automatically do SetPassive(false) after connecting.
func (cli *Client) SetPassive(ctx context.Context, passive bool) error {
	tag := "active"
	if passive {
		tag = "passive"
	}
	_, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "passive",
		Type:      "set",
		To:        types.ServerJID,
		Content:   []waBinary.Node{{Tag: tag}},
	})
	if err != nil {
		return err
	}
	return nil
}

func optionalIntRange(ag *waBinary.AttrUtility, key string, min, max int64) int {
	val, ok := ag.GetInt64(key, false)
	if !ok || val < min || val > max || int64(int(val)) != val {
		return 0
	}
	return int(val)
}

func optionalNonNegUnixTime(ag *waBinary.AttrUtility, key string) (time.Time, bool) {
	val, ok := ag.GetInt64(key, false)
	if !ok || val < 0 {
		return time.Time{}, false
	}
	if val == 0 {
		return time.Time{}, true
	}
	return time.Unix(val, 0), true
}

func optionalNonNegDurationSeconds(ag *waBinary.AttrUtility, key string) time.Duration {
	val, ok := ag.GetInt64(key, false)
	if !ok || val <= 0 || val > math.MaxInt64/int64(time.Second) {
		return 0
	}
	return time.Duration(val) * time.Second
}
