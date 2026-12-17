// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/google/uuid"

	"github.com/polymorfa/hypermeow/mex"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

// Errors returned by the username functions. The server error is wrapped, so errors.Is works on both.
var (
	// ErrUsernameNotAvailable is returned by SetUsername if the username is taken or not allowed.
	ErrUsernameNotAvailable = errors.New("username is not available")
	// ErrUsernameSetOverLimit is returned by SetUsername if the username was changed too many times.
	ErrUsernameSetOverLimit = errors.New("username was changed too many times")
	// ErrUsernameChangeBlocked is returned by SetUsername if the account isn't allowed to change its username.
	ErrUsernameChangeBlocked = errors.New("username change is blocked")
	// ErrUsernameKeyRequestorRateLimited is returned by ResolveUsername if this account tried too many username keys.
	ErrUsernameKeyRequestorRateLimited = errors.New("too many username key attempts from this account")
	// ErrUsernameKeyRequesteeRateLimited is returned by ResolveUsername if the user's username key was tried too many times.
	ErrUsernameKeyRequesteeRateLimited = errors.New("too many username key attempts for that user")
)

var usernameErrorCodes = map[int]error{
	40601: ErrUsernameNotAvailable,
	40602: ErrUsernameSetOverLimit,
	40603: ErrUsernameChangeBlocked,
	42901: ErrUsernameKeyRequestorRateLimited,
	42902: ErrUsernameKeyRequesteeRateLimited,
}

// usernameKeyRegex is the default of WA Web's username_key_regex AB prop.
var usernameKeyRegex = regexp.MustCompile(`^([0-9]{4}|[A-Z0-9]{6})$`)

const usernameMexSuccess = "SUCCESS"

func wrapUsernameError(err error) error {
	var gqlErr types.GraphQLError
	if errors.As(err, &gqlErr) {
		if known, ok := usernameErrorCodes[gqlErr.Extensions.ErrorCode]; ok {
			return fmt.Errorf("%w: %w", known, err)
		}
	}
	return err
}

func (cli *Client) sendUsernameMex(ctx context.Context, operationName mex.OperationName, variables map[string]any) (json.RawMessage, error) {
	operation, ok := mex.Lookup(operationName)
	if !ok {
		return nil, fmt.Errorf("username MEX operation %q is not pinned", operationName)
	}
	data, err := cli.sendMexIQ(ctx, operation.DocumentID, variables)
	if err != nil {
		return data, fmt.Errorf("%s: %w", operationName, wrapUsernameError(err))
	}
	return data, nil
}

// NewUsernameSessionID returns a session ID for CheckUsernameAvailability and SetUsername.
// WhatsApp clients use one session ID for all the checks and the final set of one username change.
func NewUsernameSessionID() string {
	return uuid.NewString()
}

type respGetOwnUsername struct {
	Get *struct {
		Info *types.OwnUsernameInfo `json:"username_info"`
	} `json:"xwa2_username_get"`
}

// GetOwnUsername gets the current user's username, username state and username key (PIN).
//
// If the user doesn't have a username, the returned struct is empty.
func (cli *Client) GetOwnUsername(ctx context.Context) (*types.OwnUsernameInfo, error) {
	data, err := cli.sendUsernameMex(ctx, mex.GetUsername, map[string]any{})
	var gqlErr types.GraphQLError
	if errors.Is(err, ErrIQNotFound) || (errors.As(err, &gqlErr) && gqlErr.Extensions.ErrorCode == 404) {
		return &types.OwnUsernameInfo{}, nil
	} else if err != nil {
		return nil, err
	}
	var resp respGetOwnUsername
	if err = json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("failed to parse username response: %w", err)
	} else if resp.Get == nil || resp.Get.Info == nil {
		return &types.OwnUsernameInfo{}, nil
	}
	return resp.Get.Info, nil
}

type respCheckUsername struct {
	Check *struct {
		Result      string   `json:"result"`
		Suggestions []string `json:"suggestions"`
	} `json:"xwa2_username_check"`
}

// CheckUsernameAvailability checks whether the current user can claim the given username.
// If not, the server may suggest similar usernames.
//
// The session ID should come from NewUsernameSessionID and be passed to SetUsername too.
// If it's empty, a new one is generated.
func (cli *Client) CheckUsernameAvailability(ctx context.Context, username, sessionID string) (*types.UsernameAvailability, error) {
	if sessionID == "" {
		sessionID = NewUsernameSessionID()
	}
	data, err := cli.sendUsernameMex(ctx, mex.CheckUsernameAvailability, map[string]any{
		"input":      username,
		"session_id": sessionID,
		"source":     "USER_INPUT",
	})
	if err != nil {
		return nil, err
	}
	var resp respCheckUsername
	if err = json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("failed to parse username check response: %w", err)
	} else if resp.Check == nil {
		return nil, &ElementMissingError{Tag: "xwa2_username_check", In: "username check response"}
	}
	return &types.UsernameAvailability{
		Available:   resp.Check.Result == usernameMexSuccess,
		Suggestions: resp.Check.Suggestions,
	}, nil
}

func checkUsernameMexResult(data json.RawMessage, field string) error {
	var resp map[string]*struct {
		Result string `json:"result"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("failed to parse %s response: %w", field, err)
	} else if resp[field] == nil {
		return &ElementMissingError{Tag: field, In: "username response"}
	} else if resp[field].Result != usernameMexSuccess {
		return fmt.Errorf("%s returned %q", field, resp[field].Result)
	}
	return nil
}

// SetUsername sets the current user's username. An empty username removes it.
//
// The session ID should be the one used for CheckUsernameAvailability. If it's empty, a new one is generated.
// If the account has a reserved username, SetUsername claims it as reserved, like WhatsApp clients do.
func (cli *Client) SetUsername(ctx context.Context, username, sessionID string) error {
	variables := map[string]any{}
	if username != "" {
		current, err := cli.GetOwnUsername(ctx)
		if err != nil {
			return fmt.Errorf("failed to get current username state: %w", err)
		}
		if sessionID == "" {
			sessionID = NewUsernameSessionID()
		}
		variables = map[string]any{
			"input":      username,
			"reserved":   current.State == types.UsernameStateReserved,
			"session_id": sessionID,
			"source":     "USER_INPUT",
		}
	}
	data, err := cli.sendUsernameMex(ctx, mex.SetUsername, variables)
	if err != nil {
		return err
	}
	if err = checkUsernameMexResult(data, "xwa2_username_set"); err != nil {
		return err
	}
	if ownLID := cli.getOwnLID(); !ownLID.IsEmpty() {
		cli.storeContactUsernamesBestEffort(ctx, []store.ContactUsernameEntry{{JID: ownLID.ToNonAD(), Username: username}})
	}
	return nil
}

// SetUsernamePIN sets the username key (PIN) that others need to find the current user by username.
// An empty PIN removes it.
func (cli *Client) SetUsernamePIN(ctx context.Context, pin string) error {
	variables := map[string]any{}
	if pin != "" {
		if !usernameKeyRegex.MatchString(pin) {
			return fmt.Errorf("username key must be 4 digits or 6 uppercase letters and digits")
		}
		variables["pin"] = pin
	}
	data, err := cli.sendUsernameMex(ctx, mex.SetUsernamePIN, variables)
	if err != nil {
		return err
	}
	return checkUsernameMexResult(data, "xwa2_username_pin_set")
}

func usernameEntryForLID(entries []store.ContactUsernameEntry, jids []types.JID, username string) []store.ContactUsernameEntry {
	if username == "" {
		return entries
	}
	for _, jid := range jids {
		if jid.Server == types.HiddenUserServer {
			return append(entries, store.ContactUsernameEntry{JID: jid.ToNonAD(), Username: username})
		}
	}
	return entries
}

func (cli *Client) storeBlocklistUsernames(ctx context.Context, blocklist *types.Blocklist) {
	var entries []store.ContactUsernameEntry
	for _, item := range blocklist.Items {
		entries = usernameEntryForLID(entries, []types.JID{item.LID}, item.Username)
	}
	cli.storeContactUsernamesBestEffort(ctx, entries)
}

// messageSourceUsernames collects the usernames in a message source, keyed by LID.
func messageSourceUsernames(source *types.MessageSource) []store.ContactUsernameEntry {
	var entries []store.ContactUsernameEntry
	entries = usernameEntryForLID(entries, []types.JID{source.Sender, source.SenderAlt}, source.SenderUsername)
	if !source.IsGroup {
		entries = usernameEntryForLID(entries, []types.JID{source.Chat, source.RecipientAlt}, source.RecipientUsername)
	}
	for _, recipient := range source.BroadcastRecipients {
		entries = usernameEntryForLID(entries, []types.JID{recipient.LID}, recipient.Username)
	}
	return entries
}

func parseUsernameNotificationLID(raw string) (types.JID, error) {
	if raw == "" {
		return types.EmptyJID, fmt.Errorf("missing LID")
	}
	if !strings.ContainsRune(raw, '@') {
		return types.NewJID(raw, types.HiddenUserServer), nil
	}
	jid, err := types.ParseJID(raw)
	if err != nil {
		return types.EmptyJID, err
	} else if jid.Server != types.HiddenUserServer {
		return types.EmptyJID, fmt.Errorf("unexpected non-LID JID %s", jid)
	}
	return jid.ToNonAD(), nil
}

type usernameNotificationData struct {
	Set *struct {
		LID      string `json:"lid"`
		Username string `json:"username"`
	} `json:"xwa2_notify_username_on_change"`
	Delete *struct {
		LID         string `json:"lid"`
		DisplayName string `json:"display_name"`
	} `json:"xwa2_notify_username_delete"`
	SideSub *struct {
		Hash string `json:"hash"`
	} `json:"xwa2_notify_username_on_update_side_sub"`
	AccountSync *struct {
		LID  string `json:"lid_jid"`
		Info *struct {
			types.OwnUsernameInfo
			Context string `json:"context"`
		} `json:"username_info"`
	} `json:"xwa2_notify_wa_user"`
}

// handleUsernameMexNotification handles the username notifications in WA Web's WAWebUsernameMexNotificationHandlers.
// It returns false if the operation isn't a username notification.
func (cli *Client) handleUsernameMexNotification(ctx context.Context, mnd events.MexNotificationData, payload []byte) bool {
	switch mnd.OpName {
	case "UsernameSetNotification", "UsernameDeleteNotification", "UsernameUpdateNotification", "AccountSyncUsernameNotification":
	default:
		return false
	}
	var wrapper struct {
		Data *usernameNotificationData `json:"data"`
	}
	if err := json.Unmarshal(payload, &wrapper); err != nil {
		cli.Log.Warnf("Failed to parse %s notification: %v", mnd.OpName, err)
		return true
	} else if wrapper.Data == nil {
		cli.Log.Warnf("%s notification has no data", mnd.OpName)
		return true
	}
	data := wrapper.Data
	switch {
	case mnd.OpName == "UsernameSetNotification" && data.Set != nil:
		lid, err := parseUsernameNotificationLID(data.Set.LID)
		if err != nil {
			cli.Log.Warnf("Invalid LID in username set notification: %v", err)
			return true
		}
		cli.storeContactUsernamesBestEffort(ctx, []store.ContactUsernameEntry{{JID: lid, Username: data.Set.Username}})
		cli.dispatchEvent(&events.UsernameSet{Mex: mnd, LID: lid, Username: data.Set.Username})
	case mnd.OpName == "UsernameDeleteNotification" && data.Delete != nil:
		lid, err := parseUsernameNotificationLID(data.Delete.LID)
		if err != nil {
			cli.Log.Warnf("Invalid LID in username delete notification: %v", err)
			return true
		}
		cli.storeContactUsernamesBestEffort(ctx, []store.ContactUsernameEntry{{JID: lid}})
		cli.dispatchEvent(&events.UsernameDelete{Mex: mnd, LID: lid, DisplayName: data.Delete.DisplayName})
	case mnd.OpName == "UsernameUpdateNotification" && data.SideSub != nil:
		// This only carries a contact hash, which hypermeow doesn't index.
		cli.Log.Debugf("Received username update notification for contact hash %s", data.SideSub.Hash)
	case mnd.OpName == "AccountSyncUsernameNotification" && data.AccountSync != nil:
		cli.handleOwnUsernameNotification(ctx, mnd, data)
	default:
		cli.Log.Warnf("%s notification is missing its payload", mnd.OpName)
	}
	return true
}

func (cli *Client) handleOwnUsernameNotification(ctx context.Context, mnd events.MexNotificationData, data *usernameNotificationData) {
	sync := data.AccountSync
	if sync.LID == "" {
		cli.Log.Warnf("Own username notification has no LID")
		return
	}
	lid, err := parseUsernameNotificationLID(sync.LID)
	if err != nil {
		cli.Log.Warnf("Invalid LID in own username notification: %v", err)
		return
	} else if ownLID := cli.getOwnLID(); ownLID.IsEmpty() || lid != ownLID.ToNonAD() {
		cli.Log.Warnf("Ignoring own username notification for %s, which isn't our LID", lid)
		return
	}
	evt := &events.OwnUsernameUpdate{Mex: mnd, LID: lid}
	if sync.Info != nil {
		info := sync.Info.OwnUsernameInfo
		evt.Info = &info
		evt.Revoked = sync.Info.Context == "REVOKED"
		cli.storeContactUsernamesBestEffort(ctx, []store.ContactUsernameEntry{{JID: lid, Username: info.Username}})
	}
	cli.dispatchEvent(evt)
}
