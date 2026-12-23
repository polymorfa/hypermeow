// Copyright (c) 2026 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/google/uuid"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

const (
	queryGetOwnUsername    = "25347099718279209"
	queryCheckUsername     = "26122779627399568"
	mutationSetUsername    = "25757341163897635"
	mutationSetUsernameKey = "9749436995157074"
)

var usernameKeyRegex = regexp.MustCompile(`^([0-9]{4}|[A-Z0-9]{6})$`)

// ResolveUsername finds the LID of the user with the given username. A leading @ is ignored.
//
// If the user has a username key, it must be given. Otherwise, the result has KeyRequired set.
func (cli *Client) ResolveUsername(ctx context.Context, username, key string) (result types.UsernameResolution, err error) {
	username = strings.TrimPrefix(strings.TrimSpace(username), "@")
	if len(username) < 3 || len(username) > 35 {
		return result, fmt.Errorf("username must contain 3 to 35 characters")
	} else if key != "" && !usernameKeyRegex.MatchString(key) {
		return result, ErrInvalidUsernameKey
	}
	list, err := cli.usync(ctx, nil, "query", "interactive", []waBinary.Node{
		{Tag: "contact", Attrs: waBinary.Attrs{"addressing_mode": "lid"}},
		{Tag: "business", Content: []waBinary.Node{{Tag: "verified_name"}}},
	}, UsyncQueryExtras{Username: username, UsernameKey: key})
	var iqErr *IQError
	if errors.As(err, &iqErr) && iqErr.Code == 42901 {
		return result, wrapIQError(ErrUsernameKeyRequestorRateLimited, err)
	} else if iqErr != nil && iqErr.Code == 42902 {
		return result, wrapIQError(ErrUsernameKeyRequesteeRateLimited, err)
	} else if err != nil {
		return result, err
	}
	user, ok := list.GetOptionalChildByTag("user")
	contact := user.GetChildByTag("contact")
	contactAG := contact.AttrGetter()
	if !ok || contactAG.OptionalString("type") == "out" {
		return result, ErrUsernameNotFound
	}
	lid := user.AttrGetter().OptionalJIDOrEmpty("jid")
	if lid.IsEmpty() {
		result.KeyRequired = true
		return result, nil
	} else if lid.Server != types.HiddenUserServer {
		return result, fmt.Errorf("username resolved to non-LID JID %s", lid)
	}
	result.LID = lid.ToNonAD()
	result.Username = cmp.Or(contactAG.OptionalString("username"), username)
	cli.storeUsername(ctx, result.LID, result.Username)
	return result, nil
}

type usernameMexResult struct {
	Result      string   `json:"result"`
	Suggestions []string `json:"suggestions"`
}

type respUsernameMex struct {
	Get struct {
		Info types.OwnUsernameInfo `json:"username_info"`
	} `json:"xwa2_username_get"`
	Check  usernameMexResult `json:"xwa2_username_check"`
	Set    usernameMexResult `json:"xwa2_username_set"`
	SetKey usernameMexResult `json:"xwa2_username_pin_set"`
}

func (cli *Client) sendUsernameMexIQ(ctx context.Context, queryID string, variables map[string]any) (*respUsernameMex, error) {
	data, err := cli.sendMexIQ(ctx, queryID, variables)
	if err != nil {
		var gqlErr types.GraphQLError
		errors.As(err, &gqlErr)
		switch gqlErr.Extensions.ErrorCode {
		case 404:
			return nil, wrapIQError(ErrIQNotFound, err)
		case 40601:
			return nil, wrapIQError(ErrUsernameNotAvailable, err)
		case 40602:
			return nil, wrapIQError(ErrUsernameSetOverLimit, err)
		case 40603:
			return nil, wrapIQError(ErrUsernameChangeBlocked, err)
		}
		return nil, err
	}
	var resp respUsernameMex
	err = json.Unmarshal(data, &resp)
	if err != nil {
		return nil, fmt.Errorf("failed to parse username response: %w", err)
	}
	return &resp, nil
}

// GetOwnUsername gets the current user's username, username state and username key.
//
// If the user doesn't have a username, the returned struct is empty.
func (cli *Client) GetOwnUsername(ctx context.Context) (*types.OwnUsernameInfo, error) {
	resp, err := cli.sendUsernameMexIQ(ctx, queryGetOwnUsername, map[string]any{})
	if errors.Is(err, ErrIQNotFound) {
		return &types.OwnUsernameInfo{}, nil
	} else if err != nil {
		return nil, err
	}
	return &resp.Get.Info, nil
}

// NewUsernameSessionID generates a session ID for CheckUsernameAvailability and SetUsername.
// The same ID should be used for all the checks and the final set of one username change.
// If the session ID is empty, a new one is used for each call.
func NewUsernameSessionID() string {
	return uuid.NewString()
}

// CheckUsernameAvailability checks whether the current user can claim the given username.
// If not, the server may suggest similar usernames.
func (cli *Client) CheckUsernameAvailability(ctx context.Context, username, sessionID string) (*types.UsernameAvailability, error) {
	resp, err := cli.sendUsernameMexIQ(ctx, queryCheckUsername, map[string]any{
		"input":      username,
		"session_id": cmp.Or(sessionID, NewUsernameSessionID()),
		"source":     "USER_INPUT",
	})
	if err != nil {
		return nil, err
	}
	return &types.UsernameAvailability{
		Available:   resp.Check.Result == "SUCCESS",
		Suggestions: resp.Check.Suggestions,
	}, nil
}

// SetUsername sets the current user's username. An empty username removes it.
func (cli *Client) SetUsername(ctx context.Context, username, sessionID string) error {
	variables := map[string]any{}
	if username != "" {
		current, err := cli.GetOwnUsername(ctx)
		if err != nil {
			return fmt.Errorf("failed to get current username state: %w", err)
		}
		variables = map[string]any{
			"input":      username,
			"reserved":   current.State == types.UsernameStateReserved,
			"session_id": cmp.Or(sessionID, NewUsernameSessionID()),
			"source":     "USER_INPUT",
		}
	}
	resp, err := cli.sendUsernameMexIQ(ctx, mutationSetUsername, variables)
	if err != nil {
		return err
	} else if resp.Set.Result != "SUCCESS" {
		return fmt.Errorf("unexpected result %q when setting username", resp.Set.Result)
	}
	cli.putUsername(ctx, cli.getOwnLID(), username)
	return nil
}

// SetUsernameKey sets the key that others need to find the current user by username. An empty key removes it.
func (cli *Client) SetUsernameKey(ctx context.Context, key string) error {
	variables := map[string]any{}
	if key != "" {
		if !usernameKeyRegex.MatchString(key) {
			return ErrInvalidUsernameKey
		}
		variables["pin"] = key
	}
	resp, err := cli.sendUsernameMexIQ(ctx, mutationSetUsernameKey, variables)
	if err != nil {
		return err
	} else if resp.SetKey.Result != "SUCCESS" {
		return fmt.Errorf("unexpected result %q when setting username key", resp.SetKey.Result)
	}
	return nil
}
