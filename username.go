// Copyright (c) 2026 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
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
	return result, nil
}
