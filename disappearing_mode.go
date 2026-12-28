// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"fmt"
	"math"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

// GetDefaultDisappearingTimer gets the disappearing message timer that the user has set for new chats.
//
// Use SetDefaultDisappearingTimer to change it.
func (cli *Client) GetDefaultDisappearingTimer(ctx context.Context) (*types.DefaultDisappearingTimer, error) {
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "disappearing_mode",
		Type:      iqGet,
		To:        types.ServerJID,
	})
	if err != nil {
		return nil, err
	}
	node, ok := resp.GetOptionalChildByTag("disappearing_mode")
	if !ok {
		return nil, &ElementMissingError{Tag: "disappearing_mode", In: "response to default disappearing timer query"}
	}
	return parseDefaultDisappearingTimer(&node)
}

func parseDefaultDisappearingTimer(node *waBinary.Node) (*types.DefaultDisappearingTimer, error) {
	ag := node.AttrGetter()
	seconds := ag.Int64("duration")
	setAt := ag.UnixTime("t")
	if !ag.OK() {
		return nil, fmt.Errorf("failed to parse default disappearing timer: %w", ag.Error())
	} else if seconds < 0 || seconds > math.MaxInt32 {
		return nil, fmt.Errorf("%w: %d seconds", ErrInvalidDisappearingTimer, seconds)
	}
	return &types.DefaultDisappearingTimer{Timer: time.Duration(seconds) * time.Second, SetAt: setAt}, nil
}

// handleDisappearingModeNotification handles a changed default timer. The notification contains either the new timer
// or an action, which means that it has to be fetched.
func (cli *Client) handleDisappearingModeNotification(ctx context.Context, node *waBinary.Node) {
	var timer *types.DefaultDisappearingTimer
	var err error
	if action, hasAction := node.AttrGetter().GetString("action", false); !hasAction {
		timer, err = parseDefaultDisappearingTimer(node)
	} else if action == "modify" {
		timer, err = cli.GetDefaultDisappearingTimer(ctx)
	} else {
		cli.Log.Debugf("Unhandled disappearing mode action %s", action)
		return
	}
	if err != nil {
		cli.Log.Warnf("Failed to get default disappearing timer after notification: %v", err)
		return
	}
	cli.dispatchEvent(&events.DefaultDisappearingTimer{DefaultDisappearingTimer: *timer})
}
