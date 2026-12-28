// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"fmt"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

// GetAccountDisclosures gets the policy notices that WhatsApp has for the account and how far the user is with each.
//
// This only reads them. It doesn't mark a notice as seen or accepted.
func (cli *Client) GetAccountDisclosures(ctx context.Context) ([]types.AccountDisclosure, error) {
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "tos",
		Type:      iqGet,
		To:        types.ServerJID,
		Content: []waBinary.Node{{
			Tag:   "get_user_disclosures",
			Attrs: waBinary.Attrs{"t": time.Now().Unix()},
		}},
	})
	if err != nil {
		return nil, err
	}
	var disclosures []types.AccountDisclosure
	for _, child := range resp.GetChildren() {
		if child.Tag != "notice" {
			continue
		}
		ag := child.AttrGetter()
		disclosures = append(disclosures, types.AccountDisclosure{
			ID:        ag.Int64("id"),
			Version:   ag.Int64("version"),
			Type:      ag.Int64("type"),
			Stage:     ag.Int64("stage"),
			Timestamp: ag.UnixTime("t"),
		})
		if !ag.OK() {
			return nil, fmt.Errorf("failed to parse account disclosure: %w", ag.Error())
		}
	}
	return disclosures, nil
}

func (cli *Client) handleAccountNoticeNotification(node *waBinary.Node) {
	ag := node.AttrGetter()
	evt := events.AccountNotice{
		ID:        ag.String("id"),
		Stage:     ag.OptionalString("stage"),
		Version:   ag.OptionalString("version"),
		Timestamp: ag.UnixTime("t"),
	}
	if !ag.OK() {
		cli.Log.Warnf("Ignoring account notice with unexpected attributes: %v", ag.Error())
		return
	}
	cli.dispatchEvent(&evt)
}

func (cli *Client) handleAccountTOSNotification(node *waBinary.Node, ts time.Time) {
	evt := events.AccountTOS{Timestamp: ts}
	for _, child := range node.GetChildrenByTag("notice") {
		ag := child.AttrGetter()
		notice := events.AccountTOSNotice{ID: ag.String("id"), State: ag.OptionalString("state")}
		if !ag.OK() {
			cli.Log.Warnf("Ignoring terms of service notice with unexpected attributes: %v", ag.Error())
			continue
		}
		evt.Notices = append(evt.Notices, notice)
	}
	if len(evt.Notices) > 0 {
		cli.dispatchEvent(&evt)
	}
}
