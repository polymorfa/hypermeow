// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

// SetGroupNoFrequentlyForwarded controls whether frequently forwarded messages are blocked.
func (cli *Client) SetGroupNoFrequentlyForwarded(ctx context.Context, jid types.JID, blocked bool) error {
	if !isGroupJID(jid) {
		return fmt.Errorf("invalid group JID")
	}
	tag := "no_frequently_forwarded"
	if !blocked {
		tag = "frequently_forwarded_ok"
	}
	_, err := cli.sendGroupIQ(ctx, iqSet, jid, waBinary.Node{Tag: tag})
	return err
}

func parseGrowthLock(ag *waBinary.AttrUtility) (*types.GroupGrowthLock, error) {
	lock := &types.GroupGrowthLock{Locked: true, Type: ag.String("type"), Expiration: ag.UnixTime("expiration")}
	if !ag.OK() || lock.Type == "" || lock.Expiration.Unix() <= 0 {
		return nil, fmt.Errorf("invalid group growth lock")
	}
	return lock, nil
}

type groupPropertyUpdate struct {
	ID         string      `json:"id"`
	UpdateTime json.Number `json:"update_time"`
	UpdatedBy  *struct {
		ID     string `json:"id"`
		PN     string `json:"pn"`
		Notify string `json:"notify_name"`
	} `json:"updated_by"`
	Properties struct {
		Creation   *bool       `json:"allow_non_admin_sub_group_creation"`
		Hidden     *bool       `json:"hidden_group"`
		Safety     *bool       `json:"group_safety_check"`
		Link       string      `json:"member_link_mode"`
		History    string      `json:"member_share_group_history_mode"`
		Appeal     string      `json:"appeal_status"`
		AppealTime json.Number `json:"appeal_update_time"`
	} `json:"properties"`
}

func parseGroupProperty(op string, update *groupPropertyUpdate) (*events.GroupInfo, error) {
	jid, err := types.ParseJID(update.ID)
	if err != nil || !isGroupJID(jid) || jid.String() != update.ID {
		return nil, fmt.Errorf("invalid group property JID")
	}
	ms, err := update.UpdateTime.Int64()
	if err != nil || ms <= 0 || ms > 253402300799999 || update.UpdatedBy == nil {
		return nil, fmt.Errorf("invalid group property metadata")
	}
	author := update.UpdatedBy
	evt := &events.GroupInfo{JID: jid, Timestamp: time.UnixMilli(ms), Notify: author.Notify}
	if author.ID != "" {
		id, err := types.ParseJID(author.ID)
		if err != nil || !isGroupUser(id) || id.String() != author.ID {
			return nil, fmt.Errorf("invalid group property author")
		}
		evt.Sender = &id
	}
	if author.PN != "" {
		pn, err := types.ParseJID(author.PN)
		if err != nil || !isGroupUser(pn) || pn.Server != types.DefaultUserServer || pn.String() != author.PN {
			return nil, fmt.Errorf("invalid group property author phone")
		}
		evt.SenderPN = &pn
	}
	p := update.Properties
	switch op {
	case "NotificationGroupPropertyUpdate":
		if p.Creation != nil {
			evt.AllowNonAdminSubGroupCreation = p.Creation
			return evt, nil
		}
	case "NotificationGroupHiddenPropertyUpdate":
		if p.Hidden != nil {
			evt.HiddenGroup = p.Hidden
			return evt, nil
		}
	case "NotificationGroupSafetyCheckPropertyUpdate":
		if p.Safety != nil {
			evt.GroupSafetyCheck = p.Safety
			return evt, nil
		}
	case "NotificationGroupMemberLinkPropertyUpdate":
		if p.Link != "" {
			switch p.Link {
			case "ADMIN_LINK":
				p.Link = "admin_link"
			case "ALL_MEMBER_LINK":
				p.Link = "all_member_link"
			}
			evt.MemberLinkMode = &p.Link
			return evt, nil
		}
	case "NotificationGroupMemberShareGroupHistoryModePropertyUpdate":
		if p.History != "" {
			switch p.History {
			case "ADMIN_SHARE":
				p.History = "admin_share"
			case "ALL_MEMBER_SHARE":
				p.History = "all_member_share"
			}
			evt.MemberShareGroupHistoryMode = &p.History
			return evt, nil
		}
	case "NotificationGroupAppealStatusUpdate":
		if p.Appeal != "" {
			evt.Appeal = &types.GroupAppeal{Status: p.Appeal}
			if p.AppealTime != "" {
				at, err := p.AppealTime.Int64()
				if err != nil || at < 0 {
					return nil, fmt.Errorf("invalid group appeal time")
				}
				evt.Appeal.UpdateTime = at
			}
			return evt, nil
		}
	default:
		return nil, nil
	}
	return nil, fmt.Errorf("missing group property for %s", op)
}
