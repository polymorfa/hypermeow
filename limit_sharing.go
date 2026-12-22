// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/mex"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

// BuildLimitSharingMessage builds a 1:1 limit-sharing (advanced chat privacy)
// protocol message wrapped in LimitSharingMessage, matching
// WAWebGenerateProtocolLimitSharingMessageProto.js:2-13.
//
// If trigger is LimitSharing_UNKNOWN, LimitSharing_CHAT_SETTING is used.
// If settingTime is zero, time.Now() is used.
func BuildLimitSharingMessage(sharingLimited bool, trigger waCommon.LimitSharing_Trigger, settingTime time.Time) *waE2E.Message {
	if trigger == waCommon.LimitSharing_UNKNOWN {
		trigger = waCommon.LimitSharing_CHAT_SETTING
	}
	if settingTime.IsZero() {
		settingTime = time.Now()
	}
	return &waE2E.Message{
		LimitSharingMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{
				ProtocolMessage: &waE2E.ProtocolMessage{
					Type: waE2E.ProtocolMessage_LIMIT_SHARING.Enum(),
					LimitSharing: &waCommon.LimitSharing{
						SharingLimited:               proto.Bool(sharingLimited),
						Trigger:                      trigger.Enum(),
						LimitSharingSettingTimestamp: proto.Int64(settingTime.UnixMilli()),
						InitiatedByMe:                proto.Bool(true),
					},
				},
			},
		},
	}
}

type updateGroupLimitSharingVariables struct {
	GroupID string                       `json:"group_id"`
	Update  updateGroupLimitSharingInput `json:"update"`
}

type updateGroupLimitSharingInput struct {
	LimitSharing updateGroupLimitSharingProp `json:"limit_sharing"`
}

type updateGroupLimitSharingProp struct {
	LimitSharingEnabled bool   `json:"limit_sharing_enabled"`
	LimitSharingTrigger string `json:"limit_sharing_trigger"`
}

func buildUpdateGroupLimitSharingVariables(jid types.JID, enabled bool) (updateGroupLimitSharingVariables, error) {
	if jid.IsEmpty() || jid.User == "" || jid.Server != types.GroupServer {
		return updateGroupLimitSharingVariables{}, fmt.Errorf("group JID must use the group server")
	}
	if jid.RawAgent != 0 || jid.Device != 0 || jid.Integrator != 0 {
		return updateGroupLimitSharingVariables{}, fmt.Errorf("group JID must not identify a device")
	}
	return updateGroupLimitSharingVariables{
		GroupID: jid.String(),
		Update: updateGroupLimitSharingInput{
			LimitSharing: updateGroupLimitSharingProp{
				LimitSharingEnabled: enabled,
				LimitSharingTrigger: "CHAT_SETTING",
			},
		},
	}, nil
}

func decodeUpdateGroupPropertyResponse(data json.RawMessage) error {
	var resp struct {
		Update *struct {
			ID    string `json:"id"`
			State string `json:"state"`
		} `json:"xwa2_group_update_property"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("decode group property update response: %w", err)
	}
	if resp.Update == nil {
		return fmt.Errorf("group property update response is missing xwa2_group_update_property")
	}
	// WAWebMexUpdateGroupPropertyJob.js:17-19: non-null state other than ACTIVE is fatal.
	if resp.Update.State != "" && resp.Update.State != "ACTIVE" {
		return fmt.Errorf("group property update failed: group is in %s state", resp.Update.State)
	}
	return nil
}

// SetGroupLimitSharing enables or disables limit sharing (advanced chat privacy)
// for a group chat via WAWebMexUpdateGroupPropertyJobMutation (doc ID 9418211574894172).
func (cli *Client) SetGroupLimitSharing(ctx context.Context, jid types.JID, enabled bool) error {
	if cli == nil {
		return ErrClientIsNil
	}
	variables, err := buildUpdateGroupLimitSharingVariables(jid, enabled)
	if err != nil {
		return err
	}
	binding, ok := mex.Lookup(mex.UpdateGroupProperty)
	if !ok {
		return fmt.Errorf("missing UpdateGroupProperty MEX binding")
	}
	data, err := cli.sendMexIQ(ctx, binding.DocumentID, variables)
	if err != nil {
		return fmt.Errorf("update group limit sharing: %w", err)
	}
	return decodeUpdateGroupPropertyResponse(data)
}

// parseGroupLimitSharingMexNotification decodes the JSON body of a
// NotificationGroupLimitSharingPropertyUpdate MEX notification
// (WAWebMexLimitSharingUpdateHandler.js:12-25, WAWebLimitSharingPropMappingUtils.js:11-17).
func parseGroupLimitSharingMexNotification(from types.JID, mnd events.MexNotificationData, payload []byte) (*events.GroupLimitSharing, error) {
	var wrapper struct {
		Data struct {
			Change *struct {
				ID         string          `json:"id"`
				UpdateTime json.RawMessage `json:"update_time"`
				UpdatedBy  *struct {
					ID string `json:"id"`
				} `json:"updated_by"`
				Properties *struct {
					LimitSharing *struct {
						Enabled          *bool  `json:"limit_sharing_enabled"`
						Trigger          string `json:"limit_sharing_trigger"`
						CompanionEnabled *bool  `json:"limit_companion_sharing_enabled"`
					} `json:"limit_sharing"`
				} `json:"properties"`
			} `json:"xwa2_notify_group_on_prop_change"`
		} `json:"data"`
	}
	if err := json.Unmarshal(payload, &wrapper); err != nil {
		return nil, fmt.Errorf("unmarshal notification JSON: %w", err)
	}
	change := wrapper.Data.Change
	if change == nil || change.Properties == nil || change.Properties.LimitSharing == nil {
		return nil, fmt.Errorf("notification missing xwa2_notify_group_on_prop_change.properties.limit_sharing")
	}
	groupJID := from
	if groupJID.IsEmpty() && change.ID != "" {
		parsed, err := types.ParseJID(change.ID)
		if err != nil {
			return nil, fmt.Errorf("parse group JID %q: %w", change.ID, err)
		}
		groupJID = parsed
	}
	var updatedBy types.JID
	if change.UpdatedBy != nil && change.UpdatedBy.ID != "" {
		parsed, err := types.ParseJID(change.UpdatedBy.ID)
		if err != nil {
			return nil, fmt.Errorf("parse updated_by JID %q: %w", change.UpdatedBy.ID, err)
		}
		updatedBy = parsed
	}
	updateTime, err := parseMexTimestamp(change.UpdateTime)
	if err != nil {
		return nil, fmt.Errorf("parse update_time: %w", err)
	}
	ls := change.Properties.LimitSharing
	var trigger waCommon.LimitSharing_Trigger
	switch ls.Trigger {
	case "CHAT_SETTING":
		trigger = waCommon.LimitSharing_CHAT_SETTING
	case "BIZ_SUPPORTS_FB_HOSTING":
		trigger = waCommon.LimitSharing_BIZ_SUPPORTS_FB_HOSTING
	default:
		trigger = waCommon.LimitSharing_UNKNOWN
	}
	var companion *bool
	if ls.CompanionEnabled != nil {
		v := *ls.CompanionEnabled
		companion = &v
	}
	return &events.GroupLimitSharing{
		Mex:                     mnd,
		GroupJID:                groupJID,
		UpdatedBy:               updatedBy,
		UpdateTime:              updateTime,
		SharingLimited:          ls.Enabled != nil && *ls.Enabled,
		Trigger:                 trigger,
		CompanionSharingLimited: companion,
	}, nil
}

func parseMexTimestamp(raw json.RawMessage) (time.Time, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return time.Time{}, nil
	}
	s := string(raw)
	if len(s) > 0 && s[0] == '"' {
		if err := json.Unmarshal(raw, &s); err != nil {
			return time.Time{}, err
		}
	}
	if s == "" {
		return time.Time{}, nil
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return time.Time{}, err
	}
	// WAWebMexGroupPropertyUpdateNotificationHandler.js:88 treats update_time as ms
	// when > 1e11; support seconds as well if a smaller Unix timestamp arrives.
	if v > 1e11 {
		return time.UnixMilli(v), nil
	}
	return time.Unix(v, 0), nil
}
