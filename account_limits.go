// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/polymorfa/hypermeow/mex"
	"github.com/polymorfa/hypermeow/types"
)

// mexInt is an optional integer, which the server may send as a number or as a string.
type mexInt struct {
	value *int64
}

func (mi *mexInt) UnmarshalJSON(data []byte) error {
	str := strings.Trim(string(data), `"`)
	if str == "" || str == "null" {
		mi.value = nil
		return nil
	}
	value, err := strconv.ParseInt(str, 10, 64)
	if err != nil {
		return err
	}
	mi.value = &value
	return nil
}

func (mi mexInt) time() time.Time {
	if mi.value == nil || *mi.value == 0 {
		return time.Time{}
	}
	return time.Unix(*mi.value, 0)
}

type mexNewChatQuota struct {
	TotalQuota   mexInt                   `json:"total_quota"`
	UsedQuota    mexInt                   `json:"used_quota"`
	CycleStart   mexInt                   `json:"cycle_start_timestamp"`
	CycleEnd     mexInt                   `json:"cycle_end_timestamp"`
	ServerSentAt mexInt                   `json:"server_sent_timestamp"`
	Status       types.NewChatQuotaStatus `json:"capping_status"`
	OTEStatus    string                   `json:"ote_status"`
	MVStatus     string                   `json:"mv_status"`
	Subscription *struct {
		Name   string `json:"name"`
		Status string `json:"status"`
	} `json:"subscription_status"`
}

func (quota *mexNewChatQuota) parse() types.NewChatQuota {
	return types.NewChatQuota{
		Total:        quota.TotalQuota.value,
		Used:         quota.UsedQuota.value,
		CycleStart:   quota.CycleStart.time(),
		CycleEnd:     quota.CycleEnd.time(),
		ServerSentAt: quota.ServerSentAt.time(),
		Status:       quota.Status,
		OTEStatus:    quota.OTEStatus,
		MVStatus:     quota.MVStatus,
		Subscription: (*types.NewChatQuotaSubscription)(quota.Subscription),
	}
}

func (cli *Client) sendAccountMex(ctx context.Context, name mex.OperationName, variables map[string]any, into any) error {
	operation, ok := mex.Lookup(name)
	if !ok {
		return fmt.Errorf("account MEX operation %q is not pinned", name)
	}
	data, err := cli.sendMexIQ(ctx, operation.DocumentID, variables)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	if err = json.Unmarshal(data, into); err != nil {
		return fmt.Errorf("failed to parse %s response: %w", name, err)
	}
	return nil
}

// GetNewChatQuota gets the account's limit of new individual chats. Most accounts don't have one.
//
// Changes are reported as events.NewChatQuotaUpdate.
func (cli *Client) GetNewChatQuota(ctx context.Context) (*types.NewChatQuota, error) {
	var resp struct {
		Quota *mexNewChatQuota `json:"xwa2_message_capping_info"`
	}
	err := cli.sendAccountMex(ctx, mex.FetchNewChatQuota, map[string]any{
		"input": map[string]any{"type": "INDIVIDUAL_NEW_CHAT_THREAD"},
	}, &resp)
	if err != nil {
		return nil, err
	} else if resp.Quota == nil {
		return nil, &ElementMissingError{Tag: "xwa2_message_capping_info", In: "response to new chat quota query"}
	}
	quota := resp.Quota.parse()
	return &quota, nil
}

// GetAccountReachoutTimelock gets the restriction that stops the account from starting new chats, if there's one.
//
// Changes are reported as events.NotifyAccountReachoutTimelock.
func (cli *Client) GetAccountReachoutTimelock(ctx context.Context) (*types.AccountReachoutTimelock, error) {
	var resp struct {
		Timelock *struct {
			IsActive        *bool  `json:"is_active"`
			EnforcementType string `json:"enforcement_type"`
			EndsAt          mexInt `json:"time_enforcement_ends"`
		} `json:"xwa2_fetch_account_reachout_timelock"`
	}
	err := cli.sendAccountMex(ctx, mex.FetchAccountReachoutTimelock, map[string]any{}, &resp)
	if err != nil {
		return nil, err
	} else if resp.Timelock == nil || resp.Timelock.IsActive == nil {
		return nil, &ElementMissingError{Tag: "xwa2_fetch_account_reachout_timelock", In: "response to reachout timelock query"}
	}
	return &types.AccountReachoutTimelock{
		IsActive:        *resp.Timelock.IsActive,
		EnforcementType: resp.Timelock.EnforcementType,
		EndsAt:          resp.Timelock.EndsAt.time(),
	}, nil
}
