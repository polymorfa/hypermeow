// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/util/jsontime"

	"github.com/polymorfa/hypermeow/mex"
	"github.com/polymorfa/hypermeow/types"
)

type mexTextStatusPrivacyToken struct {
	TCToken string `json:"tctoken"`
}

type mexTextStatusQueryInput struct {
	JID            string                     `json:"jid"`
	LastUpdateTime *string                    `json:"last_update_time,omitempty"`
	PrivacyToken   *mexTextStatusPrivacyToken `json:"privacy_token,omitempty"`
}

type mexTextStatusEmoji struct {
	Content *string `json:"content"`
}

type mexTextStatusRecord struct {
	JID                  *string             `json:"jid"`
	Text                 *string             `json:"text"`
	Emoji                *mexTextStatusEmoji `json:"emoji"`
	LastUpdateTime       json.RawMessage     `json:"last_update_time"`
	EphemeralDurationSec *int64              `json:"ephemeral_duration_sec"`
}

type mexTextStatusSideSub struct {
	Hash string `json:"hash"`
}

type respFetchTextStatusList struct {
	List []json.RawMessage `json:"xwa2_text_status_list"`
}

type respUpdateTextStatus struct {
	Update *struct {
		Result string `json:"result"`
	} `json:"xwa2_update_text_status"`
}

func normalizeSetStatusInput(status types.SetStatusInput) types.SetStatusInput {
	if status.Text != nil && *status.Text == "" {
		status.Text = nil
	}
	if status.Emoji != nil && status.Emoji.Content == "" {
		status.Emoji = nil
	}
	if status.Text == nil && status.Emoji == nil {
		status.Duration = jsontime.Seconds{}
	}
	return status
}

func parseFlexibleInt64(raw json.RawMessage) (int64, bool, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return 0, false, nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return 0, false, err
		}
		if s == "" {
			return 0, false, nil
		}
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return 0, false, err
		}
		return v, true, nil
	}
	var v int64
	if err := json.Unmarshal(raw, &v); err != nil {
		return 0, false, err
	}
	return v, true, nil
}

func parseTextStatusRecord(rec *mexTextStatusRecord) (types.TextStatus, error) {
	if rec == nil || rec.JID == nil || *rec.JID == "" {
		return types.TextStatus{}, errors.New("missing jid in text status record")
	}
	jid, err := types.ParseJID(*rec.JID)
	if err != nil {
		return types.TextStatus{}, fmt.Errorf("invalid jid %q in text status record: %w", *rec.JID, err)
	}
	if jid.User == "" || (jid.Server != types.DefaultUserServer && jid.Server != types.HiddenUserServer) {
		return types.TextStatus{}, fmt.Errorf("non-user jid %q in text status record", *rec.JID)
	}
	tsRaw, hasTS, err := parseFlexibleInt64(rec.LastUpdateTime)
	if err != nil {
		return types.TextStatus{}, fmt.Errorf("invalid last_update_time in text status record: %w", err)
	}
	out := types.TextStatus{
		JID:               jid,
		LastUpdateTimeRaw: tsRaw,
	}
	if hasTS && tsRaw > 0 {
		out.LastUpdateTime = time.Unix(tsRaw, 0)
	}
	if rec.Text != nil {
		out.Text = *rec.Text
	}
	if rec.Emoji != nil && rec.Emoji.Content != nil {
		out.Emoji = *rec.Emoji.Content
	}
	if rec.EphemeralDurationSec != nil {
		out.HasDuration = true
		out.EphemeralDuration = time.Duration(*rec.EphemeralDurationSec) * time.Second
	}
	return out, nil
}

// GetTextStatusList fetches profile text statuses (About, emoji, and ephemeral duration)
// for the given users via MEX (WAWebMexFetchTextStatusListJob).
func (cli *Client) GetTextStatusList(ctx context.Context, queries []types.TextStatusQuery) ([]types.TextStatus, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if len(queries) == 0 {
		return nil, errors.New("at least one user query is required for GetTextStatusList")
	}
	op, ok := mex.Lookup(mex.FetchTextStatusList)
	if !ok {
		return nil, fmt.Errorf("missing MEX binding for %s", mex.FetchTextStatusList)
	}

	seen := make(map[string]struct{}, len(queries))
	inputs := make([]mexTextStatusQueryInput, 0, len(queries))
	for _, q := range queries {
		if q.JID.User == "" || q.JID.Device != 0 || (q.JID.Server != types.DefaultUserServer && q.JID.Server != types.HiddenUserServer) {
			return nil, fmt.Errorf("GetTextStatusList requires user JIDs without device, got %s", q.JID)
		}
		jidStr := q.JID.String()
		if _, dup := seen[jidStr]; dup {
			continue
		}
		seen[jidStr] = struct{}{}

		item := mexTextStatusQueryInput{JID: jidStr}
		if q.LastUpdateTime != nil {
			s := strconv.FormatInt(*q.LastUpdateTime, 10)
			item.LastUpdateTime = &s
		}
		if cli.Store != nil && cli.Store.PrivacyTokens != nil && !cli.getOwnID().IsEmpty() {
			token, err := cli.ensureTCToken(ctx, q.JID)
			if err != nil {
				cli.Log.Warnf("Failed to load privacy token for text status query %s: %v", q.JID, err)
			} else if len(token) > 0 {
				item.PrivacyToken = &mexTextStatusPrivacyToken{
					TCToken: base64.StdEncoding.EncodeToString(token),
				}
			}
		}
		inputs = append(inputs, item)
	}

	data, err := cli.sendMexIQ(ctx, op.DocumentID, map[string]any{
		"input": inputs,
	})
	if err != nil {
		return nil, err
	}
	var resp respFetchTextStatusList
	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("failed to unmarshal text status list response: %w", err)
	}
	if resp.List == nil {
		return nil, errors.New("text status list response is null")
	}

	results := make([]types.TextStatus, 0, len(resp.List))
	for _, rawEntry := range resp.List {
		trimmed := strings.TrimSpace(string(rawEntry))
		if trimmed == "" || trimmed == "null" {
			continue
		}
		var rec mexTextStatusRecord
		if err := json.Unmarshal(rawEntry, &rec); err != nil {
			return nil, fmt.Errorf("failed to unmarshal text status entry: %w", err)
		}
		parsed, err := parseTextStatusRecord(&rec)
		if err != nil {
			return nil, err
		}
		results = append(results, parsed)
	}
	return results, nil
}
