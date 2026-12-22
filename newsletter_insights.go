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

// GetNewsletterFollowers fetches followers (including admins and owner) for a WhatsApp channel.
func (cli *Client) GetNewsletterFollowers(ctx context.Context, jid types.JID, count int) ([]types.NewsletterFollower, error) {
	if err := validateNewsletterJID(jid); err != nil {
		return nil, err
	}
	if count <= 0 {
		return nil, fmt.Errorf("follower count must be positive")
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.GetNewsletterFollowers, map[string]any{
		"input": map[string]any{
			"newsletter_id": jid.String(),
			"count":         count,
		},
	})
	if err != nil {
		return nil, err
	}
	var resp struct {
		Result *struct {
			Followers *struct {
				Edges []struct {
					Node *struct {
						ID           string `json:"id"`
						DisplayName  string `json:"display_name"`
						PN           string `json:"pn"`
						UsernameInfo *struct {
							Username string `json:"username"`
						} `json:"username_info"`
					} `json:"node"`
					FollowTime   json.RawMessage               `json:"follow_time"`
					Role         types.NewsletterRole          `json:"role"`
					AdminProfile *types.NewsletterAdminProfile `json:"admin_profile"`
				} `json:"edges"`
			} `json:"followers"`
		} `json:"xwa2_newsletter_followers"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode newsletter followers response: %w", err)
	}
	if resp.Result == nil {
		return nil, fmt.Errorf("newsletter followers response is missing xwa2_newsletter_followers")
	}
	if resp.Result.Followers == nil || len(resp.Result.Followers.Edges) == 0 {
		return []types.NewsletterFollower{}, nil
	}
	followers := make([]types.NewsletterFollower, 0, len(resp.Result.Followers.Edges))
	for _, edge := range resp.Result.Followers.Edges {
		if edge.Node == nil || edge.Node.ID == "" {
			continue
		}
		id, err := types.ParseJID(edge.Node.ID)
		if err != nil {
			return nil, fmt.Errorf("parse follower JID %q: %w", edge.Node.ID, err)
		}
		follower := types.NewsletterFollower{
			ID:          id,
			DisplayName: edge.Node.DisplayName,
			Role:        edge.Role,
		}
		if edge.Node.PN != "" {
			pn, err := types.ParseJID(edge.Node.PN)
			if err != nil {
				return nil, fmt.Errorf("parse follower PN %q: %w", edge.Node.PN, err)
			}
			follower.PhoneNumber = pn
		}
		if edge.Node.UsernameInfo != nil {
			follower.Username = edge.Node.UsernameInfo.Username
		}
		if len(edge.FollowTime) > 0 && strings.TrimSpace(string(edge.FollowTime)) != "null" {
			sec, err := parsePositiveUnixSeconds(edge.FollowTime, "follow_time")
			if err != nil {
				return nil, err
			}
			follower.FollowTime = time.Unix(sec, 0)
		}
		if edge.AdminProfile != nil && edge.AdminProfile.Name != "" {
			follower.AdminProfile = edge.AdminProfile
		}
		followers = append(followers, follower)
	}
	return followers, nil
}

func buildNewsletterPinVariables(jid types.JID, serverIDs []types.MessageServerID) (map[string]any, error) {
	if err := validateNewsletterJID(jid); err != nil {
		return nil, err
	}
	if len(serverIDs) == 0 {
		return nil, fmt.Errorf("at least one message server ID is required")
	}
	ids := make([]string, len(serverIDs))
	for i, id := range serverIDs {
		if id <= 0 {
			return nil, fmt.Errorf("newsletter message server ID must be positive")
		}
		ids[i] = strconv.Itoa(id)
	}
	return map[string]any{
		"newsletter_id": jid.String(),
		"input": map[string]any{
			"message_ids": ids,
		},
	}, nil
}

type newsletterPinMutationResponse struct {
	ID         string `json:"id"`
	ThreadMeta *struct {
		PinnedMessages []types.NewsletterPinnedMessage `json:"pinned_messages"`
	} `json:"thread_metadata"`
}

func decodeNewsletterPinResponse(resp *newsletterPinMutationResponse, discriminator string, requested types.JID) ([]types.NewsletterPinnedMessage, error) {
	if resp == nil || resp.ThreadMeta == nil || resp.ThreadMeta.PinnedMessages == nil {
		return nil, fmt.Errorf("newsletter response is missing %s.thread_metadata.pinned_messages", discriminator)
	}
	if resp.ID != "" && resp.ID != requested.String() {
		return nil, fmt.Errorf("newsletter response ID %q does not match %q", resp.ID, requested)
	}
	return resp.ThreadMeta.PinnedMessages, nil
}

// PinNewsletterMessages pins one or more messages in a WhatsApp channel and returns the resulting pinned-messages snapshot.
func (cli *Client) PinNewsletterMessages(ctx context.Context, jid types.JID, serverIDs []types.MessageServerID) ([]types.NewsletterPinnedMessage, error) {
	variables, err := buildNewsletterPinVariables(jid, serverIDs)
	if err != nil {
		return nil, err
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.PinNewsletterMessages, variables)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Result *newsletterPinMutationResponse `json:"xwa2_newsletter_pin_messages"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode newsletter pin messages response: %w", err)
	}
	return decodeNewsletterPinResponse(resp.Result, "xwa2_newsletter_pin_messages", jid)
}

// UnpinNewsletterMessages unpins one or more messages in a WhatsApp channel and returns the resulting pinned-messages snapshot.
func (cli *Client) UnpinNewsletterMessages(ctx context.Context, jid types.JID, serverIDs []types.MessageServerID) ([]types.NewsletterPinnedMessage, error) {
	variables, err := buildNewsletterPinVariables(jid, serverIDs)
	if err != nil {
		return nil, err
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.UnpinNewsletterMessages, variables)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Result *newsletterPinMutationResponse `json:"xwa2_newsletter_unpin_messages"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode newsletter unpin messages response: %w", err)
	}
	return decodeNewsletterPinResponse(resp.Result, "xwa2_newsletter_unpin_messages", jid)
}

// GetNewsletterInsights fetches admin insights metrics for a WhatsApp channel.
func (cli *Client) GetNewsletterInsights(ctx context.Context, jid types.JID, metrics []types.NewsletterInsightMetricRequest) (*types.NewsletterInsights, error) {
	if err := validateNewsletterJID(jid); err != nil {
		return nil, err
	}
	if len(metrics) == 0 {
		return nil, fmt.Errorf("at least one insight metric request is required")
	}
	for _, m := range metrics {
		if m.ID <= 0 {
			return nil, fmt.Errorf("insight metric ID must be positive")
		}
		if strings.TrimSpace(string(m.Type)) == "" {
			return nil, fmt.Errorf("insight metric type must not be empty")
		}
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.GetNewsletterInsights, map[string]any{
		"input": map[string]any{
			"newsletter_id": jid.String(),
			"metrics":       metrics,
		},
	})
	if err != nil {
		return nil, err
	}
	var resp struct {
		Result *struct {
			NewsletterID string `json:"newsletter_id"`
			State        *struct {
				Type types.NewsletterState `json:"type"`
			} `json:"state"`
			LastUpdateTime json.RawMessage                   `json:"last_update_time"`
			MetricsStatus  types.NewsletterInsightDataStatus `json:"metrics_status"`
			Metrics        []struct {
				ID     int `json:"id"`
				Values []struct {
					Value     int64                `json:"value"`
					Country   string               `json:"country"`
					Role      types.NewsletterRole `json:"role"`
					Timestamp json.RawMessage      `json:"timestamp"`
				} `json:"values"`
			} `json:"result"`
		} `json:"xwa2_newsletter_admin_insights"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode newsletter insights response: %w", err)
	}
	if resp.Result == nil {
		return nil, fmt.Errorf("newsletter insights response is missing xwa2_newsletter_admin_insights")
	}
	out := &types.NewsletterInsights{
		NewsletterID: jid,
		Status:       resp.Result.MetricsStatus,
	}
	if resp.Result.NewsletterID != "" {
		parsed, err := types.ParseJID(resp.Result.NewsletterID)
		if err != nil {
			return nil, fmt.Errorf("parse insights newsletter_id %q: %w", resp.Result.NewsletterID, err)
		}
		if parsed != jid {
			return nil, fmt.Errorf("newsletter insights response ID %q does not match %q", parsed, jid)
		}
		out.NewsletterID = parsed
	}
	if resp.Result.State != nil {
		out.State = resp.Result.State.Type
	}
	if out.Status == "" {
		out.Status = types.NewsletterInsightStatusMissing
	}
	if len(resp.Result.LastUpdateTime) > 0 && strings.TrimSpace(string(resp.Result.LastUpdateTime)) != "null" {
		sec, err := parsePositiveUnixSeconds(resp.Result.LastUpdateTime, "last_update_time")
		if err != nil {
			return nil, err
		}
		out.LastUpdateTime = time.Unix(sec, 0)
	}
	out.Metrics = make([]types.NewsletterInsightMetricResult, 0, len(resp.Result.Metrics))
	for _, m := range resp.Result.Metrics {
		values := make([]types.NewsletterInsightValue, 0, len(m.Values))
		for _, v := range m.Values {
			iv := types.NewsletterInsightValue{
				Value:   v.Value,
				Country: v.Country,
				Role:    v.Role,
			}
			if len(v.Timestamp) > 0 && strings.TrimSpace(string(v.Timestamp)) != "null" {
				sec, err := parsePositiveUnixSeconds(v.Timestamp, "timestamp")
				if err != nil {
					return nil, err
				}
				iv.Timestamp = time.Unix(sec, 0)
			}
			values = append(values, iv)
		}
		out.Metrics = append(out.Metrics, types.NewsletterInsightMetricResult{
			ID:     m.ID,
			Values: values,
		})
	}
	return out, nil
}
