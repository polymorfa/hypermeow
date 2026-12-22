// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/polymorfa/hypermeow/mex"
	"github.com/polymorfa/hypermeow/types"
)

func resolveNewsletterAdminUserLID(cli *Client, ctx context.Context, user types.JID) (types.JID, error) {
	if user.IsEmpty() || user.User == "" {
		return types.EmptyJID, fmt.Errorf("user JID must not be empty")
	}
	if user.RawAgent != 0 || user.Device != 0 || user.Integrator != 0 {
		return types.EmptyJID, fmt.Errorf("user JID must not identify a device")
	}
	switch user.Server {
	case types.HiddenUserServer:
		return user, nil
	case types.DefaultUserServer:
		if cli == nil {
			return types.EmptyJID, ErrClientIsNil
		}
		lid, err := cli.ResolveLID(ctx, user)
		if err != nil {
			return types.EmptyJID, fmt.Errorf("resolve user LID: %w", err)
		}
		lid = lid.ToNonAD()
		if lid.IsEmpty() || lid.Server != types.HiddenUserServer {
			return types.EmptyJID, fmt.Errorf("resolved JID %s is not a LID", lid)
		}
		return lid, nil
	default:
		return types.EmptyJID, fmt.Errorf("user JID must use @lid or @s.whatsapp.net")
	}
}

func validateNewsletterMutationID(resp *struct {
	ID string `json:"id"`
}, discriminator string, requested types.JID) error {
	if resp == nil {
		return fmt.Errorf("newsletter response is missing %s", discriminator)
	}
	if resp.ID != "" && resp.ID != requested.String() {
		return fmt.Errorf("newsletter response ID %q does not match %q", resp.ID, requested)
	}
	return nil
}

// GetNewsletterAdminInfo returns admin count, own admin profile, and admin-profile setting for a channel.
func (cli *Client) GetNewsletterAdminInfo(ctx context.Context, jid types.JID) (*types.NewsletterAdminInfo, error) {
	if err := validateNewsletterJID(jid); err != nil {
		return nil, err
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.GetNewsletterAdminInfo, map[string]any{
		"newsletter_id": jid.String(),
	})
	if err != nil {
		return nil, err
	}
	var resp struct {
		Admin *struct {
			ID            string                         `json:"id"`
			AdminCount    int                            `json:"admin_count"`
			AdminProfile  *types.NewsletterAdminProfile  `json:"admin_profile"`
			AdminSettings *types.NewsletterAdminSettings `json:"admin_settings"`
		} `json:"xwa2_newsletter_admin"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode newsletter admin info response: %w", err)
	}
	if resp.Admin == nil {
		return nil, fmt.Errorf("newsletter admin info response is missing xwa2_newsletter_admin")
	}
	info := &types.NewsletterAdminInfo{
		AdminCount: resp.Admin.AdminCount,
	}
	if resp.Admin.AdminProfile != nil && resp.Admin.AdminProfile.Name != "" {
		info.AdminProfile = resp.Admin.AdminProfile
	}
	if resp.Admin.AdminSettings != nil {
		info.AdminProfilesEnabled = resp.Admin.AdminSettings.AdminProfilesEnabled
	}
	return info, nil
}

// GetNewsletterAdminCapabilities returns the server-reported admin capabilities for a channel.
func (cli *Client) GetNewsletterAdminCapabilities(ctx context.Context, jid types.JID) ([]types.NewsletterCapability, error) {
	if err := validateNewsletterJID(jid); err != nil {
		return nil, err
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.GetNewsletterAdminCapabilities, map[string]any{
		"newsletter_id": jid.String(),
	})
	if err != nil {
		return nil, err
	}
	var resp struct {
		Admin *struct {
			Capabilities []types.NewsletterCapability `json:"capabilities"`
		} `json:"xwa2_newsletter_admin"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode newsletter admin capabilities response: %w", err)
	}
	if resp.Admin == nil {
		return nil, fmt.Errorf("newsletter admin capabilities response is missing xwa2_newsletter_admin")
	}
	if resp.Admin.Capabilities == nil {
		return []types.NewsletterCapability{}, nil
	}
	return resp.Admin.Capabilities, nil
}

// GetNewsletterPendingAdminInvites returns the users with pending admin invitations for a channel.
func (cli *Client) GetNewsletterPendingAdminInvites(ctx context.Context, jid types.JID) ([]types.JID, error) {
	if err := validateNewsletterJID(jid); err != nil {
		return nil, err
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.GetNewsletterPendingAdminInvites, map[string]any{
		"newsletter_id": jid.String(),
	})
	if err != nil {
		return nil, err
	}
	var resp struct {
		Admin *struct {
			PendingInvites []struct {
				User *struct {
					ID string `json:"id"`
				} `json:"user"`
			} `json:"pending_admin_invites"`
		} `json:"xwa2_newsletter_admin"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode newsletter pending admin invites response: %w", err)
	}
	if resp.Admin == nil {
		return nil, fmt.Errorf("newsletter pending admin invites response is missing xwa2_newsletter_admin")
	}
	invites := make([]types.JID, 0, len(resp.Admin.PendingInvites))
	for _, entry := range resp.Admin.PendingInvites {
		if entry.User == nil || entry.User.ID == "" {
			continue
		}
		parsed, err := types.ParseJID(entry.User.ID)
		if err != nil {
			return nil, fmt.Errorf("parse pending admin invite JID %q: %w", entry.User.ID, err)
		}
		invites = append(invites, parsed)
	}
	return invites, nil
}

// GetNewsletterAdminProfiles fetches admin profiles by ID for a channel.
func (cli *Client) GetNewsletterAdminProfiles(ctx context.Context, jid types.JID, profileIDs []string) ([]types.NewsletterAdminProfile, error) {
	if err := validateNewsletterJID(jid); err != nil {
		return nil, err
	}
	if len(profileIDs) == 0 {
		return nil, fmt.Errorf("at least one admin profile ID is required")
	}
	for _, id := range profileIDs {
		if strings.TrimSpace(id) == "" {
			return nil, fmt.Errorf("admin profile ID must not be empty")
		}
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.GetNewsletterAdminProfiles, map[string]any{
		"newsletter_id":     jid.String(),
		"admin_profile_ids": profileIDs,
	})
	if err != nil {
		return nil, err
	}
	var resp struct {
		Result *struct {
			AdminProfiles []types.NewsletterAdminProfile `json:"admin_profiles"`
		} `json:"xwa2_newsletter_admin_profiles"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode newsletter admin profiles response: %w", err)
	}
	if resp.Result == nil {
		return nil, fmt.Errorf("newsletter admin profiles response is missing xwa2_newsletter_admin_profiles")
	}
	profiles := make([]types.NewsletterAdminProfile, 0, len(resp.Result.AdminProfiles))
	for _, p := range resp.Result.AdminProfiles {
		if p.Name != "" {
			profiles = append(profiles, p)
		}
	}
	return profiles, nil
}

// UpdateNewsletterAdminProfileParams describes an admin profile update for a channel.
// Pass nil to Client.UpdateNewsletterAdminProfile to clear the admin profile.
type UpdateNewsletterAdminProfileParams struct {
	Name          string
	Picture       []byte
	RemovePicture bool
}

type updateNewsletterAdminProfileInput struct {
	Name    string  `json:"name"`
	Picture *string `json:"picture,omitempty"`
}

func buildUpdateNewsletterAdminProfileVariables(jid types.JID, params *UpdateNewsletterAdminProfileParams) (map[string]any, error) {
	if err := validateNewsletterJID(jid); err != nil {
		return nil, err
	}
	if params == nil {
		return map[string]any{
			"newsletter_id": jid.String(),
			"admin_profile": nil,
		}, nil
	}
	if strings.TrimSpace(params.Name) == "" {
		return nil, fmt.Errorf("admin profile name must not be empty")
	}
	if params.RemovePicture && len(params.Picture) > 0 {
		return nil, fmt.Errorf("cannot both set and remove admin profile picture")
	}
	input := &updateNewsletterAdminProfileInput{Name: params.Name}
	if params.RemovePicture {
		empty := ""
		input.Picture = &empty
	} else if len(params.Picture) > 0 {
		encoded := base64.StdEncoding.EncodeToString(params.Picture)
		input.Picture = &encoded
	}
	return map[string]any{
		"newsletter_id": jid.String(),
		"admin_profile": input,
	}, nil
}

// UpdateNewsletterAdminProfile updates or clears (when params is nil) the caller's admin profile on a channel.
func (cli *Client) UpdateNewsletterAdminProfile(ctx context.Context, jid types.JID, params *UpdateNewsletterAdminProfileParams) (*types.NewsletterAdminProfile, error) {
	variables, err := buildUpdateNewsletterAdminProfileVariables(jid, params)
	if err != nil {
		return nil, err
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.UpdateNewsletterAdminProfile, variables)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Result *struct {
			ID    string `json:"id"`
			State *struct {
				Type types.NewsletterState `json:"type"`
			} `json:"state"`
			AdminProfile *types.NewsletterAdminProfile `json:"admin_profile"`
		} `json:"xwa2_newsletter_admin_profile_update"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode newsletter admin profile update response: %w", err)
	}
	if resp.Result == nil {
		return nil, fmt.Errorf("newsletter admin profile update response is missing xwa2_newsletter_admin_profile_update")
	}
	if err = validateNewsletterMutationState(&newsletterMutationStateResponse{
		ID:    resp.Result.ID,
		State: resp.Result.State,
	}, "xwa2_newsletter_admin_profile_update", jid); err != nil {
		return nil, err
	}
	return resp.Result.AdminProfile, nil
}

// SetNewsletterAdminProfilesEnabled enables or disables admin profiles on a channel.
func (cli *Client) SetNewsletterAdminProfilesEnabled(ctx context.Context, jid types.JID, enabled bool) error {
	if err := validateNewsletterJID(jid); err != nil {
		return err
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.UpdateNewsletterAdminProfileSetting, map[string]any{
		"newsletter_id": jid.String(),
		"updates": map[string]any{
			"settings": map[string]any{
				"admin_profiles_enabled": enabled,
			},
		},
	})
	if err != nil {
		return err
	}
	var resp struct {
		Result *newsletterMutationStateResponse `json:"xwa2_newsletter_update"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("decode newsletter admin profile setting response: %w", err)
	}
	return validateNewsletterMutationState(resp.Result, "xwa2_newsletter_update", jid)
}

// DemoteNewsletterAdmin demotes an admin of a WhatsApp channel back to subscriber.
// user must be a @lid JID or a @s.whatsapp.net JID whose LID can be resolved.
func (cli *Client) DemoteNewsletterAdmin(ctx context.Context, jid, user types.JID) error {
	if err := validateNewsletterJID(jid); err != nil {
		return err
	}
	lid, err := resolveNewsletterAdminUserLID(cli, ctx, user)
	if err != nil {
		return err
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.DemoteNewsletterAdmin, map[string]any{
		"newsletter_id": jid.String(),
		"user_id":       lid.String(),
	})
	if err != nil {
		return err
	}
	var resp struct {
		Result *struct {
			ID string `json:"id"`
		} `json:"xwa2_newsletter_admin_demote"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("decode newsletter admin demote response: %w", err)
	}
	return validateNewsletterMutationID(resp.Result, "xwa2_newsletter_admin_demote", jid)
}

// CreateNewsletterAdminInvite creates an admin invitation for user on a WhatsApp channel and returns its expiration time.
// user must be a @lid JID or a @s.whatsapp.net JID whose LID can be resolved.
func (cli *Client) CreateNewsletterAdminInvite(ctx context.Context, jid, user types.JID) (time.Time, error) {
	if err := validateNewsletterJID(jid); err != nil {
		return time.Time{}, err
	}
	lid, err := resolveNewsletterAdminUserLID(cli, ctx, user)
	if err != nil {
		return time.Time{}, err
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.CreateNewsletterAdminInvite, map[string]any{
		"newsletter_id": jid.String(),
		"user_id":       lid.String(),
	})
	if err != nil {
		return time.Time{}, err
	}
	var resp struct {
		Result *struct {
			ID                   string          `json:"id"`
			InviteExpirationTime json.RawMessage `json:"invite_expiration_time"`
		} `json:"xwa2_newsletter_admin_invite_create"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return time.Time{}, fmt.Errorf("decode newsletter admin invite create response: %w", err)
	}
	if resp.Result == nil {
		return time.Time{}, fmt.Errorf("newsletter admin invite create response is missing xwa2_newsletter_admin_invite_create")
	}
	if resp.Result.ID != "" && resp.Result.ID != jid.String() {
		return time.Time{}, fmt.Errorf("newsletter admin invite create response ID %q does not match %q", resp.Result.ID, jid)
	}
	expSec, err := parsePositiveUnixSeconds(resp.Result.InviteExpirationTime, "invite_expiration_time")
	if err != nil {
		return time.Time{}, err
	}
	return time.Unix(expSec, 0), nil
}

// AcceptNewsletterAdminInvite accepts a pending admin invitation for a WhatsApp channel.
func (cli *Client) AcceptNewsletterAdminInvite(ctx context.Context, jid types.JID) error {
	if err := validateNewsletterJID(jid); err != nil {
		return err
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.AcceptNewsletterAdminInvite, map[string]any{
		"newsletter_id": jid.String(),
	})
	if err != nil {
		return err
	}
	var resp struct {
		Result *struct {
			ID string `json:"id"`
		} `json:"xwa2_newsletter_admin_invite_accept"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("decode newsletter admin invite accept response: %w", err)
	}
	return validateNewsletterMutationID(resp.Result, "xwa2_newsletter_admin_invite_accept", jid)
}

// RevokeNewsletterAdminInvite revokes a pending admin invitation for user on a WhatsApp channel.
// user must be a @lid JID or a @s.whatsapp.net JID whose LID can be resolved.
func (cli *Client) RevokeNewsletterAdminInvite(ctx context.Context, jid, user types.JID) error {
	if err := validateNewsletterJID(jid); err != nil {
		return err
	}
	lid, err := resolveNewsletterAdminUserLID(cli, ctx, user)
	if err != nil {
		return err
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.RevokeNewsletterAdminInvite, map[string]any{
		"newsletter_id": jid.String(),
		"user_id":       lid.String(),
	})
	if err != nil {
		return err
	}
	var resp struct {
		Result *struct {
			ID string `json:"id"`
		} `json:"xwa2_newsletter_admin_invite_revoke"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("decode newsletter admin invite revoke response: %w", err)
	}
	return validateNewsletterMutationID(resp.Result, "xwa2_newsletter_admin_invite_revoke", jid)
}

// ChangeNewsletterOwner transfers ownership of a WhatsApp channel to newOwner.
// newOwner must be a @lid JID or a @s.whatsapp.net JID whose LID can be resolved.
func (cli *Client) ChangeNewsletterOwner(ctx context.Context, jid, newOwner types.JID) error {
	if err := validateNewsletterJID(jid); err != nil {
		return err
	}
	lid, err := resolveNewsletterAdminUserLID(cli, ctx, newOwner)
	if err != nil {
		return err
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.ChangeNewsletterOwner, map[string]any{
		"newsletter_id": jid.String(),
		"user_id":       lid.String(),
	})
	if err != nil {
		return err
	}
	var resp struct {
		Result *struct {
			ID string `json:"id"`
		} `json:"xwa2_newsletter_change_owner"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("decode newsletter change owner response: %w", err)
	}
	return validateNewsletterMutationID(resp.Result, "xwa2_newsletter_change_owner", jid)
}

// BlockNewsletterUser blocks a user from interacting with a channel based on a question response.
func (cli *Client) BlockNewsletterUser(ctx context.Context, jid types.JID, serverID, responseServerID types.MessageServerID) error {
	if err := validateNewsletterJID(jid); err != nil {
		return err
	}
	if serverID <= 0 {
		return fmt.Errorf("newsletter message server ID must be positive")
	}
	if responseServerID <= 0 {
		return fmt.Errorf("newsletter response server ID must be positive")
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.BlockNewsletterUser, map[string]any{
		"newsletter_id":      jid.String(),
		"server_id":          strconv.Itoa(serverID),
		"response_server_id": strconv.Itoa(responseServerID),
	})
	if err != nil {
		return err
	}
	var resp struct {
		Result *struct {
			NewsletterID string `json:"newsletter_id"`
		} `json:"xwa2_newsletter_block_user"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("decode newsletter block user response: %w", err)
	}
	if resp.Result == nil || resp.Result.NewsletterID == "" {
		return fmt.Errorf("newsletter block user response is missing xwa2_newsletter_block_user.newsletter_id")
	}
	if resp.Result.NewsletterID != jid.String() {
		return fmt.Errorf("newsletter block user response ID %q does not match %q", resp.Result.NewsletterID, jid)
	}
	return nil
}

func parsePositiveUnixSeconds(raw json.RawMessage, field string) (int64, error) {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return 0, fmt.Errorf("missing %s", field)
	}
	if s[0] == '"' {
		if err := json.Unmarshal(raw, &s); err != nil {
			return 0, fmt.Errorf("invalid %s: %w", field, err)
		}
	}
	if s == "" {
		return 0, fmt.Errorf("empty %s", field)
	}
	for _, ch := range s {
		if ch < '0' || ch > '9' {
			return 0, fmt.Errorf("invalid %s %q", field, s)
		}
	}
	val, err := strconv.ParseInt(s, 10, 64)
	if err != nil || val <= 0 {
		return 0, fmt.Errorf("invalid %s %q", field, s)
	}
	return val, nil
}
