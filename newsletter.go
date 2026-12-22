// Copyright (c) 2023 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/mex"
	"github.com/polymorfa/hypermeow/proto/waWa6"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

// NewsletterSubscribeLiveUpdates subscribes to receive live updates from a WhatsApp channel temporarily (for the duration returned).
func (cli *Client) NewsletterSubscribeLiveUpdates(ctx context.Context, jid types.JID) (time.Duration, error) {
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "newsletter",
		Type:      iqSet,
		To:        jid,
		Content: []waBinary.Node{{
			Tag: "live_updates",
		}},
	})
	if err != nil {
		return 0, err
	}
	child := resp.GetChildByTag("live_updates")
	dur := child.AttrGetter().Int("duration")
	return time.Duration(dur) * time.Second, nil
}

// NewsletterMarkViewed marks a channel message as viewed, incrementing the view counter.
//
// This is not the same as marking the channel as read on your other devices, use the usual MarkRead function for that.
func (cli *Client) NewsletterMarkViewed(ctx context.Context, jid types.JID, serverIDs []types.MessageServerID) error {
	if cli == nil {
		return ErrClientIsNil
	}
	items := make([]waBinary.Node, len(serverIDs))
	for i, id := range serverIDs {
		items[i] = waBinary.Node{
			Tag: "item",
			Attrs: waBinary.Attrs{
				"server_id": id,
			},
		}
	}
	reqID := cli.generateRequestID()
	resp := cli.waitResponse(reqID)
	err := cli.sendNode(ctx, waBinary.Node{
		Tag: "receipt",
		Attrs: waBinary.Attrs{
			"to":   jid,
			"type": "view",
			"id":   reqID,
		},
		Content: []waBinary.Node{{
			Tag:     "list",
			Content: items,
		}},
	})
	if err != nil {
		cli.cancelResponse(reqID, resp)
		return err
	}
	// TODO handle response?
	<-resp
	return nil
}

// NewsletterSendReaction sends a reaction to a channel message.
// To remove a reaction sent earlier, set reaction to an empty string.
//
// The last parameter is the message ID of the reaction itself. It can be left empty to let whatsmeow generate a random one.
func (cli *Client) NewsletterSendReaction(ctx context.Context, jid types.JID, serverID types.MessageServerID, reaction string, messageID types.MessageID) error {
	if cli == nil {
		return ErrClientIsNil
	}
	if messageID == "" {
		messageID = cli.GenerateMessageID()
	}
	reactionAttrs := waBinary.Attrs{}
	messageAttrs := waBinary.Attrs{
		"to":        jid,
		"id":        messageID,
		"server_id": serverID,
		"type":      "reaction",
	}
	if reaction != "" {
		reactionAttrs["code"] = reaction
	} else {
		messageAttrs["edit"] = string(types.EditAttributeSenderRevoke)
	}
	respChan := cli.waitResponse(messageID)
	data, err := cli.sendNodeAndGetData(ctx, waBinary.Node{
		Tag:   "message",
		Attrs: messageAttrs,
		Content: []waBinary.Node{{
			Tag:   "reaction",
			Attrs: reactionAttrs,
		}},
	})
	if err != nil {
		cli.cancelResponse(messageID, respChan)
		return err
	}
	timer := time.NewTimer(defaultRequestTimeout)
	defer timer.Stop()
	var respNode *waBinary.Node
	select {
	case respNode = <-respChan:
	case <-timer.C:
		cli.cancelResponse(messageID, respChan)
		return ErrMessageTimedOut
	case <-ctx.Done():
		cli.cancelResponse(messageID, respChan)
		return ctx.Err()
	}
	if respNode == nil {
		return &DisconnectedError{Action: "newsletter reaction"}
	}
	if isDisconnectNode(respNode) {
		respNode, err = cli.retryFrame(ctx, "newsletter reaction", messageID, data, respNode, 0)
		if err != nil {
			return err
		}
		if respNode == nil {
			return &DisconnectedError{Action: "newsletter reaction"}
		}
	}
	if errorCode := respNode.AttrGetter().OptionalInt("error"); errorCode != 0 {
		return fmt.Errorf("%w %d", ErrServerReturnedError, errorCode)
	}
	return nil
}

const (
	queryFetchNewsletter           = "6563316087068696"
	queryFetchNewsletterDehydrated = "7272540469429201"
	queryRecommendedNewsletters    = "7263823273662354" // variables -> input -> {limit: 20, country_codes: [string]}, output: xwa2_newsletters_recommended
	queryNewslettersDirectory      = "6190824427689257" // variables -> input -> {view: "RECOMMENDED", limit: 50, start_cursor: base64, filters: {country_codes: [string]}}
	querySubscribedNewsletters     = "6388546374527196" // variables -> empty, output: xwa2_newsletter_subscribed
	queryNewsletterSubscribers     = "9800646650009898" // variables -> input -> {newsletter_id, count}, output: xwa2_newsletter_subscribers -> subscribers -> edges
	mutationMuteNewsletter         = "6274038279359549" // only used with the desktop IDs; WhatsApp Web uses UpdateNewsletterUserSetting
	mutationUnmuteNewsletter       = "6068417879924485"
	mutationUpdateNewsletter       = "24250201037901610"
	mutationCreateNewsletter       = "25149874324715067"
	mutationUnfollowNewsletter     = "9767147403369991"
	mutationFollowNewsletter       = "24404358912487870"
	mutationDeleteNewsletter       = "30062808666639665"

	// desktop & mobile
	queryFetchNewsletterDesktop        = "9779843322044422"
	queryRecommendedNewslettersDesktop = "27256776790637714"
	querySubscribedNewslettersDesktop  = "8621797084555037"
	queryNewsletterSubscribersDesktop  = "25403502652570342"
	mutationMuteNewsletterDesktop      = "5971669009605755" // variables -> {newsletter_id, updates->{description, settings}}, output: xwa2_newsletter_update -> NewsletterMetadata without viewer meta
	mutationUnmuteNewsletterDesktop    = "6104029483058502"
	mutationUpdateNewsletterDesktop    = "7839742399440946"
	mutationCreateNewsletterDesktop    = "27527996220149684"
	mutationUnfollowNewsletterDesktop  = "8782612271820087"
	mutationFollowNewsletterDesktop    = "8621797084555037"
)

func convertQueryID(cli *Client, queryID string) string {
	if payload := cli.Store.GetClientPayload(); payload.GetUserAgent().Platform == waWa6.ClientPayload_UserAgent_MACOS.Enum() || payload.GetWebInfo() == nil {
		switch queryID {
		case queryFetchNewsletter:
			return queryFetchNewsletterDesktop
		case queryRecommendedNewsletters:
			return queryRecommendedNewslettersDesktop
		case querySubscribedNewsletters:
			return querySubscribedNewslettersDesktop
		case queryNewsletterSubscribers:
			return queryNewsletterSubscribersDesktop
		case mutationMuteNewsletter:
			return mutationMuteNewsletterDesktop
		case mutationUnmuteNewsletter:
			return mutationUnmuteNewsletterDesktop
		case mutationUpdateNewsletter:
			return mutationUpdateNewsletterDesktop
		case mutationCreateNewsletter:
			return mutationCreateNewsletterDesktop
		case mutationUnfollowNewsletter:
			return mutationUnfollowNewsletterDesktop
		case mutationFollowNewsletter:
			return mutationFollowNewsletterDesktop
		case mutationDeleteNewsletter:
			return ""
		default:
			if isWebOnlyNewsletterMexID(queryID) {
				return ""
			}
			return queryID
		}
	} else {
		return queryID
	}
}

// usesDesktopMexIDs reports whether convertQueryID picks the desktop queries, which
// have other variables and responses than the ones of WhatsApp Web.
func usesDesktopMexIDs(cli *Client) bool {
	return convertQueryID(cli, mutationFollowNewsletter) != mutationFollowNewsletter
}

func (cli *Client) sendMexIQ(ctx context.Context, queryID string, variables any) (json.RawMessage, error) {
	if store.BaseClientPayload.GetUserAgent().GetPlatform() == waWa6.ClientPayload_UserAgent_MACOS {
		return nil, fmt.Errorf("argo decoding is currently broken")
	}
	queryID = convertQueryID(cli, queryID)
	if queryID == "" {
		return nil, fmt.Errorf("MEX query is unsupported for this client platform")
	}
	payload, err := json.Marshal(map[string]any{
		"variables": variables,
	})
	if err != nil {
		return nil, err
	}
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "w:mex",
		Type:      iqGet,
		To:        types.ServerJID,
		Content: []waBinary.Node{{
			Tag: "query",
			Attrs: waBinary.Attrs{
				"query_id": queryID,
			},
			Content: payload,
		}},
	})
	if err != nil {
		return nil, err
	}
	result, ok := resp.GetOptionalChildByTag("result")
	if !ok {
		return nil, &ElementMissingError{Tag: "result", In: "mex response"}
	}
	resultContent, ok := result.Content.([]byte)
	if !ok {
		return nil, fmt.Errorf("unexpected content type %T in mex response", result.Content)
	}
	if result.AttrGetter().OptionalString("format") == "argo" {
		return nil, fmt.Errorf("argo decoding is currently broken")
	} else {
		var gqlResp types.GraphQLResponse
		err = json.Unmarshal(resultContent, &gqlResp)
		if err != nil {
			return nil, fmt.Errorf("failed to unmarshal graphql response: %w", err)
		} else if len(gqlResp.Errors) > 0 {
			return gqlResp.Data, fmt.Errorf("graphql error: %w", gqlResp.Errors)
		}
		return gqlResp.Data, nil
	}
}

type respGetNewsletterInfo struct {
	Newsletter *types.NewsletterMetadata `json:"xwa2_newsletter"`
}

func (cli *Client) getNewsletterInfo(ctx context.Context, input map[string]any, fetchViewerMeta bool) (*types.NewsletterMetadata, error) {
	data, err := cli.sendMexIQ(ctx, queryFetchNewsletter, map[string]any{
		"fetch_creation_time":   true,
		"fetch_full_image":      true,
		"fetch_viewer_metadata": fetchViewerMeta,
		"input":                 input,
	})
	var respData respGetNewsletterInfo
	if data != nil {
		jsonErr := json.Unmarshal(data, &respData)
		if err == nil && jsonErr != nil {
			err = jsonErr
		}
	}
	return respData.Newsletter, err
}

// GetNewsletterInfo gets the info of a newsletter that you're joined to.
func (cli *Client) GetNewsletterInfo(ctx context.Context, jid types.JID) (*types.NewsletterMetadata, error) {
	return cli.getNewsletterInfo(ctx, map[string]any{
		"key":  jid.String(),
		"type": types.NewsletterKeyTypeJID,
	}, true)
}

// GetNewsletterInfoWithInvite gets the info of a newsletter with an invite link.
//
// You can either pass the full link (https://whatsapp.com/channel/...) or just the `...` part.
//
// Note that the ViewerMeta field of the returned NewsletterMetadata will be nil.
func (cli *Client) GetNewsletterInfoWithInvite(ctx context.Context, key string) (*types.NewsletterMetadata, error) {
	return cli.getNewsletterInfo(ctx, map[string]any{
		"key":  stripURLPrefix(key, NewsletterLinkPrefix),
		"type": types.NewsletterKeyTypeInvite,
	}, false)
}

type respGetSubscribedNewsletters struct {
	Newsletters []*types.NewsletterMetadata `json:"xwa2_newsletter_subscribed"`
}

// GetSubscribedNewsletters gets the info of all newsletters that you're joined to.
func (cli *Client) GetSubscribedNewsletters(ctx context.Context) ([]*types.NewsletterMetadata, error) {
	data, err := cli.sendMexIQ(ctx, querySubscribedNewsletters, map[string]any{})
	var respData respGetSubscribedNewsletters
	if data != nil {
		jsonErr := json.Unmarshal(data, &respData)
		if err == nil && jsonErr != nil {
			err = jsonErr
		}
	}
	return respData.Newsletters, err
}

type CreateNewsletterParams struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Picture     []byte `json:"picture,omitempty"`
}

type respCreateNewsletter struct {
	Newsletter *types.NewsletterMetadata `json:"xwa2_newsletter_create"`
}

// CreateNewsletter creates a new WhatsApp channel.
func (cli *Client) CreateNewsletter(ctx context.Context, params CreateNewsletterParams) (*types.NewsletterMetadata, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	inputName := "input"
	if usesDesktopMexIDs(cli) {
		inputName = "newsletter_input"
	}
	resp, err := sendNewsletterMexOp(cli, ctx, mex.CreateNewsletter, map[string]any{
		inputName: &params,
	})
	if err != nil {
		return nil, err
	}
	var respData respCreateNewsletter
	err = json.Unmarshal(resp, &respData)
	if err != nil {
		return nil, err
	}
	if respData.Newsletter == nil {
		return nil, fmt.Errorf("create newsletter response is missing xwa2_newsletter_create")
	}
	return respData.Newsletter, nil
}

// UpdateNewsletterParams specifies the fields to update on a WhatsApp channel.
// Nil pointer fields are left unchanged. To clear a description, pass a pointer to an empty string.
// To remove the channel picture, set RemovePicture to true and leave Picture empty.
type UpdateNewsletterParams struct {
	Name          *string
	Description   *string
	Picture       []byte
	RemovePicture bool
	ReactionCodes *types.NewsletterReactionsMode
}

type updateNewsletterReactionCodesInput struct {
	Value string `json:"value"`
}

type updateNewsletterSettingsInput struct {
	ReactionCodes *updateNewsletterReactionCodesInput `json:"reaction_codes,omitempty"`
}

type updateNewsletterUpdatesInput struct {
	Name        *string                        `json:"name,omitempty"`
	Description *string                        `json:"description,omitempty"`
	Picture     *string                        `json:"picture,omitempty"`
	Settings    *updateNewsletterSettingsInput `json:"settings"`
}

type updateNewsletterVariables struct {
	NewsletterID string                       `json:"newsletter_id"`
	Updates      updateNewsletterUpdatesInput `json:"updates"`
}

func mapNewsletterReactionCodesInput(mode types.NewsletterReactionsMode) (string, error) {
	switch types.NewsletterReactionsMode(strings.ToLower(string(mode))) {
	case types.NewsletterReactionsModeAll:
		return "ALL", nil
	case types.NewsletterReactionsModeBasic:
		return "BASIC", nil
	case types.NewsletterReactionsModeNone:
		return "NONE", nil
	case types.NewsletterReactionsModeBlocklist:
		return "BLOCKLIST", nil
	default:
		return "", fmt.Errorf("invalid newsletter reaction codes mode %q", mode)
	}
}

func buildUpdateNewsletterVariables(jid types.JID, params UpdateNewsletterParams) (updateNewsletterVariables, error) {
	if err := validateNewsletterJID(jid); err != nil {
		return updateNewsletterVariables{}, err
	}
	if params.RemovePicture && len(params.Picture) > 0 {
		return updateNewsletterVariables{}, fmt.Errorf("cannot both set and remove newsletter picture")
	}
	updates := updateNewsletterUpdatesInput{
		Name:        params.Name,
		Description: params.Description,
	}
	hasUpdate := params.Name != nil || params.Description != nil
	if params.RemovePicture {
		empty := ""
		updates.Picture = &empty
		hasUpdate = true
	} else if len(params.Picture) > 0 {
		encoded := base64.StdEncoding.EncodeToString(params.Picture)
		updates.Picture = &encoded
		hasUpdate = true
	}
	if params.ReactionCodes != nil {
		value, err := mapNewsletterReactionCodesInput(*params.ReactionCodes)
		if err != nil {
			return updateNewsletterVariables{}, err
		}
		updates.Settings = &updateNewsletterSettingsInput{
			ReactionCodes: &updateNewsletterReactionCodesInput{Value: value},
		}
		hasUpdate = true
	}
	if !hasUpdate {
		return updateNewsletterVariables{}, fmt.Errorf("at least one newsletter update field is required")
	}
	return updateNewsletterVariables{
		NewsletterID: jid.String(),
		Updates:      updates,
	}, nil
}

type respUpdateNewsletter struct {
	Newsletter *types.NewsletterMetadata `json:"xwa2_newsletter_update"`
}

// UpdateNewsletter updates a WhatsApp channel's name, description, picture, or reaction codes setting.
func (cli *Client) UpdateNewsletter(ctx context.Context, jid types.JID, params UpdateNewsletterParams) (*types.NewsletterMetadata, error) {
	variables, err := buildUpdateNewsletterVariables(jid, params)
	if err != nil {
		return nil, err
	}
	resp, err := sendNewsletterMexOp(cli, ctx, mex.UpdateNewsletter, variables)
	if err != nil {
		return nil, err
	}
	var respData respUpdateNewsletter
	if err = json.Unmarshal(resp, &respData); err != nil {
		return nil, fmt.Errorf("decode newsletter update response: %w", err)
	}
	if respData.Newsletter == nil {
		return nil, fmt.Errorf("newsletter update response is missing xwa2_newsletter_update")
	}
	return respData.Newsletter, nil
}

// AcceptTOSNotice accepts a ToS notice.
//
// To accept the terms for creating newsletters, use
//
//	cli.AcceptTOSNotice("20601218", "5")
func (cli *Client) AcceptTOSNotice(ctx context.Context, noticeID, stage string) error {
	_, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "tos",
		Type:      iqSet,
		To:        types.ServerJID,
		Content: []waBinary.Node{{
			Tag: "notice",
			Attrs: waBinary.Attrs{
				"id":    noticeID,
				"stage": stage,
			},
		}},
	})
	return err
}

type newsletterMutationStateResponse struct {
	ID    string `json:"id"`
	State *struct {
		Type types.NewsletterState `json:"type"`
	} `json:"state"`
}

func validateNewsletterMutationState(resp *newsletterMutationStateResponse, discriminator string, requested types.JID) error {
	if resp == nil {
		return fmt.Errorf("newsletter response is missing %s", discriminator)
	}
	if resp.ID != "" && resp.ID != requested.String() {
		return fmt.Errorf("newsletter response ID %q does not match %q", resp.ID, requested)
	}
	if resp.State != nil {
		switch resp.State.Type {
		case types.NewsletterStateDeleted, types.NewsletterStateNonExisting:
			return fmt.Errorf("newsletter %s is %s", requested, resp.State.Type)
		case types.NewsletterStateSuspended:
			return fmt.Errorf("newsletter %s is suspended", requested)
		}
	}
	return nil
}

type updateNewsletterUserSettingInput struct {
	NewsletterID string                           `json:"newsletter_id"`
	Type         types.NewsletterUserSettingType  `json:"type"`
	Value        types.NewsletterUserSettingValue `json:"value"`
}

type updateNewsletterUserSettingVariables struct {
	Input updateNewsletterUserSettingInput `json:"input"`
}

func buildUpdateNewsletterUserSettingVariables(jid types.JID, setting types.NewsletterUserSetting) (updateNewsletterUserSettingVariables, error) {
	if err := validateNewsletterJID(jid); err != nil {
		return updateNewsletterUserSettingVariables{}, err
	}
	switch setting.Type {
	case types.NewsletterUserSettingMuteAdminActivity, types.NewsletterUserSettingMuteFollowerActivity:
	default:
		return updateNewsletterUserSettingVariables{}, fmt.Errorf("invalid newsletter user setting type %q", setting.Type)
	}
	switch setting.Value {
	case types.NewsletterUserSettingOn, types.NewsletterUserSettingOff:
	default:
		return updateNewsletterUserSettingVariables{}, fmt.Errorf("invalid newsletter user setting value %q", setting.Value)
	}
	return updateNewsletterUserSettingVariables{
		Input: updateNewsletterUserSettingInput{
			NewsletterID: jid.String(),
			Type:         setting.Type,
			Value:        setting.Value,
		},
	}, nil
}

// UpdateNewsletterUserSetting updates a per-user notification setting on a WhatsApp channel.
func (cli *Client) UpdateNewsletterUserSetting(ctx context.Context, jid types.JID, setting types.NewsletterUserSetting) error {
	variables, err := buildUpdateNewsletterUserSettingVariables(jid, setting)
	if err != nil {
		return err
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.UpdateNewsletterUserSetting, variables)
	if err != nil {
		return err
	}
	var resp struct {
		Result *newsletterMutationStateResponse `json:"xwa2_newsletter_update_user_setting"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("decode newsletter user setting response: %w", err)
	}
	return validateNewsletterMutationState(resp.Result, "xwa2_newsletter_update_user_setting", jid)
}

// NewsletterToggleMute changes the mute status of a newsletter.
func (cli *Client) NewsletterToggleMute(ctx context.Context, jid types.JID, mute bool) error {
	if cli == nil {
		return ErrClientIsNil
	}
	if usesDesktopMexIDs(cli) {
		query := mutationUnmuteNewsletter
		if mute {
			query = mutationMuteNewsletter
		}
		_, err := cli.sendMexIQ(ctx, query, map[string]any{
			"newsletter_id": jid.String(),
		})
		return err
	}
	val := types.NewsletterUserSettingOff
	if mute {
		val = types.NewsletterUserSettingOn
	}
	return cli.UpdateNewsletterUserSetting(ctx, jid, types.NewsletterUserSetting{
		Type:  types.NewsletterUserSettingMuteAdminActivity,
		Value: val,
	})
}

// FollowNewsletter makes the user follow (join) a WhatsApp channel.
func (cli *Client) FollowNewsletter(ctx context.Context, jid types.JID) error {
	if err := validateNewsletterJID(jid); err != nil {
		return err
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.JoinNewsletter, map[string]any{
		"newsletter_id": jid.String(),
	})
	if err != nil || usesDesktopMexIDs(cli) {
		return err
	}
	var resp struct {
		Result *newsletterMutationStateResponse `json:"xwa2_newsletter_join_v2"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("decode newsletter join response: %w", err)
	}
	return validateNewsletterMutationState(resp.Result, "xwa2_newsletter_join_v2", jid)
}

// UnfollowNewsletter makes the user unfollow (leave) a WhatsApp channel.
func (cli *Client) UnfollowNewsletter(ctx context.Context, jid types.JID) error {
	if err := validateNewsletterJID(jid); err != nil {
		return err
	}
	data, err := sendNewsletterMexOp(cli, ctx, mex.LeaveNewsletter, map[string]any{
		"newsletter_id": jid.String(),
	})
	if err != nil || usesDesktopMexIDs(cli) {
		return err
	}
	var resp struct {
		Result *newsletterMutationStateResponse `json:"xwa2_newsletter_leave_v2"`
	}
	if err = json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("decode newsletter leave response: %w", err)
	}
	return validateNewsletterMutationState(resp.Result, "xwa2_newsletter_leave_v2", jid)
}

var webOnlyNewsletterMexOps = []mex.OperationName{
	mex.AcceptNewsletterAdminInvite,
	mex.BlockNewsletterUser,
	mex.ChangeNewsletterOwner,
	mex.CreateNewsletterAdminInvite,
	mex.DeleteNewsletter,
	mex.DemoteNewsletterAdmin,
	mex.GetNewsletterAdminCapabilities,
	mex.GetNewsletterAdminInfo,
	mex.GetNewsletterAdminProfiles,
	mex.GetNewsletterFollowers,
	mex.GetNewsletterInsights,
	mex.GetNewsletterPendingAdminInvites,
	mex.PinNewsletterMessages,
	mex.RevokeNewsletterAdminInvite,
	mex.UnpinNewsletterMessages,
	mex.UpdateNewsletterAdminProfile,
	mex.UpdateNewsletterAdminProfileSetting,
	mex.UpdateNewsletterUserSetting,
}

func isWebOnlyNewsletterMexID(queryID string) bool {
	for _, op := range webOnlyNewsletterMexOps {
		if binding, ok := mex.Lookup(op); ok && binding.DocumentID == queryID {
			return true
		}
	}
	return false
}

func sendNewsletterMexOp(cli *Client, ctx context.Context, op mex.OperationName, variables any) (json.RawMessage, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	binding, ok := mex.Lookup(op)
	if !ok {
		return nil, fmt.Errorf("missing %s MEX binding", op)
	}
	return cli.sendMexIQ(ctx, binding.DocumentID, variables)
}

type GetNewsletterMessagesParams struct {
	Count  int
	Before types.MessageServerID
}

// GetNewsletterMessages gets messages in a WhatsApp channel.
func (cli *Client) GetNewsletterMessages(ctx context.Context, jid types.JID, params *GetNewsletterMessagesParams) ([]*types.NewsletterMessage, error) {
	attrs := waBinary.Attrs{
		"type": "jid",
		"jid":  jid,
	}
	if params != nil {
		if params.Count != 0 {
			attrs["count"] = params.Count
		}
		if params.Before != 0 {
			attrs["before"] = params.Before
		}
	}
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "newsletter",
		Type:      iqGet,
		To:        types.ServerJID,
		Content: []waBinary.Node{{
			Tag:   "messages",
			Attrs: attrs,
		}},
	})
	if err != nil {
		return nil, err
	}
	messages, ok := resp.GetOptionalChildByTag("messages")
	if !ok {
		return nil, &ElementMissingError{Tag: "messages", In: "newsletter messages response"}
	}
	return cli.parseNewsletterMessages(&messages), nil
}

type GetNewsletterUpdatesParams struct {
	Count int
	Since time.Time
	After types.MessageServerID
}

// GetNewsletterMessageUpdates gets updates in a WhatsApp channel.
//
// These are the same kind of updates that NewsletterSubscribeLiveUpdates triggers (reaction and view counts).
func (cli *Client) GetNewsletterMessageUpdates(ctx context.Context, jid types.JID, params *GetNewsletterUpdatesParams) ([]*types.NewsletterMessage, error) {
	attrs := waBinary.Attrs{}
	if params != nil {
		if params.Count != 0 {
			attrs["count"] = params.Count
		}
		if !params.Since.IsZero() {
			attrs["since"] = params.Since.Unix()
		}
		if params.After != 0 {
			attrs["after"] = params.After
		}
	}
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "newsletter",
		Type:      iqGet,
		To:        jid,
		Content: []waBinary.Node{{
			Tag:   "message_updates",
			Attrs: attrs,
		}},
	})
	if err != nil {
		return nil, err
	}
	messages, ok := resp.GetOptionalChildByTag("message_updates", "messages")
	if !ok {
		return nil, &ElementMissingError{Tag: "messages", In: "newsletter messages response"}
	}
	return cli.parseNewsletterMessages(&messages), nil
}
