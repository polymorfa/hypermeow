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

func optionalLocalePtr(locale string) *string {
	if locale == "" {
		return nil
	}
	return &locale
}

func parseUnixTimestampJSON(raw json.RawMessage, required bool, label string) (time.Time, error) {
	if len(raw) == 0 || string(raw) == "null" {
		if required {
			return time.Time{}, fmt.Errorf("%s is missing", label)
		}
		return time.Time{}, nil
	}
	text := string(raw)
	if len(text) > 0 && text[0] == '"' {
		if err := json.Unmarshal(raw, &text); err != nil {
			return time.Time{}, fmt.Errorf("decode %s: %w", label, err)
		}
	}
	if text == "" {
		if required {
			return time.Time{}, fmt.Errorf("%s is empty", label)
		}
		return time.Time{}, nil
	}
	secs, err := strconv.ParseInt(text, 10, 64)
	if err != nil || secs < 0 {
		return time.Time{}, fmt.Errorf("invalid %s %q", label, text)
	}
	if secs == 0 {
		return time.Time{}, nil
	}
	return time.Unix(secs, 0).UTC(), nil
}

func parseFlexibleIntJSON(raw json.RawMessage, label string) (int, bool, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return 0, false, nil
	}
	text := string(raw)
	if len(text) > 0 && text[0] == '"' {
		if err := json.Unmarshal(raw, &text); err != nil {
			return 0, false, fmt.Errorf("decode %s: %w", label, err)
		}
	}
	if text == "" {
		return 0, false, nil
	}
	val, err := strconv.ParseInt(text, 10, strconv.IntSize)
	if err != nil || val < 0 {
		return 0, false, fmt.Errorf("invalid %s %q", label, text)
	}
	return int(val), true, nil
}

type wireEnforcementTargetData struct {
	ServerMsgID json.RawMessage `json:"server_msg_id"`
	ServerID    json.RawMessage `json:"server_id"`
	ID          string          `json:"id"`
	Name        string          `json:"name"`
	Picture     *struct {
		ID         string `json:"id"`
		DirectPath string `json:"direct_path"`
	} `json:"picture"`
}

type wireEnforcementExtraData struct {
	IPViolationReportData *struct {
		ReportFBID    string `json:"report_fbid"`
		AppealFormURL string `json:"appeal_form_url"`
		ReporterEmail string `json:"reporter_email"`
		ReporterName  string `json:"reporter_name"`
	} `json:"ip_violation_report_data"`
	EnforcementTargetData *wireEnforcementTargetData `json:"enforcement_target_data"`
	AppealExtraData       *struct {
		AppealFormURL string `json:"appeal_form_url"`
	} `json:"appeal_extra_data"`
	EnforcingEntityData *struct {
		Name string `json:"name"`
	} `json:"enforcing_entity_data"`
	EnforcementOriginWorkflow   string `json:"enforcement_origin_workflow"`
	EnforcementOriginLegalBasis string `json:"enforcement_origin_legal_basis"`
}

type wireBaseEnforcement struct {
	EnforcementID        string                                 `json:"enforcement_id"`
	EnforcementCreation  json.RawMessage                        `json:"enforcement_creation_time"`
	AppealCreation       json.RawMessage                        `json:"appeal_creation_time"`
	AppealState          types.NewsletterAppealState            `json:"appeal_state"`
	ViolationCategory    string                                 `json:"enforcement_violation_category"`
	EnforcementSource    string                                 `json:"enforcement_source"`
	AppealReasonOptions  []types.NewsletterAppealReasonOption   `json:"appeal_reason_options"`
	EnforcementExtraData *wireEnforcementExtraData              `json:"enforcement_extra_data"`
	PolicyInformation    *types.NewsletterEnforcementPolicyInfo `json:"enforcement_policy_information"`
}

func parseEnforcementContentRef(data *wireEnforcementTargetData) (*types.NewsletterEnforcementTargetContent, error) {
	if data == nil {
		return nil, nil
	}
	if id, ok, err := parseFlexibleIntJSON(data.ServerID, "server_id"); err != nil {
		return nil, err
	} else if ok {
		return &types.NewsletterEnforcementTargetContent{
			ContentType: types.NewsletterViolatingContentTypeStatus,
			ServerID:    id,
		}, nil
	}
	if id, ok, err := parseFlexibleIntJSON(data.ServerMsgID, "server_msg_id"); err != nil {
		return nil, err
	} else if ok {
		return &types.NewsletterEnforcementTargetContent{
			ContentType: types.NewsletterViolatingContentTypeMessage,
			ServerID:    id,
		}, nil
	}
	return nil, nil
}

func parseBaseEnforcement(raw wireBaseEnforcement, baseType types.NewsletterEnforcementType) (*types.NewsletterEnforcement, error) {
	if raw.EnforcementID == "" {
		return nil, fmt.Errorf("newsletter enforcement is missing enforcement_id")
	}
	createdAt, err := parseUnixTimestampJSON(raw.EnforcementCreation, true, "enforcement_creation_time")
	if err != nil {
		return nil, err
	}
	appealAt, err := parseUnixTimestampJSON(raw.AppealCreation, false, "appeal_creation_time")
	if err != nil {
		return nil, err
	}
	var extra *types.NewsletterEnforcementExtraData
	if raw.EnforcementExtraData != nil {
		we := raw.EnforcementExtraData
		candidate := &types.NewsletterEnforcementExtraData{
			OriginWorkflow:   we.EnforcementOriginWorkflow,
			OriginLegalBasis: we.EnforcementOriginLegalBasis,
		}
		hasAny := candidate.OriginWorkflow != "" || candidate.OriginLegalBasis != ""
		if we.IPViolationReportData != nil {
			candidate.IPViolationReportData = &types.NewsletterIPViolationReportData{
				ReportFBID:    we.IPViolationReportData.ReportFBID,
				AppealFormURL: we.IPViolationReportData.AppealFormURL,
				ReporterEmail: we.IPViolationReportData.ReporterEmail,
				ReporterName:  we.IPViolationReportData.ReporterName,
			}
			hasAny = true
		}
		if we.AppealExtraData != nil && we.AppealExtraData.AppealFormURL != "" {
			candidate.AppealFormURL = we.AppealExtraData.AppealFormURL
			hasAny = true
		}
		if we.EnforcingEntityData != nil && we.EnforcingEntityData.Name != "" {
			candidate.EnforcingEntityName = we.EnforcingEntityData.Name
			hasAny = true
		}
		if we.EnforcementTargetData != nil {
			targetContent, err := parseEnforcementContentRef(we.EnforcementTargetData)
			if err != nil {
				return nil, err
			}
			if targetContent != nil {
				candidate.TargetContent = targetContent
				hasAny = true
			}
			if we.EnforcementTargetData.ID != "" || we.EnforcementTargetData.Name != "" {
				ap := &types.NewsletterEnforcementAdminProfile{
					ID:   we.EnforcementTargetData.ID,
					Name: we.EnforcementTargetData.Name,
				}
				if we.EnforcementTargetData.Picture != nil {
					ap.PictureID = we.EnforcementTargetData.Picture.ID
					ap.PictureDirectPath = we.EnforcementTargetData.Picture.DirectPath
				}
				candidate.AdminProfile = ap
				hasAny = true
			}
		}
		if hasAny {
			extra = candidate
		}
	}
	// Derive inform variants strictly from structured target data, never from localized text.
	resolvedType := baseType
	if extra != nil && extra.TargetContent != nil {
		switch baseType {
		case types.NewsletterEnforcementTypeSuspend:
			resolvedType = types.NewsletterEnforcementTypeSuspendInform
		case types.NewsletterEnforcementTypeGeosuspend:
			resolvedType = types.NewsletterEnforcementTypeGeosuspendInform
		}
	}
	reasons := raw.AppealReasonOptions
	if reasons == nil {
		reasons = []types.NewsletterAppealReasonOption{}
	}
	return &types.NewsletterEnforcement{
		EnforcementID:     raw.EnforcementID,
		EnforcementType:   resolvedType,
		CreationTime:      createdAt,
		AppealCreation:    appealAt,
		AppealState:       raw.AppealState,
		ViolationCategory: raw.ViolationCategory,
		EnforcementSource: raw.EnforcementSource,
		AppealReasons:     reasons,
		ExtraData:         extra,
		PolicyInformation: raw.PolicyInformation,
	}, nil
}

type newsletterEnforcementsVariables struct {
	NewsletterID string  `json:"newsletter_id"`
	Locale       *string `json:"locale"`
}

// GetNewsletterEnforcements fetches channel enforcement alerts for a channel.
//
// The locale parameter controls localized display copy returned in PolicyInformation
// and AppealReasons[].Label; structured fields such as EnforcementType and AppealState
// remain authoritative regardless of locale.
func (cli *Client) GetNewsletterEnforcements(
	ctx context.Context,
	jid types.JID,
	locale string,
) (*types.NewsletterEnforcements, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if err := validateNewsletterJID(jid); err != nil {
		return nil, err
	}
	binding, ok := mex.Lookup(mex.NewsletterEnforcements)
	if !ok {
		return nil, fmt.Errorf("missing NewsletterEnforcements MEX binding")
	}
	data, err := cli.sendMexIQ(ctx, binding.DocumentID, newsletterEnforcementsVariables{
		NewsletterID: jid.String(),
		Locale:       optionalLocalePtr(locale),
	})
	if err != nil {
		return nil, fmt.Errorf("get newsletter enforcements: %w", err)
	}
	var resp struct {
		Enforcements *struct {
			AdminProfiles           []wireBaseEnforcement `json:"admin_profiles"`
			ProfilePictureDeletions []wireBaseEnforcement `json:"profile_picture_deletions"`
			Suspensions             []wireBaseEnforcement `json:"suspensions"`
			ViolatingMessages       []struct {
				BaseEnforcementData *wireBaseEnforcement       `json:"base_enforcement_data"`
				ContentData         *wireEnforcementTargetData `json:"content_data"`
			} `json:"violating_messages"`
			Geosuspensions []struct {
				BaseEnforcementData *wireBaseEnforcement `json:"base_enforcement_data"`
				CountryCodes        []string             `json:"country_codes"`
			} `json:"geosuspensions"`
		} `json:"xwa2_channel_enforcements"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode newsletter enforcements response: %w", err)
	}
	if resp.Enforcements == nil {
		return nil, fmt.Errorf("newsletter enforcements response is missing xwa2_channel_enforcements")
	}
	out := &types.NewsletterEnforcements{
		Suspensions:             make([]*types.NewsletterEnforcement, 0, len(resp.Enforcements.Suspensions)),
		GeoSuspensions:          make([]*types.NewsletterEnforcement, 0, len(resp.Enforcements.Geosuspensions)),
		ViolatingMessages:       make([]*types.NewsletterEnforcement, 0, len(resp.Enforcements.ViolatingMessages)),
		ProfilePictureDeletions: make([]*types.NewsletterEnforcement, 0, len(resp.Enforcements.ProfilePictureDeletions)),
		AdminProfiles:           make([]*types.NewsletterEnforcement, 0, len(resp.Enforcements.AdminProfiles)),
	}
	for _, raw := range resp.Enforcements.AdminProfiles {
		item, err := parseBaseEnforcement(raw, types.NewsletterEnforcementTypeAdminProfile)
		if err != nil {
			return nil, err
		}
		out.AdminProfiles = append(out.AdminProfiles, item)
	}
	for _, raw := range resp.Enforcements.ProfilePictureDeletions {
		item, err := parseBaseEnforcement(raw, types.NewsletterEnforcementTypeProfilePictureDeletion)
		if err != nil {
			return nil, err
		}
		out.ProfilePictureDeletions = append(out.ProfilePictureDeletions, item)
	}
	for _, raw := range resp.Enforcements.Suspensions {
		item, err := parseBaseEnforcement(raw, types.NewsletterEnforcementTypeSuspend)
		if err != nil {
			return nil, err
		}
		out.Suspensions = append(out.Suspensions, item)
	}
	for _, raw := range resp.Enforcements.ViolatingMessages {
		if raw.BaseEnforcementData == nil {
			return nil, fmt.Errorf("violating_messages entry is missing base_enforcement_data")
		}
		item, err := parseBaseEnforcement(*raw.BaseEnforcementData, types.NewsletterEnforcementTypeViolatingMessage)
		if err != nil {
			return nil, err
		}
		content, err := parseEnforcementContentRef(raw.ContentData)
		if err != nil {
			return nil, err
		}
		item.ViolatingContent = content
		out.ViolatingMessages = append(out.ViolatingMessages, item)
	}
	for _, raw := range resp.Enforcements.Geosuspensions {
		if raw.BaseEnforcementData == nil {
			return nil, fmt.Errorf("geosuspensions entry is missing base_enforcement_data")
		}
		item, err := parseBaseEnforcement(*raw.BaseEnforcementData, types.NewsletterEnforcementTypeGeosuspend)
		if err != nil {
			return nil, err
		}
		item.CountryCodes = normalizeStringSlice(raw.CountryCodes)
		out.GeoSuspensions = append(out.GeoSuspensions, item)
	}
	return out, nil
}

// CreateNewsletterEnforcementAppealParams configures an enforcement appeal submission.
type CreateNewsletterEnforcementAppealParams struct {
	EnforcementID          string
	Reason                 string
	AdditionalAppealReason string
	Locale                 string
}

type newsletterCreateEnforcementAppealVariables struct {
	Input newsletterCreateEnforcementAppealInput `json:"input"`
}

type newsletterCreateEnforcementAppealInput struct {
	EntityID               string  `json:"entity_id"`
	EnforcementID          string  `json:"enforcement_id"`
	AppealReason           string  `json:"appeal_reason,omitempty"`
	AdditionalAppealReason string  `json:"additional_appeal_reason,omitempty"`
	Locale                 *string `json:"locale"`
}

// CreateNewsletterEnforcementAppeal submits an appeal for a channel enforcement.
func (cli *Client) CreateNewsletterEnforcementAppeal(
	ctx context.Context,
	jid types.JID,
	params CreateNewsletterEnforcementAppealParams,
) (*types.NewsletterEnforcementAppealResult, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if err := validateNewsletterJID(jid); err != nil {
		return nil, err
	}
	if strings.TrimSpace(params.EnforcementID) == "" {
		return nil, fmt.Errorf("enforcement ID must not be empty")
	}
	binding, ok := mex.Lookup(mex.NewsletterCreateEnforcementAppeal)
	if !ok {
		return nil, fmt.Errorf("missing NewsletterCreateEnforcementAppeal MEX binding")
	}
	data, err := cli.sendMexIQ(ctx, binding.DocumentID, newsletterCreateEnforcementAppealVariables{
		Input: newsletterCreateEnforcementAppealInput{
			EntityID:               jid.String(),
			EnforcementID:          params.EnforcementID,
			AppealReason:           params.Reason,
			AdditionalAppealReason: params.AdditionalAppealReason,
			Locale:                 optionalLocalePtr(params.Locale),
		},
	})
	if err != nil {
		return nil, fmt.Errorf("create newsletter enforcement appeal: %w", err)
	}
	var resp struct {
		Appeal *struct {
			AppealCreationTime json.RawMessage             `json:"appeal_creation_time"`
			AppealState        types.NewsletterAppealState `json:"appeal_state"`
		} `json:"xwa2_create_enforcement_appeal"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode newsletter enforcement appeal response: %w", err)
	}
	if resp.Appeal == nil {
		return nil, fmt.Errorf("newsletter enforcement appeal response is missing xwa2_create_enforcement_appeal")
	}
	createdAt, err := parseUnixTimestampJSON(resp.Appeal.AppealCreationTime, false, "appeal_creation_time")
	if err != nil {
		return nil, err
	}
	return &types.NewsletterEnforcementAppealResult{
		CreationTime: createdAt,
		State:        resp.Appeal.AppealState,
	}, nil
}

type wireChannelReport struct {
	ReportID            string                               `json:"report_id"`
	Status              types.NewsletterReportStatus         `json:"status"`
	CreationTime        json.RawMessage                      `json:"creation_time"`
	LastUpdateTime      json.RawMessage                      `json:"last_update_time"`
	ChannelName         string                               `json:"channel_name"`
	ChannelJID          string                               `json:"channel_jid"`
	AppealReasonOptions []types.NewsletterAppealReasonOption `json:"appeal_reason_options"`
	ReportedContentData *struct {
		ServerMsgID      json.RawMessage `json:"server_msg_id"`
		ServerID         json.RawMessage `json:"server_id"`
		ServerResponseID json.RawMessage `json:"server_response_id"`
		NotifyName       string          `json:"notify_name"`
		QuestionData     *struct {
			ServerMsgID json.RawMessage `json:"server_msg_id"`
		} `json:"question_data"`
	} `json:"reported_content_data"`
	Appeal *struct {
		State        types.NewsletterAppealState `json:"state"`
		AppealReason string                      `json:"appeal_reason"`
		CreationTime json.RawMessage             `json:"creation_time"`
		ReportID     string                      `json:"report_id"`
		AppealID     string                      `json:"appeal_id"`
	} `json:"appeal"`
}

func parseWireChannelReport(raw wireChannelReport) (*types.NewsletterReport, error) {
	if raw.ReportID == "" {
		return nil, fmt.Errorf("channel report is missing report_id")
	}
	createdAt, err := parseUnixTimestampJSON(raw.CreationTime, true, "report creation_time")
	if err != nil {
		return nil, err
	}
	updatedAt, err := parseUnixTimestampJSON(raw.LastUpdateTime, false, "report last_update_time")
	if err != nil {
		return nil, err
	}
	var channelJID types.JID
	if raw.ChannelJID != "" {
		channelJID, err = types.ParseJID(raw.ChannelJID)
		if err != nil {
			return nil, fmt.Errorf("parse report channel_jid %q: %w", raw.ChannelJID, err)
		}
	}
	contentData := types.NewsletterReportContentData{
		ContentType: types.NewsletterReportContentTypeChannel,
	}
	if rcd := raw.ReportedContentData; rcd != nil {
		if len(rcd.ServerID) > 0 && string(rcd.ServerID) != "null" {
			var statusID string
			if rcd.ServerID[0] == '"' {
				if err := json.Unmarshal(rcd.ServerID, &statusID); err != nil {
					return nil, fmt.Errorf("decode reported status server_id: %w", err)
				}
			} else {
				statusID = string(rcd.ServerID)
			}
			contentData = types.NewsletterReportContentData{
				ContentType:    types.NewsletterReportContentTypeStatus,
				StatusServerID: statusID,
			}
		} else if respID, ok, err := parseFlexibleIntJSON(rcd.ServerResponseID, "server_response_id"); err != nil {
			return nil, err
		} else if ok {
			var qID int
			if rcd.QuestionData != nil {
				qID, _, err = parseFlexibleIntJSON(rcd.QuestionData.ServerMsgID, "question_data.server_msg_id")
				if err != nil {
					return nil, err
				}
			}
			contentData = types.NewsletterReportContentData{
				ContentType:      types.NewsletterReportContentTypeResponse,
				ResponseServerID: respID,
				QuestionServerID: qID,
				NotifyName:       rcd.NotifyName,
			}
		} else if msgID, ok, err := parseFlexibleIntJSON(rcd.ServerMsgID, "server_msg_id"); err != nil {
			return nil, err
		} else if ok {
			contentData = types.NewsletterReportContentData{
				ContentType:     types.NewsletterReportContentTypeMessage,
				MessageServerID: msgID,
			}
		}
	}
	var appeal *types.NewsletterReportAppeal
	if raw.Appeal != nil {
		appealCreated, err := parseUnixTimestampJSON(raw.Appeal.CreationTime, false, "report appeal creation_time")
		if err != nil {
			return nil, err
		}
		appeal = &types.NewsletterReportAppeal{
			State:        raw.Appeal.State,
			Reason:       raw.Appeal.AppealReason,
			CreationTime: appealCreated,
			ReportID:     raw.Appeal.ReportID,
			AppealID:     raw.Appeal.AppealID,
		}
	}
	reasons := raw.AppealReasonOptions
	if reasons == nil {
		reasons = []types.NewsletterAppealReasonOption{}
	}
	return &types.NewsletterReport{
		ReportID:            raw.ReportID,
		Status:              raw.Status,
		CreationTime:        createdAt,
		LastUpdateTime:      updatedAt,
		ChannelName:         raw.ChannelName,
		ChannelJID:          channelJID,
		AppealReasonOptions: reasons,
		ContentData:         contentData,
		Appeal:              appeal,
	}, nil
}

type newsletterReportsVariables struct {
	Locale *string `json:"locale"`
}

// GetNewsletterReports fetches the current user's channel report history and statuses.
func (cli *Client) GetNewsletterReports(ctx context.Context, locale string) ([]*types.NewsletterReport, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	binding, ok := mex.Lookup(mex.NewsletterReports)
	if !ok {
		return nil, fmt.Errorf("missing NewsletterReports MEX binding")
	}
	data, err := cli.sendMexIQ(ctx, binding.DocumentID, newsletterReportsVariables{
		Locale: optionalLocalePtr(locale),
	})
	if err != nil {
		return nil, fmt.Errorf("get newsletter reports: %w", err)
	}
	var resp struct {
		Reports *struct {
			ChannelsReports []wireChannelReport `json:"channels_reports"`
		} `json:"xwa2_channels_reports"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode newsletter reports response: %w", err)
	}
	if resp.Reports == nil {
		return nil, fmt.Errorf("newsletter reports response is missing xwa2_channels_reports")
	}
	out := make([]*types.NewsletterReport, 0, len(resp.Reports.ChannelsReports))
	for _, raw := range resp.Reports.ChannelsReports {
		item, err := parseWireChannelReport(raw)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, nil
}

type newsletterCreateReportAppealVariables struct {
	ReportID string `json:"report_id"`
	Reason   string `json:"reason,omitempty"`
}

// CreateNewsletterReportAppeal submits an appeal for a channel report decision.
func (cli *Client) CreateNewsletterReportAppeal(
	ctx context.Context,
	reportID string,
	reason string,
) (*types.NewsletterReport, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if strings.TrimSpace(reportID) == "" {
		return nil, fmt.Errorf("report ID must not be empty")
	}
	binding, ok := mex.Lookup(mex.NewsletterCreateReportAppeal)
	if !ok {
		return nil, fmt.Errorf("missing NewsletterCreateReportAppeal MEX binding")
	}
	data, err := cli.sendMexIQ(ctx, binding.DocumentID, newsletterCreateReportAppealVariables{
		ReportID: reportID,
		Reason:   reason,
	})
	if err != nil {
		return nil, fmt.Errorf("create newsletter report appeal: %w", err)
	}
	var resp struct {
		Report *wireChannelReport `json:"xwa2_create_channel_report_appeal_v2"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode newsletter report appeal response: %w", err)
	}
	if resp.Report == nil {
		return nil, fmt.Errorf("newsletter report appeal response is missing xwa2_create_channel_report_appeal_v2")
	}
	return parseWireChannelReport(*resp.Report)
}
