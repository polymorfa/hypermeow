// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"reflect"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
)

func TestGetNewsletterEnforcements(t *testing.T) {
	nl := types.NewJID("120363000000000001", types.NewsletterServer)
	cli, sent := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		return makeMexIQResult(req, `{
			"data": {
				"xwa2_channel_enforcements": {
					"suspensions": [{
						"enforcement_id": "enf-sus-1",
						"enforcement_creation_time": "1700000100",
						"appeal_creation_time": null,
						"appeal_state": "NOT_APPEALED",
						"enforcement_violation_category": "SPAM",
						"enforcement_source": "AUTOMATED",
						"appeal_reason_options": [{"reason": "MISTAKE", "label": "Disagreed (localized)"}],
						"enforcement_extra_data": {
							"enforcement_target_data": {"server_msg_id": "44"},
							"appeal_extra_data": {"appeal_form_url": "https://example.test/appeal"}
						},
						"enforcement_policy_information": {
							"overview": "Localized overview",
							"headline": "Localized headline",
							"subtitle": "Localized subtitle",
							"explanation": "Localized explanation",
							"admin_disclaimer": "Localized disclaimer"
						}
					}],
					"geosuspensions": [{
						"base_enforcement_data": {
							"enforcement_id": "enf-geo-1",
							"enforcement_creation_time": "1700000200",
							"appeal_creation_time": "1700000300",
							"appeal_state": "PENDING",
							"enforcement_violation_category": "LEGAL",
							"enforcement_source": "GOVERNMENT",
							"enforcement_extra_data": {
								"enforcement_target_data": {"server_id": "88"},
								"enforcing_entity_data": {"name": "Authority X"},
								"enforcement_origin_workflow": "LEGAL_WORKFLOW",
								"enforcement_origin_legal_basis": "STATUTE_1"
							}
						},
						"country_codes": ["DE", "FR"]
					}],
					"violating_messages": [{
						"base_enforcement_data": {
							"enforcement_id": "enf-msg-1",
							"enforcement_creation_time": "1700000400",
							"appeal_state": "NON_APPEALABLE",
							"enforcement_violation_category": "COPYRIGHT",
							"enforcement_extra_data": {
								"ip_violation_report_data": {
									"report_fbid": "fb-99",
									"appeal_form_url": "https://example.test/ip",
									"reporter_email": "legal@example.test",
									"reporter_name": "Rights Holder"
								}
							}
						},
						"content_data": {"server_msg_id": "55"}
					}],
					"profile_picture_deletions": [{
						"enforcement_id": "enf-pic-1",
						"enforcement_creation_time": "1700000500",
						"appeal_state": "NOT_APPEALED",
						"enforcement_violation_category": "NUDITY"
					}],
					"admin_profiles": [{
						"enforcement_id": "enf-ap-1",
						"enforcement_creation_time": "1700000600",
						"appeal_state": "REJECT",
						"appeal_creation_time": "1700000650",
						"enforcement_extra_data": {
							"enforcement_target_data": {
								"id": "ap-1",
								"name": "Admin Alias",
								"picture": {"id": "pic-ap-1", "direct_path": "/v/ap.jpg"}
							}
						}
					}]
				}
			}
		}`)
	})

	enforcements, err := cli.GetNewsletterEnforcements(context.Background(), nl, "de_DE")
	if err != nil {
		t.Fatal(err)
	}
	vars := assertMexRequest(t, (*sent)[0], "27835373536068060")
	wantVars := map[string]any{
		"newsletter_id": "120363000000000001@newsletter",
		"locale":        "de_DE",
	}
	if !reflect.DeepEqual(vars, wantVars) {
		t.Fatalf("variables = %#v, want %#v", vars, wantVars)
	}

	if len(enforcements.Suspensions) != 1 {
		t.Fatalf("suspensions = %d, want 1", len(enforcements.Suspensions))
	}
	sus := enforcements.Suspensions[0]
	if sus.EnforcementID != "enf-sus-1" || sus.EnforcementType != types.NewsletterEnforcementTypeSuspendInform || sus.AppealState != types.NewsletterAppealStateNotAppealed || !sus.AppealCreation.IsZero() {
		t.Fatalf("unexpected suspension: %+v", sus)
	}
	if sus.ExtraData == nil || sus.ExtraData.TargetContent == nil || sus.ExtraData.TargetContent.ContentType != types.NewsletterViolatingContentTypeMessage || sus.ExtraData.TargetContent.ServerID != 44 {
		t.Fatalf("unexpected suspension target data: %+v", sus.ExtraData)
	}
	if sus.PolicyInformation == nil || sus.PolicyInformation.Headline != "Localized headline" || sus.PolicyInformation.AdminDisclaimer != "Localized disclaimer" {
		t.Fatalf("unexpected localized policy info: %+v", sus.PolicyInformation)
	}

	if len(enforcements.GeoSuspensions) != 1 {
		t.Fatalf("geosuspensions = %d, want 1", len(enforcements.GeoSuspensions))
	}
	geo := enforcements.GeoSuspensions[0]
	if geo.EnforcementType != types.NewsletterEnforcementTypeGeosuspendInform || geo.AppealState != types.NewsletterAppealStatePending || !reflect.DeepEqual(geo.CountryCodes, []string{"DE", "FR"}) {
		t.Fatalf("unexpected geosuspension: %+v", geo)
	}
	if geo.ExtraData == nil || geo.ExtraData.TargetContent == nil || geo.ExtraData.TargetContent.ContentType != types.NewsletterViolatingContentTypeStatus || geo.ExtraData.TargetContent.ServerID != 88 || geo.ExtraData.EnforcingEntityName != "Authority X" {
		t.Fatalf("unexpected geosuspension extra data: %+v", geo.ExtraData)
	}

	if len(enforcements.ViolatingMessages) != 1 {
		t.Fatalf("violating messages = %d, want 1", len(enforcements.ViolatingMessages))
	}
	vm := enforcements.ViolatingMessages[0]
	if vm.ViolatingContent == nil || vm.ViolatingContent.ServerID != 55 || vm.ExtraData == nil || vm.ExtraData.IPViolationReportData == nil || vm.ExtraData.IPViolationReportData.ReportFBID != "fb-99" {
		t.Fatalf("unexpected violating message enforcement: %+v", vm)
	}

	if len(enforcements.ProfilePictureDeletions) != 1 || enforcements.ProfilePictureDeletions[0].EnforcementType != types.NewsletterEnforcementTypeProfilePictureDeletion {
		t.Fatalf("unexpected profile picture deletions: %+v", enforcements.ProfilePictureDeletions)
	}
	if len(enforcements.AdminProfiles) != 1 || enforcements.AdminProfiles[0].ExtraData == nil || enforcements.AdminProfiles[0].ExtraData.AdminProfile == nil || enforcements.AdminProfiles[0].ExtraData.AdminProfile.PictureDirectPath != "/v/ap.jpg" {
		t.Fatalf("unexpected admin profile enforcements: %+v", enforcements.AdminProfiles)
	}

	// Malformed inputs: missing discriminator, missing enforcement_id, bad timestamp.
	for _, body := range []string{
		`{"data":{}}`,
		`{"data":{"xwa2_channel_enforcements":{"suspensions":[{"enforcement_creation_time":"1700000100"}]}}}`,
		`{"data":{"xwa2_channel_enforcements":{"suspensions":[{"enforcement_id":"e1","enforcement_creation_time":"bad"}]}}}`,
	} {
		badCli, _ := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
			return makeMexIQResult(req, body)
		})
		if _, err := badCli.GetNewsletterEnforcements(context.Background(), nl, ""); err == nil {
			t.Fatalf("expected error for malformed enforcements body %s", body)
		}
	}
}

func TestCreateNewsletterEnforcementAppeal(t *testing.T) {
	nl := types.NewJID("120363000000000001", types.NewsletterServer)
	cli, sent := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		return makeMexIQResult(req, `{
			"data": {
				"xwa2_create_enforcement_appeal": {
					"appeal_creation_time": "1700002000",
					"appeal_state": "PENDING"
				}
			}
		}`)
	})

	res, err := cli.CreateNewsletterEnforcementAppeal(context.Background(), nl, CreateNewsletterEnforcementAppealParams{
		EnforcementID:          "enf-sus-1",
		Reason:                 "MISTAKE",
		AdditionalAppealReason: "Context details",
		Locale:                 "en_US",
	})
	if err != nil {
		t.Fatal(err)
	}
	vars := assertMexRequest(t, (*sent)[0], "9848815108513025")
	wantVars := map[string]any{
		"input": map[string]any{
			"entity_id":                "120363000000000001@newsletter",
			"enforcement_id":           "enf-sus-1",
			"appeal_reason":            "MISTAKE",
			"additional_appeal_reason": "Context details",
			"locale":                   "en_US",
		},
	}
	if !reflect.DeepEqual(vars, wantVars) {
		t.Fatalf("variables = %#v, want %#v", vars, wantVars)
	}
	if res.State != types.NewsletterAppealStatePending || res.CreationTime.Unix() != 1700002000 {
		t.Fatalf("unexpected appeal result: %+v", res)
	}

	if _, err := cli.CreateNewsletterEnforcementAppeal(context.Background(), nl, CreateNewsletterEnforcementAppealParams{}); err == nil {
		t.Fatal("expected empty enforcement_id error")
	}
	badCli, _ := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		return makeMexIQResult(req, `{"data":{"xwa2_create_enforcement_appeal":null}}`)
	})
	if _, err := badCli.CreateNewsletterEnforcementAppeal(context.Background(), nl, CreateNewsletterEnforcementAppealParams{EnforcementID: "enf-1"}); err == nil {
		t.Fatal("expected error for null appeal response")
	}
}

func TestGetNewsletterReportsAndCreateReportAppeal(t *testing.T) {
	cli, sent := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		q := req.GetChildByTag("query")
		if q.AttrGetter().String("query_id") == "35936238352686172" {
			return makeMexIQResult(req, `{
				"data": {
					"xwa2_channels_reports": {
						"channels_reports": [
							{
								"report_id": "rep-1",
								"status": "FAIL",
								"creation_time": "1700003000",
								"last_update_time": "1700003100",
								"channel_name": "Channel One",
								"channel_jid": "120363000000000001@newsletter",
								"appeal_reason_options": [{"reason": "WRONG_DECISION", "label": "Wrong decision"}],
								"reported_content_data": {"server_msg_id": "12"},
								"appeal": {
									"state": "NOT_APPEALED",
									"appeal_reason": "",
									"creation_time": null,
									"report_id": "rep-1",
									"appeal_id": ""
								}
							},
							{
								"report_id": "rep-2",
								"status": "PENDING",
								"creation_time": "1700003200",
								"channel_name": "Channel Two",
								"channel_jid": "120363000000000002@newsletter",
								"reported_content_data": {"server_id": "501"}
							},
							{
								"report_id": "rep-3",
								"status": "SUCCESS",
								"creation_time": "1700003300",
								"channel_name": "Channel Three",
								"channel_jid": "120363000000000003@newsletter",
								"reported_content_data": {
									"server_response_id": "9001",
									"notify_name": "Bob",
									"question_data": {"server_msg_id": "105"}
								}
							},
							{
								"report_id": "rep-4",
								"status": "CONTENT_UNAVAILABLE",
								"creation_time": "1700003400",
								"channel_name": "Channel Four",
								"channel_jid": "120363000000000004@newsletter",
								"reported_content_data": null
							}
						]
					}
				}
			}`)
		}
		return makeMexIQResult(req, `{
			"data": {
				"xwa2_create_channel_report_appeal_v2": {
					"report_id": "rep-1",
					"status": "FAIL",
					"creation_time": "1700003000",
					"last_update_time": "1700003500",
					"channel_name": "Channel One",
					"channel_jid": "120363000000000001@newsletter",
					"reported_content_data": {"server_msg_id": "12"},
					"appeal": {
						"state": "PENDING",
						"appeal_reason": "WRONG_DECISION",
						"creation_time": "1700003500",
						"report_id": "rep-1",
						"appeal_id": "app-1"
					}
				}
			}
		}`)
	})

	reports, err := cli.GetNewsletterReports(context.Background(), "en_US")
	if err != nil {
		t.Fatal(err)
	}
	vars := assertMexRequest(t, (*sent)[0], "35936238352686172")
	if !reflect.DeepEqual(vars, map[string]any{"locale": "en_US"}) {
		t.Fatalf("reports vars = %#v", vars)
	}
	if len(reports) != 4 {
		t.Fatalf("got %d reports, want 4", len(reports))
	}
	if reports[0].ContentData.ContentType != types.NewsletterReportContentTypeMessage || reports[0].ContentData.MessageServerID != 12 || reports[0].Appeal == nil || reports[0].Appeal.State != types.NewsletterAppealStateNotAppealed {
		t.Fatalf("unexpected message report: %+v", reports[0])
	}
	if reports[1].ContentData.ContentType != types.NewsletterReportContentTypeStatus || reports[1].ContentData.StatusServerID != "501" {
		t.Fatalf("unexpected status report: %+v", reports[1])
	}
	if reports[2].ContentData.ContentType != types.NewsletterReportContentTypeResponse || reports[2].ContentData.ResponseServerID != 9001 || reports[2].ContentData.QuestionServerID != 105 || reports[2].ContentData.NotifyName != "Bob" {
		t.Fatalf("unexpected response report: %+v", reports[2])
	}
	if reports[3].ContentData.ContentType != types.NewsletterReportContentTypeChannel {
		t.Fatalf("unexpected channel report: %+v", reports[3])
	}

	appealed, err := cli.CreateNewsletterReportAppeal(context.Background(), "rep-1", "WRONG_DECISION")
	if err != nil {
		t.Fatal(err)
	}
	appealVars := assertMexRequest(t, (*sent)[1], "27103316329328467")
	if !reflect.DeepEqual(appealVars, map[string]any{"report_id": "rep-1", "reason": "WRONG_DECISION"}) {
		t.Fatalf("report appeal vars = %#v", appealVars)
	}
	if appealed.Appeal == nil || appealed.Appeal.State != types.NewsletterAppealStatePending || appealed.Appeal.AppealID != "app-1" {
		t.Fatalf("unexpected report appeal result: %+v", appealed)
	}

	if _, err := cli.CreateNewsletterReportAppeal(context.Background(), "   ", "WRONG_DECISION"); err == nil {
		t.Fatal("expected empty report_id error")
	}
	badCli, _ := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		return makeMexIQResult(req, `{"data":{"xwa2_channels_reports":null}}`)
	})
	if _, err := badCli.GetNewsletterReports(context.Background(), ""); err == nil {
		t.Fatal("expected error for null reports response")
	}
}
