// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/json"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

type fakeNewsletterLIDStore struct {
	store.NoopStore
	pnToLID map[types.JID]types.JID
}

func (f *fakeNewsletterLIDStore) GetLIDForPN(_ context.Context, pn types.JID) (types.JID, error) {
	return f.pnToLID[pn], nil
}

func TestGetNewsletterAdminInfoCapabilitiesAndPendingInvites(t *testing.T) {
	jid := types.NewJID("120363000000000001", types.NewsletterServer)
	cli, captured := newTestMexClient(t, func(req capturedMexRequest) (*waBinary.Node, error) {
		switch req.QueryID {
		case "26278439461859188":
			return mexResultNode(`{"data":{"xwa2_newsletter_admin":{"id":"120363000000000001@newsletter","admin_count":4,"admin_profile":{"id":"prof-1","name":"News Desk","picture":{"id":"pic-1","direct_path":"/v/t61/pic"}},"admin_settings":{"admin_profiles_enabled":true}}}}`), nil
		case "9801384413216421":
			return mexResultNode(`{"data":{"xwa2_newsletter_admin":{"id":"120363000000000001@newsletter","capabilities":["INSIGHTS","PINNED_MESSAGES","FUTURE_CAP"]}}}`), nil
		case "28049623068067370":
			return mexResultNode(`{"data":{"xwa2_newsletter_admin":{"id":"120363000000000001@newsletter","pending_admin_invites":[{"user":{"id":"11111@lid"}},{"user":{"id":"22222@lid"}}]}}}`), nil
		default:
			t.Fatalf("unexpected query ID %q", req.QueryID)
			return nil, nil
		}
	})

	info, err := cli.GetNewsletterAdminInfo(context.Background(), jid)
	if err != nil {
		t.Fatalf("GetNewsletterAdminInfo failed: %v", err)
	}
	if info.AdminCount != 4 || !info.AdminProfilesEnabled || info.AdminProfile == nil || info.AdminProfile.ID != "prof-1" || info.AdminProfile.Name != "News Desk" || info.AdminProfile.Picture == nil || info.AdminProfile.Picture.DirectPath != "/v/t61/pic" {
		t.Fatalf("unexpected admin info: %+v", info)
	}

	caps, err := cli.GetNewsletterAdminCapabilities(context.Background(), jid)
	if err != nil {
		t.Fatalf("GetNewsletterAdminCapabilities failed: %v", err)
	}
	if len(caps) != 3 || caps[0] != types.NewsletterCapabilityInsights || caps[1] != types.NewsletterCapabilityPinnedMessages || caps[2] != types.NewsletterCapability("FUTURE_CAP") {
		t.Fatalf("unexpected capabilities: %+v", caps)
	}

	invites, err := cli.GetNewsletterPendingAdminInvites(context.Background(), jid)
	if err != nil {
		t.Fatalf("GetNewsletterPendingAdminInvites failed: %v", err)
	}
	if len(invites) != 2 || invites[0] != types.NewJID("11111", types.HiddenUserServer) || invites[1] != types.NewJID("22222", types.HiddenUserServer) {
		t.Fatalf("unexpected pending invites: %+v", invites)
	}

	if len(*captured) != 3 {
		t.Fatalf("captured %d requests, want 3", len(*captured))
	}
	wantIDs := []string{"26278439461859188", "9801384413216421", "28049623068067370"}
	for i, wantID := range wantIDs {
		assertMexIQEnvelope(t, (*captured)[i], wantID)
		if (*captured)[i].Variables["newsletter_id"] != jid.String() {
			t.Fatalf("req %d newsletter_id = %v", i, (*captured)[i].Variables["newsletter_id"])
		}
	}
}

func TestNewsletterAdminProfilesOperations(t *testing.T) {
	jid := types.NewJID("120363000000000001", types.NewsletterServer)
	cli, captured := newTestMexClient(t, func(req capturedMexRequest) (*waBinary.Node, error) {
		switch req.QueryID {
		case "29890172817338492":
			return mexResultNode(`{"data":{"xwa2_newsletter_admin_profiles":{"admin_profiles":[{"id":"p1","name":"Editor","picture":{"id":"pic1","direct_path":"/p1"}},{"id":"p2","name":""}]}}}`), nil
		case "27871895895845117":
			if req.Variables["admin_profile"] == nil {
				return mexResultNode(`{"data":{"xwa2_newsletter_admin_profile_update":{"id":"120363000000000001@newsletter","state":{"type":"ACTIVE"},"admin_profile":null}}}`), nil
			}
			return mexResultNode(`{"data":{"xwa2_newsletter_admin_profile_update":{"id":"120363000000000001@newsletter","state":{"type":"ACTIVE"},"admin_profile":{"id":"p1","name":"Editor","picture":{"id":"pic2","direct_path":"/p2"}}}}}`), nil
		case "28226671310350649":
			return mexResultNode(`{"data":{"xwa2_newsletter_update":{"id":"120363000000000001@newsletter","state":{"type":"ACTIVE"}}}}`), nil
		default:
			t.Fatalf("unexpected query ID %q", req.QueryID)
			return nil, nil
		}
	})

	profiles, err := cli.GetNewsletterAdminProfiles(context.Background(), jid, []string{"p1", "p2"})
	if err != nil {
		t.Fatalf("GetNewsletterAdminProfiles failed: %v", err)
	}
	if len(profiles) != 1 || profiles[0].ID != "p1" || profiles[0].Name != "Editor" {
		t.Fatalf("unexpected profiles: %+v", profiles)
	}

	updated, err := cli.UpdateNewsletterAdminProfile(context.Background(), jid, &UpdateNewsletterAdminProfileParams{
		Name:    "Editor",
		Picture: []byte{0x0a, 0x0b},
	})
	if err != nil {
		t.Fatalf("UpdateNewsletterAdminProfile set failed: %v", err)
	}
	if updated == nil || updated.ID != "p1" || updated.Picture == nil || updated.Picture.ID != "pic2" {
		t.Fatalf("unexpected updated profile: %+v", updated)
	}

	cleared, err := cli.UpdateNewsletterAdminProfile(context.Background(), jid, nil)
	if err != nil {
		t.Fatalf("UpdateNewsletterAdminProfile clear failed: %v", err)
	}
	if cleared != nil {
		t.Fatalf("expected nil profile on clear, got %+v", cleared)
	}

	if err := cli.SetNewsletterAdminProfilesEnabled(context.Background(), jid, true); err != nil {
		t.Fatalf("SetNewsletterAdminProfilesEnabled failed: %v", err)
	}

	if len(*captured) != 4 {
		t.Fatalf("captured %d requests, want 4", len(*captured))
	}
	assertMexIQEnvelope(t, (*captured)[0], "29890172817338492")
	assertMexIQEnvelope(t, (*captured)[1], "27871895895845117")
	setProfile := (*captured)[1].Variables["admin_profile"].(map[string]any)
	if setProfile["name"] != "Editor" || setProfile["picture"] != "Cgs=" {
		t.Fatalf("unexpected set admin_profile payload: %#v", setProfile)
	}
	assertMexIQEnvelope(t, (*captured)[2], "27871895895845117")
	if val, ok := (*captured)[2].Variables["admin_profile"]; !ok || val != nil {
		t.Fatalf("clear admin_profile should be explicit null, got %#v (ok=%t)", val, ok)
	}
	assertMexIQEnvelope(t, (*captured)[3], "28226671310350649")
	updates := (*captured)[3].Variables["updates"].(map[string]any)
	settings := updates["settings"].(map[string]any)
	if settings["admin_profiles_enabled"] != true {
		t.Fatalf("unexpected admin_profiles_enabled payload: %#v", settings)
	}
}

func TestNewsletterAdminMutationsAndPNToLIDResolution(t *testing.T) {
	jid := types.NewJID("120363000000000001", types.NewsletterServer)
	userLID := types.NewJID("999888777", types.HiddenUserServer)
	userPN := types.NewJID("15559990000", types.DefaultUserServer)

	cli, captured := newTestMexClient(t, func(req capturedMexRequest) (*waBinary.Node, error) {
		switch req.QueryID {
		case "9387141988078609":
			return mexResultNode(`{"data":{"xwa2_newsletter_admin_invite_create":{"id":"120363000000000001@newsletter","invite_expiration_time":"1700086400"}}}`), nil
		case "9580828702035549":
			return mexResultNode(`{"data":{"xwa2_newsletter_admin_invite_accept":{"__typename":"XWA2NewsletterMutationResponse","id":"120363000000000001@newsletter"}}}`), nil
		case "9656078347839416":
			return mexResultNode(`{"data":{"xwa2_newsletter_admin_invite_revoke":{"__typename":"XWA2NewsletterMutationResponse","id":"120363000000000001@newsletter"}}}`), nil
		case "9880997548630971":
			return mexResultNode(`{"data":{"xwa2_newsletter_admin_demote":{"__typename":"XWA2NewsletterMutationResponse","id":"120363000000000001@newsletter"}}}`), nil
		case "9546742745432473":
			return mexResultNode(`{"data":{"xwa2_newsletter_change_owner":{"__typename":"XWA2NewsletterMutationResponse","id":"120363000000000001@newsletter"}}}`), nil
		case "24021389470875463":
			return mexResultNode(`{"data":{"xwa2_newsletter_block_user":{"newsletter_id":"120363000000000001@newsletter"}}}`), nil
		default:
			t.Fatalf("unexpected query ID %q", req.QueryID)
			return nil, nil
		}
	})
	cli.Store.LIDs = &fakeNewsletterLIDStore{
		pnToLID: map[types.JID]types.JID{userPN: userLID},
	}

	exp, err := cli.CreateNewsletterAdminInvite(context.Background(), jid, userPN)
	if err != nil {
		t.Fatalf("CreateNewsletterAdminInvite failed: %v", err)
	}
	if exp.Unix() != 1700086400 {
		t.Fatalf("invite expiration = %d, want 1700086400", exp.Unix())
	}
	if err := cli.AcceptNewsletterAdminInvite(context.Background(), jid); err != nil {
		t.Fatalf("AcceptNewsletterAdminInvite failed: %v", err)
	}
	if err := cli.RevokeNewsletterAdminInvite(context.Background(), jid, userLID); err != nil {
		t.Fatalf("RevokeNewsletterAdminInvite failed: %v", err)
	}
	if err := cli.DemoteNewsletterAdmin(context.Background(), jid, userLID); err != nil {
		t.Fatalf("DemoteNewsletterAdmin failed: %v", err)
	}
	if err := cli.ChangeNewsletterOwner(context.Background(), jid, userLID); err != nil {
		t.Fatalf("ChangeNewsletterOwner failed: %v", err)
	}
	if err := cli.BlockNewsletterUser(context.Background(), jid, 101, 202); err != nil {
		t.Fatalf("BlockNewsletterUser failed: %v", err)
	}

	if len(*captured) != 6 {
		t.Fatalf("captured %d requests, want 6", len(*captured))
	}
	// CreateNewsletterAdminInvite resolved PN to LID.
	assertMexIQEnvelope(t, (*captured)[0], "9387141988078609")
	if (*captured)[0].Variables["user_id"] != userLID.String() {
		t.Fatalf("create invite user_id = %v, want %s", (*captured)[0].Variables["user_id"], userLID)
	}
	assertMexIQEnvelope(t, (*captured)[1], "9580828702035549")
	if _, hasUser := (*captured)[1].Variables["user_id"]; hasUser {
		t.Fatalf("accept invite should not send user_id: %#v", (*captured)[1].Variables)
	}
	assertMexIQEnvelope(t, (*captured)[2], "9656078347839416")
	assertMexIQEnvelope(t, (*captured)[3], "9880997548630971")
	assertMexIQEnvelope(t, (*captured)[4], "9546742745432473")
	for _, idx := range []int{2, 3, 4} {
		if (*captured)[idx].Variables["user_id"] != userLID.String() || (*captured)[idx].Variables["newsletter_id"] != jid.String() {
			t.Fatalf("req %d variables = %#v", idx, (*captured)[idx].Variables)
		}
	}
	assertMexIQEnvelope(t, (*captured)[5], "24021389470875463")
	if (*captured)[5].Variables["newsletter_id"] != jid.String() || (*captured)[5].Variables["server_id"] != "101" || (*captured)[5].Variables["response_server_id"] != "202" {
		t.Fatalf("block user variables = %#v", (*captured)[5].Variables)
	}
}

func TestNewsletterAdminValidationAndMalformedResponses(t *testing.T) {
	jid := types.NewJID("120363000000000001", types.NewsletterServer)
	userLID := types.NewJID("999888777", types.HiddenUserServer)

	cli, _ := newTestMexClient(t, func(capturedMexRequest) (*waBinary.Node, error) {
		return mexResultNode(`{"data":{}}`), nil
	})
	if _, err := cli.GetNewsletterAdminInfo(context.Background(), types.EmptyJID); err == nil {
		t.Fatal("expected error for empty newsletter JID")
	}
	if _, err := cli.GetNewsletterAdminInfo(context.Background(), jid); err == nil {
		t.Fatal("expected error for missing xwa2_newsletter_admin")
	}
	if _, err := cli.GetNewsletterAdminCapabilities(context.Background(), jid); err == nil {
		t.Fatal("expected error for missing xwa2_newsletter_admin")
	}
	if _, err := cli.GetNewsletterPendingAdminInvites(context.Background(), jid); err == nil {
		t.Fatal("expected error for missing xwa2_newsletter_admin")
	}
	if _, err := cli.GetNewsletterAdminProfiles(context.Background(), jid, nil); err == nil {
		t.Fatal("expected error for empty profile IDs")
	}
	if _, err := cli.GetNewsletterAdminProfiles(context.Background(), jid, []string{""}); err == nil {
		t.Fatal("expected error for blank profile ID")
	}
	if _, err := buildUpdateNewsletterAdminProfileVariables(jid, &UpdateNewsletterAdminProfileParams{Name: "  "}); err == nil {
		t.Fatal("expected error for blank admin profile name")
	}
	if _, err := buildUpdateNewsletterAdminProfileVariables(jid, &UpdateNewsletterAdminProfileParams{Name: "Ed", Picture: []byte{1}, RemovePicture: true}); err == nil {
		t.Fatal("expected error for conflicting picture and removePicture")
	}
	if err := cli.DemoteNewsletterAdmin(context.Background(), jid, types.NewJID("123", types.GroupServer)); err == nil {
		t.Fatal("expected error for group JID user")
	}
	deviceLID := userLID
	deviceLID.Device = 1
	if err := cli.DemoteNewsletterAdmin(context.Background(), jid, deviceLID); err == nil {
		t.Fatal("expected error for device JID user")
	}
	if err := cli.BlockNewsletterUser(context.Background(), jid, 0, 1); err == nil {
		t.Fatal("expected error for non-positive serverID")
	}
	if err := cli.BlockNewsletterUser(context.Background(), jid, 1, 0); err == nil {
		t.Fatal("expected error for non-positive responseServerID")
	}
	if err := cli.BlockNewsletterUser(context.Background(), jid, 1, 2); err == nil {
		t.Fatal("expected error for missing xwa2_newsletter_block_user")
	}

	// Bad invite expiration time.
	cliBadExp, _ := newTestMexClient(t, func(capturedMexRequest) (*waBinary.Node, error) {
		return mexResultNode(`{"data":{"xwa2_newsletter_admin_invite_create":{"id":"120363000000000001@newsletter","invite_expiration_time":"not-a-ts"}}}`), nil
	})
	if _, err := cliBadExp.CreateNewsletterAdminInvite(context.Background(), jid, userLID); err == nil {
		t.Fatal("expected error for invalid invite_expiration_time")
	}

	// Mismatched newsletter ID on block user response.
	cliMismatch, _ := newTestMexClient(t, func(capturedMexRequest) (*waBinary.Node, error) {
		return mexResultNode(`{"data":{"xwa2_newsletter_block_user":{"newsletter_id":"120363000000000002@newsletter"}}}`), nil
	})
	if err := cliMismatch.BlockNewsletterUser(context.Background(), jid, 1, 2); err == nil {
		t.Fatal("expected error for mismatched block user newsletter_id")
	}

	// Verify removePicture marshals as empty string.
	vars, err := buildUpdateNewsletterAdminProfileVariables(jid, &UpdateNewsletterAdminProfileParams{Name: "Ed", RemovePicture: true})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(vars)
	var decoded map[string]any
	_ = json.Unmarshal(raw, &decoded)
	ap := decoded["admin_profile"].(map[string]any)
	if ap["picture"] != "" {
		t.Fatalf("removePicture encoded as %#v, want empty string", ap["picture"])
	}
}
