// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/mex"
	"github.com/polymorfa/hypermeow/proto/waWa6"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

type capturedMexRequest struct {
	IQ        *waBinary.Node
	QueryID   string
	Variables map[string]any
	RawBody   []byte
}

func newTestMexClient(t *testing.T, respond func(req capturedMexRequest) (*waBinary.Node, error)) (*Client, *[]capturedMexRequest) {
	t.Helper()
	ownJID := types.NewJID("15551234567", types.DefaultUserServer)
	cli := NewClient(&store.Device{ID: &ownJID}, nil)
	var captured []capturedMexRequest
	cli.testSendHook = func(raw []byte) error {
		unpacked, err := waBinary.Unpack(raw)
		if err != nil {
			t.Errorf("unpack sent node: %v", err)
			return err
		}
		node, err := waBinary.Unmarshal(unpacked)
		if err != nil {
			t.Errorf("unmarshal sent node: %v", err)
			return err
		}
		if node.Tag != "iq" {
			t.Errorf("sent tag = %q, want iq", node.Tag)
		}
		ag := node.AttrGetter()
		reqID := ag.String("id")
		queryNode, ok := node.GetOptionalChildByTag("query")
		if !ok {
			t.Errorf("missing <query> child in %s", node.String())
			return nil
		}
		rawBody, _ := queryNode.Content.([]byte)
		var envelope struct {
			Variables map[string]any `json:"variables"`
		}
		if len(rawBody) > 0 {
			if err := json.Unmarshal(rawBody, &envelope); err != nil {
				t.Errorf("unmarshal mex query payload: %v", err)
			}
		}
		req := capturedMexRequest{
			IQ:        node,
			QueryID:   queryNode.AttrGetter().String("query_id"),
			Variables: envelope.Variables,
			RawBody:   rawBody,
		}
		captured = append(captured, req)
		respNode, err := respond(req)
		if err != nil {
			return err
		}
		if respNode != nil {
			if respNode.Attrs == nil {
				respNode.Attrs = waBinary.Attrs{}
			}
			if _, hasID := respNode.Attrs["id"]; !hasID {
				respNode.Attrs["id"] = reqID
			}
			if !cli.receiveResponse(context.Background(), respNode) {
				t.Errorf("no response waiter for IQ %q", reqID)
			}
		}
		return nil
	}
	return cli, &captured
}

func mexResultNode(rawJSON string) *waBinary.Node {
	return &waBinary.Node{
		Tag: "iq",
		Attrs: waBinary.Attrs{
			"from": types.ServerJID,
			"type": "result",
		},
		Content: []waBinary.Node{{
			Tag:     "result",
			Content: []byte(rawJSON),
		}},
	}
}

func assertMexIQEnvelope(t *testing.T, req capturedMexRequest, wantQueryID string) {
	t.Helper()
	ag := req.IQ.AttrGetter()
	if got := ag.String("xmlns"); got != "w:mex" {
		t.Fatalf("xmlns = %q, want w:mex", got)
	}
	if got := ag.String("type"); got != "get" {
		t.Fatalf("iq type = %q, want get", got)
	}
	if got := ag.JID("to"); got != types.ServerJID {
		t.Fatalf("iq to = %s, want %s", got, types.ServerJID)
	}
	if req.QueryID != wantQueryID {
		t.Fatalf("query_id = %q, want %q", req.QueryID, wantQueryID)
	}
}

func TestCreateNewsletterUsesCurrentQueryIDAndInputVariable(t *testing.T) {
	jid := types.NewJID("120363000000000001", types.NewsletterServer)
	cli, captured := newTestMexClient(t, func(req capturedMexRequest) (*waBinary.Node, error) {
		return mexResultNode(`{"data":{"xwa2_newsletter_create":{"id":"120363000000000001@newsletter","state":{"type":"ACTIVE"},"thread_metadata":{"name":{"id":"1","text":"My Channel","update_time":"1700000000000000"},"description":{"id":"2","text":"Updates","update_time":"1700000000000000"},"invite":"abc123","verification":"UNVERIFIED","subscribers_count":"1","creation_time":"1700000000"},"viewer_metadata":{"role":"OWNER","settings":[{"type":"MUTE_ADMIN_ACTIVITY","value":"OFF"}]}}}}`), nil
	})

	meta, err := cli.CreateNewsletter(context.Background(), CreateNewsletterParams{
		Name:        "My Channel",
		Description: "Updates",
		Picture:     []byte{0x01, 0x02, 0x03},
	})
	if err != nil {
		t.Fatalf("CreateNewsletter failed: %v", err)
	}
	if len(*captured) != 1 {
		t.Fatalf("sent %d requests, want 1", len(*captured))
	}
	req := (*captured)[0]
	assertMexIQEnvelope(t, req, "25149874324715067")
	if _, hasLegacy := req.Variables["newsletter_input"]; hasLegacy {
		t.Fatalf("unexpected legacy newsletter_input variable: %s", string(req.RawBody))
	}
	input, ok := req.Variables["input"].(map[string]any)
	if !ok {
		t.Fatalf("missing input variable: %s", string(req.RawBody))
	}
	if input["name"] != "My Channel" || input["description"] != "Updates" || input["picture"] != "AQID" {
		t.Fatalf("unexpected input variables: %#v", input)
	}
	if meta.ID != jid || meta.ThreadMeta.Name.Text != "My Channel" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
	if meta.ViewerMeta == nil || meta.ViewerMeta.Role != types.NewsletterRoleOwner || meta.ViewerMeta.Mute != types.NewsletterMuteOff {
		t.Fatalf("unexpected viewer metadata: %+v", meta.ViewerMeta)
	}
	if len(meta.ViewerMeta.Settings) != 1 || meta.ViewerMeta.Settings[0].Type != types.NewsletterUserSettingMuteAdminActivity {
		t.Fatalf("unexpected viewer settings: %+v", meta.ViewerMeta.Settings)
	}
}

func TestUpdateNewsletterWireAndDecoding(t *testing.T) {
	jid := types.NewJID("120363000000000001", types.NewsletterServer)
	cli, captured := newTestMexClient(t, func(req capturedMexRequest) (*waBinary.Node, error) {
		return mexResultNode(`{"data":{"xwa2_newsletter_update":{"id":"120363000000000001@newsletter","state":{"type":"ACTIVE"},"thread_metadata":{"name":{"id":"1","text":"Renamed","update_time":"1700000000000000"},"description":{"id":"2","text":"","update_time":"1700000000000000"},"settings":{"reaction_codes":{"value":"BASIC"}}}}}}`), nil
	})

	name := "Renamed"
	desc := ""
	mode := types.NewsletterReactionsModeBasic
	meta, err := cli.UpdateNewsletter(context.Background(), jid, UpdateNewsletterParams{
		Name:          &name,
		Description:   &desc,
		RemovePicture: true,
		ReactionCodes: &mode,
	})
	if err != nil {
		t.Fatalf("UpdateNewsletter failed: %v", err)
	}
	req := (*captured)[0]
	assertMexIQEnvelope(t, req, "24250201037901610")
	if req.Variables["newsletter_id"] != jid.String() {
		t.Fatalf("newsletter_id = %v", req.Variables["newsletter_id"])
	}
	updates := req.Variables["updates"].(map[string]any)
	if updates["name"] != "Renamed" || updates["description"] != "" || updates["picture"] != "" {
		t.Fatalf("unexpected updates payload: %#v", updates)
	}
	settings := updates["settings"].(map[string]any)
	rc := settings["reaction_codes"].(map[string]any)
	if rc["value"] != "BASIC" {
		t.Fatalf("reaction_codes.value = %v, want BASIC", rc["value"])
	}
	if meta.ThreadMeta.Settings.ReactionCodes.Value != types.NewsletterReactionsModeBasic {
		t.Fatalf("decoded reaction codes = %q, want basic", meta.ThreadMeta.Settings.ReactionCodes.Value)
	}
}

func TestUpdateNewsletterOmitsUnchangedFieldsAndSendsNullSettings(t *testing.T) {
	jid := types.NewJID("120363000000000001", types.NewsletterServer)
	vars, err := buildUpdateNewsletterVariables(jid, UpdateNewsletterParams{
		Picture: []byte{0xde, 0xad, 0xbe, 0xef},
	})
	if err != nil {
		t.Fatalf("buildUpdateNewsletterVariables failed: %v", err)
	}
	raw, err := json.Marshal(vars)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	updates := decoded["updates"].(map[string]any)
	if _, hasName := updates["name"]; hasName {
		t.Fatalf("name should be omitted: %s", raw)
	}
	if _, hasDesc := updates["description"]; hasDesc {
		t.Fatalf("description should be omitted: %s", raw)
	}
	if updates["picture"] != "3q2+7w==" {
		t.Fatalf("picture = %v, want base64", updates["picture"])
	}
	if val, exists := updates["settings"]; !exists || val != nil {
		t.Fatalf("settings = %v (exists=%t), want explicit null", val, exists)
	}
}

func TestUpdateNewsletterValidation(t *testing.T) {
	jid := types.NewJID("120363000000000001", types.NewsletterServer)
	badMode := types.NewsletterReactionsMode("invalid")
	tests := []struct {
		name   string
		jid    types.JID
		params UpdateNewsletterParams
	}{
		{"bad jid", types.NewJID("1555", types.DefaultUserServer), UpdateNewsletterParams{RemovePicture: true}},
		{"empty params", jid, UpdateNewsletterParams{}},
		{"set and remove picture", jid, UpdateNewsletterParams{Picture: []byte{1}, RemovePicture: true}},
		{"invalid reaction mode", jid, UpdateNewsletterParams{ReactionCodes: &badMode}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := buildUpdateNewsletterVariables(tc.jid, tc.params); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestFollowAndUnfollowNewsletterUseCurrentQueryIDs(t *testing.T) {
	jid := types.NewJID("120363000000000001", types.NewsletterServer)
	cli, captured := newTestMexClient(t, func(req capturedMexRequest) (*waBinary.Node, error) {
		switch req.QueryID {
		case "24404358912487870":
			return mexResultNode(`{"data":{"xwa2_newsletter_join_v2":{"id":"120363000000000001@newsletter","state":{"type":"ACTIVE"}}}}`), nil
		case "9767147403369991":
			return mexResultNode(`{"data":{"xwa2_newsletter_leave_v2":{"id":"120363000000000001@newsletter","state":{"type":"ACTIVE"}}}}`), nil
		default:
			t.Fatalf("unexpected query ID %q", req.QueryID)
			return nil, nil
		}
	})

	if err := cli.FollowNewsletter(context.Background(), jid); err != nil {
		t.Fatalf("FollowNewsletter failed: %v", err)
	}
	if err := cli.UnfollowNewsletter(context.Background(), jid); err != nil {
		t.Fatalf("UnfollowNewsletter failed: %v", err)
	}
	if len(*captured) != 2 {
		t.Fatalf("captured %d requests, want 2", len(*captured))
	}
	assertMexIQEnvelope(t, (*captured)[0], "24404358912487870")
	assertMexIQEnvelope(t, (*captured)[1], "9767147403369991")
	for i, req := range *captured {
		if req.Variables["newsletter_id"] != jid.String() {
			t.Fatalf("req %d newsletter_id = %v", i, req.Variables["newsletter_id"])
		}
	}
}

func TestFollowAndUnfollowNewsletterRejectBadStates(t *testing.T) {
	jid := types.NewJID("120363000000000001", types.NewsletterServer)
	for _, body := range []string{
		`{"data":{}}`,
		`{"data":{"xwa2_newsletter_join_v2":null}}`,
		`{"data":{"xwa2_newsletter_join_v2":{"id":"120363000000000001@newsletter","state":{"type":"DELETED"}}}}`,
		`{"data":{"xwa2_newsletter_join_v2":{"id":"120363000000000001@newsletter","state":{"type":"NON_EXISTING"}}}}`,
		`{"data":{"xwa2_newsletter_join_v2":{"id":"120363000000000001@newsletter","state":{"type":"SUSPENDED"}}}}`,
		`{"data":{"xwa2_newsletter_join_v2":{"id":"120363000000000002@newsletter","state":{"type":"ACTIVE"}}}}`,
	} {
		t.Run(body, func(t *testing.T) {
			cli, _ := newTestMexClient(t, func(capturedMexRequest) (*waBinary.Node, error) {
				return mexResultNode(body), nil
			})
			if err := cli.FollowNewsletter(context.Background(), jid); err == nil {
				t.Fatalf("expected error for body %s", body)
			}
		})
	}
}

func TestNewsletterToggleMuteAndUpdateUserSetting(t *testing.T) {
	jid := types.NewJID("120363000000000001", types.NewsletterServer)
	cli, captured := newTestMexClient(t, func(req capturedMexRequest) (*waBinary.Node, error) {
		return mexResultNode(`{"data":{"xwa2_newsletter_update_user_setting":{"id":"120363000000000001@newsletter","state":{"type":"ACTIVE"}}}}`), nil
	})

	if err := cli.NewsletterToggleMute(context.Background(), jid, true); err != nil {
		t.Fatalf("mute failed: %v", err)
	}
	if err := cli.NewsletterToggleMute(context.Background(), jid, false); err != nil {
		t.Fatalf("unmute failed: %v", err)
	}
	if err := cli.UpdateNewsletterUserSetting(context.Background(), jid, types.NewsletterUserSetting{
		Type:  types.NewsletterUserSettingMuteFollowerActivity,
		Value: types.NewsletterUserSettingOn,
	}); err != nil {
		t.Fatalf("UpdateNewsletterUserSetting failed: %v", err)
	}

	if len(*captured) != 3 {
		t.Fatalf("captured %d requests, want 3", len(*captured))
	}
	want := []struct {
		settingType string
		value       string
	}{
		{"MUTE_ADMIN_ACTIVITY", "ON"},
		{"MUTE_ADMIN_ACTIVITY", "OFF"},
		{"MUTE_FOLLOWER_ACTIVITY", "ON"},
	}
	for i, tc := range want {
		req := (*captured)[i]
		assertMexIQEnvelope(t, req, "31938993655691868")
		input := req.Variables["input"].(map[string]any)
		if input["newsletter_id"] != jid.String() || input["type"] != tc.settingType || input["value"] != tc.value {
			t.Fatalf("req %d input = %#v, want %+v", i, input, tc)
		}
	}
}

func TestUpdateNewsletterUserSettingValidation(t *testing.T) {
	jid := types.NewJID("120363000000000001", types.NewsletterServer)
	if _, err := buildUpdateNewsletterUserSettingVariables(jid, types.NewsletterUserSetting{Type: "BAD", Value: types.NewsletterUserSettingOn}); err == nil {
		t.Fatal("expected invalid setting type error")
	}
	if _, err := buildUpdateNewsletterUserSettingVariables(jid, types.NewsletterUserSetting{Type: types.NewsletterUserSettingMuteAdminActivity, Value: "MAYBE"}); err == nil {
		t.Fatal("expected invalid setting value error")
	}
}

func TestWebOnlyNewsletterMexOperationsRejectedOnDesktop(t *testing.T) {
	originalPayload := store.BaseClientPayload
	store.BaseClientPayload = &waWa6.ClientPayload{
		UserAgent: &waWa6.ClientPayload_UserAgent{},
	}
	t.Cleanup(func() {
		store.BaseClientPayload = originalPayload
	})

	jid := types.NewJID("15551234567", types.DefaultUserServer)
	cli := &Client{Store: &store.Device{ID: &jid}}
	for _, op := range webOnlyNewsletterMexOps {
		binding, ok := mex.Lookup(op)
		if !ok {
			t.Fatalf("missing binding for %s", op)
		}
		if got := convertQueryID(cli, binding.DocumentID); got != "" {
			t.Errorf("%s (%s): convertQueryID = %q, want empty on desktop", op, binding.DocumentID, got)
		}
	}
	if _, err := sendNewsletterMexOp(nil, context.Background(), mex.JoinNewsletter, nil); err == nil || !strings.Contains(err.Error(), ErrClientIsNil.Error()) {
		t.Fatalf("nil client error = %v", err)
	}
}

func TestDesktopNewsletterMutationsKeepTheirIDs(t *testing.T) {
	originalPayload := store.BaseClientPayload
	store.BaseClientPayload = &waWa6.ClientPayload{UserAgent: &waWa6.ClientPayload_UserAgent{}}
	t.Cleanup(func() { store.BaseClientPayload = originalPayload })

	jid := types.NewJID("15551234567", types.DefaultUserServer)
	cli := &Client{Store: &store.Device{ID: &jid}}
	for op, want := range map[mex.OperationName]string{
		mex.CreateNewsletter: mutationCreateNewsletterDesktop,
		mex.UpdateNewsletter: mutationUpdateNewsletterDesktop,
		mex.JoinNewsletter:   mutationFollowNewsletterDesktop,
		mex.LeaveNewsletter:  mutationUnfollowNewsletterDesktop,
	} {
		binding, ok := mex.Lookup(op)
		if !ok {
			t.Fatalf("missing binding for %s", op)
		}
		if got := convertQueryID(cli, binding.DocumentID); got != want {
			t.Errorf("%s: convertQueryID = %q, want %q", op, got, want)
		}
	}
	if !usesDesktopMexIDs(cli) {
		t.Error("usesDesktopMexIDs = false, want true")
	}
}
