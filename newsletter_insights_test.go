// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
)

func TestGetNewsletterFollowersWireAndDecoding(t *testing.T) {
	jid := types.NewJID("120363000000000001", types.NewsletterServer)
	cli, captured := newTestMexClient(t, func(req capturedMexRequest) (*waBinary.Node, error) {
		return mexResultNode(`{"data":{"xwa2_newsletter_followers":{"followers":{"edges":[{"node":{"id":"111@lid","display_name":"Alice","pn":"15551112222@s.whatsapp.net","username_info":{"__typename":"XWA2Username","username":"alice"}},"follow_time":"1700000000","role":"ADMIN","admin_profile":{"id":"ap-1","name":"Editor","picture":{"id":"pic-1","direct_path":"/v/pic"}}},{"node":{"id":"222@lid","display_name":"Bob"},"role":"SUBSCRIBER","admin_profile":null}]}}}}`), nil
	})

	followers, err := cli.GetNewsletterFollowers(context.Background(), jid, 50)
	if err != nil {
		t.Fatalf("GetNewsletterFollowers failed: %v", err)
	}
	if len(*captured) != 1 {
		t.Fatalf("captured %d requests, want 1", len(*captured))
	}
	req := (*captured)[0]
	assertMexIQEnvelope(t, req, "27472091235714801")
	input := req.Variables["input"].(map[string]any)
	if input["newsletter_id"] != jid.String() || input["count"] != float64(50) {
		t.Fatalf("unexpected followers input: %#v", input)
	}
	if len(followers) != 2 {
		t.Fatalf("got %d followers, want 2", len(followers))
	}
	f0 := followers[0]
	if f0.ID != types.NewJID("111", types.HiddenUserServer) ||
		f0.PhoneNumber != types.NewJID("15551112222", types.DefaultUserServer) ||
		f0.DisplayName != "Alice" ||
		f0.Username != "alice" ||
		f0.Role != types.NewsletterRoleAdmin ||
		f0.FollowTime.Unix() != 1700000000 ||
		f0.AdminProfile == nil ||
		f0.AdminProfile.Name != "Editor" {
		t.Fatalf("unexpected follower[0]: %+v", f0)
	}
	f1 := followers[1]
	if f1.ID != types.NewJID("222", types.HiddenUserServer) || f1.Role != types.NewsletterRoleSubscriber || !f1.FollowTime.IsZero() || f1.AdminProfile != nil {
		t.Fatalf("unexpected follower[1]: %+v", f1)
	}
}

func TestPinAndUnpinNewsletterMessagesWireAndDecoding(t *testing.T) {
	jid := types.NewJID("120363000000000001", types.NewsletterServer)
	cli, captured := newTestMexClient(t, func(req capturedMexRequest) (*waBinary.Node, error) {
		switch req.QueryID {
		case "27165709459706559":
			return mexResultNode(`{"data":{"xwa2_newsletter_pin_messages":{"id":"120363000000000001@newsletter","thread_metadata":{"pinned_messages":[{"message_id":"101","expiry_ts":"1700086400"},{"message_id":"102","expiry_ts":"1700172800"}]}}}}`), nil
		case "28007176042216937":
			return mexResultNode(`{"data":{"xwa2_newsletter_unpin_messages":{"id":"120363000000000001@newsletter","thread_metadata":{"pinned_messages":[]}}}}`), nil
		default:
			t.Fatalf("unexpected query ID %q", req.QueryID)
			return nil, nil
		}
	})

	pinned, err := cli.PinNewsletterMessages(context.Background(), jid, []types.MessageServerID{101, 102})
	if err != nil {
		t.Fatalf("PinNewsletterMessages failed: %v", err)
	}
	if len(pinned) != 2 || pinned[0].ServerID != 101 || pinned[0].Expiry.Unix() != 1700086400 || pinned[1].ServerID != 102 {
		t.Fatalf("unexpected pinned snapshot: %+v", pinned)
	}

	remaining, err := cli.UnpinNewsletterMessages(context.Background(), jid, []types.MessageServerID{101})
	if err != nil {
		t.Fatalf("UnpinNewsletterMessages failed: %v", err)
	}
	if len(remaining) != 0 {
		t.Fatalf("expected empty pinned snapshot after unpin, got %+v", remaining)
	}

	if len(*captured) != 2 {
		t.Fatalf("captured %d requests, want 2", len(*captured))
	}
	assertMexIQEnvelope(t, (*captured)[0], "27165709459706559")
	pinInput := (*captured)[0].Variables["input"].(map[string]any)
	pinIDs := pinInput["message_ids"].([]any)
	if len(pinIDs) != 2 || pinIDs[0] != "101" || pinIDs[1] != "102" {
		t.Fatalf("unexpected pin message_ids: %#v", pinIDs)
	}

	assertMexIQEnvelope(t, (*captured)[1], "28007176042216937")
	unpinInput := (*captured)[1].Variables["input"].(map[string]any)
	unpinIDs := unpinInput["message_ids"].([]any)
	if len(unpinIDs) != 1 || unpinIDs[0] != "101" {
		t.Fatalf("unexpected unpin message_ids: %#v", unpinIDs)
	}
}

func TestGetNewsletterInsightsWireAndDecoding(t *testing.T) {
	jid := types.NewJID("120363000000000001", types.NewsletterServer)
	cli, captured := newTestMexClient(t, func(req capturedMexRequest) (*waBinary.Node, error) {
		return mexResultNode(`{"data":{"xwa2_newsletter_admin_insights":{"newsletter_id":"120363000000000001@newsletter","state":{"type":"ACTIVE"},"last_update_time":"1700000000","metrics_status":"OK","result":[{"id":1,"values":[{"value":500}]},{"id":4,"values":[{"value":300,"role":"SUBSCRIBER"},{"value":200,"role":"GUEST"}]},{"id":5,"values":[{"value":120,"country":"US"}]},{"id":8,"values":[{"value":15,"timestamp":"1699913600"}]}]}}}`), nil
	})

	metrics := []types.NewsletterInsightMetricRequest{
		{
			ID:      1,
			Type:    types.NewsletterInsightMetricUniqueVisitors,
			GroupBy: &types.NewsletterInsightGroupBy{NumberOfDays: 30},
		},
		{
			ID:      5,
			Type:    types.NewsletterInsightMetricUniqueVisitors,
			GroupBy: &types.NewsletterInsightGroupBy{NumberOfDays: 30, Country: true},
			Limit:   10,
			Surface: types.NewsletterInsightSurfaceAll,
		},
	}
	res, err := cli.GetNewsletterInsights(context.Background(), jid, metrics)
	if err != nil {
		t.Fatalf("GetNewsletterInsights failed: %v", err)
	}
	req := (*captured)[0]
	assertMexIQEnvelope(t, req, "9853618868050977")
	input := req.Variables["input"].(map[string]any)
	if input["newsletter_id"] != jid.String() {
		t.Fatalf("insights newsletter_id = %v", input["newsletter_id"])
	}
	wireMetrics := input["metrics"].([]any)
	m0 := wireMetrics[0].(map[string]any)
	if _, hasSurface := m0["surface"]; hasSurface {
		t.Fatalf("channel surface should be omitted: %#v", m0)
	}
	m1 := wireMetrics[1].(map[string]any)
	if m1["surface"] != "ALL" || m1["limit"] != float64(10) {
		t.Fatalf("unexpected metric[1]: %#v", m1)
	}

	if res.NewsletterID != jid || res.State != types.NewsletterStateActive || res.Status != types.NewsletterInsightStatusOK || res.LastUpdateTime.Unix() != 1700000000 {
		t.Fatalf("unexpected insights header: %+v", res)
	}
	if len(res.Metrics) != 4 {
		t.Fatalf("got %d metric results, want 4", len(res.Metrics))
	}
	if res.Metrics[1].Values[0].Role != types.NewsletterRoleSubscriber || res.Metrics[1].Values[1].Role != types.NewsletterRoleGuest {
		t.Fatalf("unexpected role values: %+v", res.Metrics[1].Values)
	}
	if res.Metrics[2].Values[0].Country != "US" || res.Metrics[2].Values[0].Value != 120 {
		t.Fatalf("unexpected country values: %+v", res.Metrics[2].Values)
	}
	if res.Metrics[3].Values[0].Timestamp.Unix() != 1699913600 {
		t.Fatalf("unexpected growth timestamp: %+v", res.Metrics[3].Values)
	}
}

func TestFollowersPinAndInsightsValidationAndMalformedResponses(t *testing.T) {
	jid := types.NewJID("120363000000000001", types.NewsletterServer)
	cliEmpty, _ := newTestMexClient(t, func(capturedMexRequest) (*waBinary.Node, error) {
		return mexResultNode(`{"data":{}}`), nil
	})
	if _, err := cliEmpty.GetNewsletterFollowers(context.Background(), jid, 0); err == nil {
		t.Fatal("expected error for count <= 0")
	}
	if _, err := cliEmpty.GetNewsletterFollowers(context.Background(), jid, 10); err == nil {
		t.Fatal("expected error for missing xwa2_newsletter_followers")
	}
	if _, err := cliEmpty.PinNewsletterMessages(context.Background(), jid, nil); err == nil {
		t.Fatal("expected error for empty serverIDs")
	}
	if _, err := cliEmpty.PinNewsletterMessages(context.Background(), jid, []types.MessageServerID{0}); err == nil {
		t.Fatal("expected error for non-positive serverID")
	}
	if _, err := cliEmpty.PinNewsletterMessages(context.Background(), jid, []types.MessageServerID{5}); err == nil {
		t.Fatal("expected error for missing pin snapshot")
	}
	if _, err := cliEmpty.UnpinNewsletterMessages(context.Background(), jid, []types.MessageServerID{5}); err == nil {
		t.Fatal("expected error for missing unpin snapshot")
	}
	if _, err := cliEmpty.GetNewsletterInsights(context.Background(), jid, nil); err == nil {
		t.Fatal("expected error for empty metrics")
	}
	if _, err := cliEmpty.GetNewsletterInsights(context.Background(), jid, []types.NewsletterInsightMetricRequest{{ID: 0, Type: types.NewsletterInsightMetricFollower}}); err == nil {
		t.Fatal("expected error for non-positive metric ID")
	}
	if _, err := cliEmpty.GetNewsletterInsights(context.Background(), jid, []types.NewsletterInsightMetricRequest{{ID: 1}}); err == nil {
		t.Fatal("expected error for empty metric type")
	}
	if _, err := cliEmpty.GetNewsletterInsights(context.Background(), jid, []types.NewsletterInsightMetricRequest{{ID: 1, Type: types.NewsletterInsightMetricFollower}}); err == nil {
		t.Fatal("expected error for missing xwa2_newsletter_admin_insights")
	}

	// Null pinned_messages snapshot must fail (matches WAWebMexNewsletterPinMessagesJob).
	cliNullPin, _ := newTestMexClient(t, func(capturedMexRequest) (*waBinary.Node, error) {
		return mexResultNode(`{"data":{"xwa2_newsletter_pin_messages":{"id":"120363000000000001@newsletter","thread_metadata":{"pinned_messages":null}}}}`), nil
	})
	if _, err := cliNullPin.PinNewsletterMessages(context.Background(), jid, []types.MessageServerID{5}); err == nil {
		t.Fatal("expected error for null pinned_messages")
	}
}
