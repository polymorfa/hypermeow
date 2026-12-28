// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"go.mau.fi/util/jsontime"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/mex"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type textStatusTestPrivacyTokenStore struct {
	store.NoopStore
	tokens map[types.JID]*store.PrivacyToken
}

func (s *textStatusTestPrivacyTokenStore) GetPrivacyToken(_ context.Context, user types.JID) (*store.PrivacyToken, error) {
	return s.tokens[user.ToNonAD()], nil
}

func mexIQResult(req *waBinary.Node, body string) *waBinary.Node {
	return iqResult(req, waBinary.Node{
		Tag:     "result",
		Content: []byte(body),
	})
}

func TestSetStatusMessageNormalizationAndResultValidation(t *testing.T) {
	ctx := context.Background()

	t.Run("text_emoji_and_duration", func(t *testing.T) {
		var gotQueryID string
		var gotPayload map[string]any
		cli, _ := newTextStatusTestClient(t, func(node *waBinary.Node) *waBinary.Node {
			q := node.GetChildByTag("query")
			gotQueryID = q.AttrGetter().OptionalString("query_id")
			if err := json.Unmarshal(q.Content.([]byte), &gotPayload); err != nil {
				t.Errorf("unmarshal request: %v", err)
			}
			return mexIQResult(node, `{"data":{"xwa2_update_text_status":{"result":"SUCCESS"}}}`)
		})

		text := "In a meeting"
		err := cli.SetStatusMessage(ctx, types.SetStatusInput{
			Text:     &text,
			Emoji:    &types.SetStatusEmoji{Content: "📅"},
			Duration: jsontime.S(24 * time.Hour),
		})
		if err != nil {
			t.Fatalf("SetStatusMessage failed: %v", err)
		}
		op, _ := mex.Lookup(mex.UpdateTextStatus)
		if gotQueryID != op.DocumentID {
			t.Fatalf("query_id = %q, want %q", gotQueryID, op.DocumentID)
		}
		vars := gotPayload["variables"].(map[string]any)
		input := vars["input"].(map[string]any)
		if input["text"] != "In a meeting" {
			t.Fatalf("text = %#v", input["text"])
		}
		emoji := input["emoji"].(map[string]any)
		if emoji["content"] != "📅" {
			t.Fatalf("emoji = %#v", emoji)
		}
		if input["ephemeral_duration_sec"] != float64(86400) {
			t.Fatalf("ephemeral_duration_sec = %#v, want 86400", input["ephemeral_duration_sec"])
		}
	})

	t.Run("infinite_duration_and_emoji_only", func(t *testing.T) {
		var gotPayload map[string]any
		cli, _ := newTextStatusTestClient(t, func(node *waBinary.Node) *waBinary.Node {
			q := node.GetChildByTag("query")
			_ = json.Unmarshal(q.Content.([]byte), &gotPayload)
			return mexIQResult(node, `{"data":{"xwa2_update_text_status":{"result":"SUCCESS"}}}`)
		})

		empty := ""
		err := cli.SetStatusMessage(ctx, types.SetStatusInput{
			Text:     &empty,
			Emoji:    &types.SetStatusEmoji{Content: "☕"},
			Duration: jsontime.S(types.TextStatusDurationInfinite),
		})
		if err != nil {
			t.Fatalf("SetStatusMessage failed: %v", err)
		}
		input := gotPayload["variables"].(map[string]any)["input"].(map[string]any)
		if input["text"] != nil {
			t.Fatalf("empty text should normalize to null, got %#v", input["text"])
		}
		if input["emoji"].(map[string]any)["content"] != "☕" {
			t.Fatalf("emoji = %#v", input["emoji"])
		}
		if input["ephemeral_duration_sec"] != float64(-1) {
			t.Fatalf("ephemeral_duration_sec = %#v, want -1", input["ephemeral_duration_sec"])
		}
	})

	t.Run("clear_forces_zero_duration", func(t *testing.T) {
		var gotPayload map[string]any
		cli, _ := newTextStatusTestClient(t, func(node *waBinary.Node) *waBinary.Node {
			q := node.GetChildByTag("query")
			_ = json.Unmarshal(q.Content.([]byte), &gotPayload)
			return mexIQResult(node, `{"data":{"xwa2_update_text_status":{"result":"SUCCESS"}}}`)
		})

		empty := ""
		err := cli.SetStatusMessage(ctx, types.SetStatusInput{
			Text:     &empty,
			Emoji:    &types.SetStatusEmoji{Content: ""},
			Duration: jsontime.S(time.Hour),
		})
		if err != nil {
			t.Fatalf("clear SetStatusMessage failed: %v", err)
		}
		input := gotPayload["variables"].(map[string]any)["input"].(map[string]any)
		if input["text"] != nil {
			t.Fatalf("text = %#v, want nil", input["text"])
		}
		if _, hasEmoji := input["emoji"]; hasEmoji {
			t.Fatalf("empty emoji should be omitted, got %#v", input["emoji"])
		}
		if input["ephemeral_duration_sec"] != float64(0) {
			t.Fatalf("ephemeral_duration_sec = %#v, want 0 when clearing", input["ephemeral_duration_sec"])
		}
	})

	t.Run("failure_and_missing_payload", func(t *testing.T) {
		cliFail, _ := newTextStatusTestClient(t, func(node *waBinary.Node) *waBinary.Node {
			return mexIQResult(node, `{"data":{"xwa2_update_text_status":{"result":"FAILURE"}}}`)
		})
		text := "hi"
		if err := cliFail.SetStatusMessage(ctx, types.SetStatusInput{Text: &text}); !errors.Is(err, ErrTextStatusUpdateFailed) {
			t.Fatalf("err = %v, want ErrTextStatusUpdateFailed", err)
		}

		cliNull, _ := newTextStatusTestClient(t, func(node *waBinary.Node) *waBinary.Node {
			return mexIQResult(node, `{"data":{}}`)
		})
		if err := cliNull.SetStatusMessage(ctx, types.SetStatusInput{Text: &text}); !errors.Is(err, ErrTextStatusUpdateFailed) {
			t.Fatalf("err = %v, want ErrTextStatusUpdateFailed", err)
		}
	})
}

func TestGetTextStatusListRequestParsingAndMalformed(t *testing.T) {
	ctx := context.Background()
	aliceLID := types.NewJID("20000000010", types.HiddenUserServer)
	bobPN := types.NewJID("15550000020", types.DefaultUserServer)
	bobLID := types.NewJID("20000000020", types.HiddenUserServer)
	carolLID := types.NewJID("20000000030", types.HiddenUserServer)

	lids := newTextStatusTestLIDStore()
	lids.add(bobPN, bobLID)
	rawToken := []byte("trusted-contact-token-bytes")
	tokenStore := &textStatusTestPrivacyTokenStore{
		tokens: map[types.JID]*store.PrivacyToken{
			aliceLID: {User: aliceLID, Token: rawToken, Timestamp: time.Now()},
			bobLID:   {User: bobLID, Token: []byte("expired"), Timestamp: time.Unix(1000, 0)},
		},
	}

	own := types.JID{User: "15550000001", Device: 1, Server: types.DefaultUserServer}
	device, _ := newSignalTestDevice(own, lids)
	device.PrivacyTokens = tokenStore
	cli := NewClient(device, waLog.Noop)

	var gotQueryID string
	var gotVars map[string]any
	installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		q := node.GetChildByTag("query")
		gotQueryID = q.AttrGetter().OptionalString("query_id")
		var payload map[string]any
		if err := json.Unmarshal(q.Content.([]byte), &payload); err != nil {
			t.Errorf("unmarshal mex query: %v", err)
		}
		gotVars = payload["variables"].(map[string]any)
		return mexIQResult(node, `{"data":{"xwa2_text_status_list":[
			{"jid":"20000000010@lid","text":"Coding","emoji":{"content":"💻"},"last_update_time":"1700000000","ephemeral_duration_sec":3600},
			{"jid":"15550000020@s.whatsapp.net","text":"Always on","emoji":null,"last_update_time":1700000500,"ephemeral_duration_sec":-1},
			{"jid":"20000000030@lid","text":null,"emoji":null,"last_update_time":"-2","ephemeral_duration_sec":null},
			null
		]}}`)
	})

	lastTS := int64(1699999000)
	got, err := cli.GetTextStatusList(ctx, []types.TextStatusQuery{
		{JID: aliceLID, LastUpdateTime: &lastTS},
		{JID: aliceLID}, // duplicate should be collapsed
		{JID: bobPN},
		{JID: carolLID},
	})
	if err != nil {
		t.Fatalf("GetTextStatusList failed: %v", err)
	}
	op, _ := mex.Lookup(mex.FetchTextStatusList)
	if gotQueryID != op.DocumentID {
		t.Fatalf("query_id = %q, want %q", gotQueryID, op.DocumentID)
	}
	inputs := gotVars["input"].([]any)
	if len(inputs) != 3 {
		t.Fatalf("input count = %d, want 3 (deduplicated)", len(inputs))
	}
	first := inputs[0].(map[string]any)
	if first["jid"] != aliceLID.String() || first["last_update_time"] != "1699999000" {
		t.Fatalf("input[0] = %#v", first)
	}
	wantToken := base64.StdEncoding.EncodeToString(rawToken)
	if first["privacy_token"].(map[string]any)["tctoken"] != wantToken {
		t.Fatalf("input[0].privacy_token = %#v, want %q", first["privacy_token"], wantToken)
	}
	second := inputs[1].(map[string]any)
	if _, hasToken := second["privacy_token"]; hasToken {
		t.Fatalf("expired privacy token should be omitted, got %#v", second["privacy_token"])
	}

	if len(got) != 3 {
		t.Fatalf("got %d entries, want 3", len(got))
	}
	if got[0].JID != aliceLID || got[0].Text != "Coding" || got[0].Emoji != "💻" || got[0].LastUpdateTime.Unix() != 1700000000 || got[0].EphemeralDuration != time.Hour || got[0].ExpiryTime().Unix() != 1700003600 || got[0].IsInfinite() {
		t.Fatalf("got[0] = %+v", got[0])
	}
	if got[1].JID != bobPN || got[1].Text != "Always on" || !got[1].IsInfinite() || !got[1].ExpiryTime().IsZero() {
		t.Fatalf("got[1] = %+v", got[1])
	}
	if got[2].JID != carolLID || got[2].LastUpdateTimeRaw != types.TextStatusNeverHad || !got[2].LastUpdateTime.IsZero() || got[2].HasDuration {
		t.Fatalf("got[2] = %+v", got[2])
	}

	// Input validation.
	if _, err := cli.GetTextStatusList(ctx, nil); err == nil {
		t.Fatal("expected error for empty query list")
	}
	if _, err := cli.GetTextStatusList(ctx, []types.TextStatusQuery{{JID: types.NewJID("12345", types.GroupServer)}}); err == nil {
		t.Fatal("expected error for group JID")
	}
	if _, err := cli.GetTextStatusList(ctx, []types.TextStatusQuery{{JID: types.JID{User: "15550000020", Device: 2, Server: types.DefaultUserServer}}}); err == nil {
		t.Fatal("expected error for device JID")
	}

	// Malformed server responses.
	for _, tc := range []struct {
		name string
		body string
	}{
		{name: "null_list", body: `{"data":{"xwa2_text_status_list":null}}`},
		{name: "missing_jid", body: `{"data":{"xwa2_text_status_list":[{"text":"no jid"}]}}`},
		{name: "bad_timestamp", body: `{"data":{"xwa2_text_status_list":[{"jid":"20000000010@lid","last_update_time":"not-a-number"}]}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cliBad, _ := newTextStatusTestClient(t, func(node *waBinary.Node) *waBinary.Node {
				return mexIQResult(node, tc.body)
			})
			if _, err := cliBad.GetTextStatusList(ctx, []types.TextStatusQuery{{JID: aliceLID}}); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestTextStatusNotificationsMexAndLegacy(t *testing.T) {
	ctx := context.Background()
	own := types.JID{User: "15550000001", Device: 1, Server: types.DefaultUserServer}
	device, _ := newSignalTestDevice(own, &store.NoopStore{})
	cli := NewClient(device, waLog.Noop)
	cli.SynchronousAck = true
	cli.testSendHook = (&sentNodes{}).hook

	var updates []*events.TextStatusUpdate
	var sideSubs []*events.TextStatusSideSubUpdate
	var legacyAbouts []*events.UserAbout
	cli.AddEventHandler(func(evt any) {
		switch e := evt.(type) {
		case *events.TextStatusUpdate:
			updates = append(updates, e)
		case *events.TextStatusSideSubUpdate:
			sideSubs = append(sideSubs, e)
		case *events.UserAbout:
			legacyAbouts = append(legacyAbouts, e)
		}
	})

	// 1. Valid MEX TextStatusUpdateNotification with text, emoji, and duration.
	cli.handleNotification(ctx, &waBinary.Node{
		Tag:   "notification",
		Attrs: waBinary.Attrs{"id": "n1", "type": "mex", "from": types.ServerJID, "t": "1700004000"},
		Content: []waBinary.Node{{
			Tag:     "update",
			Attrs:   waBinary.Attrs{"op_name": "TextStatusUpdateNotification"},
			Content: []byte(`{"data":{"xwa2_notify_text_status_on_update":{"jid":"20000000010@lid","text":"On holiday","emoji":{"content":"🌴"},"last_update_time":"1700004000","ephemeral_duration_sec":86400}}}`),
		}},
	})
	if len(updates) != 1 {
		t.Fatalf("updates = %d, want 1", len(updates))
	}
	u := updates[0]
	if u.Mex.OpName != "TextStatusUpdateNotification" || u.JID != types.NewJID("20000000010", types.HiddenUserServer) || u.Text != "On holiday" || u.Emoji != "🌴" || u.EphemeralDuration != 24*time.Hour || u.ExpiryTime().Unix() != 1700090400 {
		t.Fatalf("unexpected TextStatusUpdate: %+v", u)
	}

	// 2. Valid MEX TextStatusUpdateNotificationSideSub.
	cli.handleNotification(ctx, &waBinary.Node{
		Tag:   "notification",
		Attrs: waBinary.Attrs{"id": "n2", "type": "mex", "from": types.ServerJID, "t": "1700004001"},
		Content: []waBinary.Node{{
			Tag:     "update",
			Attrs:   waBinary.Attrs{"op_name": "TextStatusUpdateNotificationSideSub"},
			Content: []byte(`{"data":{"xwa2_notify_text_status_on_update_side_sub":{"hash":"abc123hash"}}}`),
		}},
	})
	if len(sideSubs) != 1 || sideSubs[0].Hash != "abc123hash" || sideSubs[0].Mex.OpName != "TextStatusUpdateNotificationSideSub" {
		t.Fatalf("unexpected sideSubs: %+v", sideSubs)
	}

	// 3. Malformed MEX notifications (missing jid, wrong op_name, empty hash) are ignored.
	for _, node := range []*waBinary.Node{
		{
			Tag:   "notification",
			Attrs: waBinary.Attrs{"id": "n3", "type": "mex", "from": types.ServerJID, "t": "1700004002"},
			Content: []waBinary.Node{{
				Tag:     "update",
				Attrs:   waBinary.Attrs{"op_name": "TextStatusUpdateNotification"},
				Content: []byte(`{"data":{"xwa2_notify_text_status_on_update":{"jid":null,"text":"bad"}}}`),
			}},
		},
		{
			Tag:   "notification",
			Attrs: waBinary.Attrs{"id": "n4", "type": "mex", "from": types.ServerJID, "t": "1700004003"},
			Content: []waBinary.Node{{
				Tag:     "update",
				Attrs:   waBinary.Attrs{"op_name": "OtherOp"},
				Content: []byte(`{"data":{"xwa2_notify_text_status_on_update":{"jid":"20000000010@lid","text":"wrong op"}}}`),
			}},
		},
		{
			Tag:   "notification",
			Attrs: waBinary.Attrs{"id": "n5", "type": "mex", "from": types.ServerJID, "t": "1700004004"},
			Content: []waBinary.Node{{
				Tag:     "update",
				Attrs:   waBinary.Attrs{"op_name": "TextStatusUpdateNotificationSideSub"},
				Content: []byte(`{"data":{"xwa2_notify_text_status_on_update_side_sub":{"hash":""}}}`),
			}},
		},
	} {
		cli.handleNotification(ctx, node)
	}
	if len(updates) != 1 || len(sideSubs) != 1 {
		t.Fatalf("malformed MEX notifications should not dispatch events: updates=%d sideSubs=%d", len(updates), len(sideSubs))
	}

	// 4. Legacy <notification type="status"><set>...</set></notification> still emits UserAbout.
	from := types.NewJID("15550000010", types.DefaultUserServer)
	cli.handleNotification(ctx, &waBinary.Node{
		Tag:     "notification",
		Attrs:   waBinary.Attrs{"id": "n6", "type": "status", "from": from, "t": "1700004010"},
		Content: []waBinary.Node{{Tag: "set", Content: []byte("Legacy about text")}},
	})
	if len(legacyAbouts) != 1 || legacyAbouts[0].JID != from || legacyAbouts[0].Status != "Legacy about text" {
		t.Fatalf("unexpected legacy UserAbout: %+v", legacyAbouts)
	}
}

func newTextStatusTestClient(t *testing.T, respond func(node *waBinary.Node) *waBinary.Node) (*Client, *sentNodes) {
	t.Helper()
	own := types.JID{User: "15550000001", Device: 1, Server: types.DefaultUserServer}
	device, _ := newSignalTestDevice(own, &store.NoopStore{})
	cli := NewClient(device, waLog.Noop)
	sent := &sentNodes{}
	cli.testSendHook = func(raw []byte) error {
		if err := sent.hook(raw); err != nil {
			return err
		}
		sent.mu.Lock()
		node := sent.nodes[len(sent.nodes)-1]
		sent.mu.Unlock()
		if respond != nil {
			if resp := respond(node); resp != nil && !cli.receiveResponse(context.Background(), resp) {
				t.Error("response had no registered waiter")
			}
		}
		return nil
	}
	return cli, sent
}

type textStatusTestLIDStore struct {
	store.NoopStore
	pnToLID map[types.JID]types.JID
	lidToPN map[types.JID]types.JID
	err     error
}

func newTextStatusTestLIDStore() *textStatusTestLIDStore {
	return &textStatusTestLIDStore{
		pnToLID: make(map[types.JID]types.JID),
		lidToPN: make(map[types.JID]types.JID),
	}
}

func (s *textStatusTestLIDStore) add(pn, lid types.JID) {
	pn = pn.ToNonAD()
	lid = lid.ToNonAD()
	s.pnToLID[pn] = lid
	s.lidToPN[lid] = pn
}

func (s *textStatusTestLIDStore) GetLIDForPN(_ context.Context, pn types.JID) (types.JID, error) {
	if s.err != nil {
		return types.EmptyJID, s.err
	}
	if lid, ok := s.pnToLID[pn.ToNonAD()]; ok {
		return types.JID{User: lid.User, Device: pn.Device, Server: types.HiddenUserServer}, nil
	}
	return types.EmptyJID, nil
}

func (s *textStatusTestLIDStore) GetPNForLID(_ context.Context, lid types.JID) (types.JID, error) {
	if s.err != nil {
		return types.EmptyJID, s.err
	}
	if pn, ok := s.lidToPN[lid.ToNonAD()]; ok {
		return types.JID{User: pn.User, Device: lid.Device, Server: types.DefaultUserServer}, nil
	}
	return types.EmptyJID, nil
}

func (s *textStatusTestLIDStore) GetManyLIDsForPNs(_ context.Context, pns []types.JID) (map[types.JID]types.JID, error) {
	if s.err != nil {
		return nil, s.err
	}
	out := make(map[types.JID]types.JID)
	for _, pn := range pns {
		if lid, ok := s.pnToLID[pn.ToNonAD()]; ok {
			out[pn] = types.JID{User: lid.User, Device: pn.Device, Server: types.HiddenUserServer}
		}
	}
	return out, nil
}
