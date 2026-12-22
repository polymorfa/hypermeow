// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"encoding/base64"
	"reflect"
	"testing"

	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

func TestGetNewsletterPollVoters(t *testing.T) {
	optionHash := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	encodedHash := base64.StdEncoding.EncodeToString(optionHash)
	cli, sent := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		return makeMexIQResult(req, `{
			"data": {
				"voter_list": {
					"votes": [{
						"vote_hash": "`+encodedHash+`",
						"voter_list": {
							"edges": [{
								"action_time": "1700000000123456",
								"node": {"id": "100000000001@lid"}
							}]
						}
					}]
				}
			}
		}`)
	})

	nl := types.NewJID("120363000000000001", types.NewsletterServer)
	voters, err := cli.GetNewsletterPollVoters(context.Background(), nl, 42, &GetNewsletterPollVotersParams{
		Limit:    100,
		VoteHash: optionHash,
	})
	if err != nil {
		t.Fatal(err)
	}
	vars := assertMexRequest(t, (*sent)[0], "9407762219322536")
	wantVars := map[string]any{
		"input": map[string]any{
			"limit":         float64(100),
			"server_id":     "42",
			"newsletter_id": "120363000000000001@newsletter",
			"vote_hash":     encodedHash,
		},
	}
	if !reflect.DeepEqual(vars, wantVars) {
		t.Fatalf("variables = %#v, want %#v", vars, wantVars)
	}
	if len(voters) != 1 || !bytes.Equal(voters[0].VoteHash, optionHash) || len(voters[0].Voters) != 1 {
		t.Fatalf("unexpected voters: %+v", voters)
	}
	v := voters[0].Voters[0]
	if v.JID.String() != "100000000001@lid" || v.Timestamp.UnixMicro() != 1700000000123456 {
		t.Fatalf("unexpected voter entry: %+v", v)
	}

	// Malformed inputs: non-LID voter, invalid base64, invalid action_time, missing voter_list.
	for _, body := range []string{
		`{"data":{}}`,
		`{"data":{"voter_list":{"votes":[{"vote_hash":"!!!not-b64","voter_list":{"edges":[]}}]}}}`,
		`{"data":{"voter_list":{"votes":[{"vote_hash":"` + encodedHash + `","voter_list":{"edges":[{"action_time":"1700000000000000","node":{"id":"15551234567@s.whatsapp.net"}}]}}]}}}`,
		`{"data":{"voter_list":{"votes":[{"vote_hash":"` + encodedHash + `","voter_list":{"edges":[{"action_time":"not-a-number","node":{"id":"100000000001@lid"}}]}}]}}}`,
	} {
		badCli, _ := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
			return makeMexIQResult(req, body)
		})
		if _, err := badCli.GetNewsletterPollVoters(context.Background(), nl, 42, nil); err == nil {
			t.Fatalf("expected error for malformed poll voters body: %s", body)
		}
	}
}

func TestGetNewsletterReactionSenders(t *testing.T) {
	cli, sent := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		return makeMexIQResult(req, `{
			"data": {
				"xwa2_newsletters_reaction_sender_list": {
					"reactions": [{
						"reaction_code": "❤️",
						"sender_list": {
							"edges": [{
								"node": {
									"id": "100000000002@lid",
									"profile_pic_direct_path": "/v/t61/pic.jpg"
								}
							}]
						}
					}]
				}
			}
		}`)
	})

	nl := types.NewJID("120363000000000001", types.NewsletterServer)
	groups, err := cli.GetNewsletterReactionSenders(context.Background(), nl, 77)
	if err != nil {
		t.Fatal(err)
	}
	vars := assertMexRequest(t, (*sent)[0], "29575462448733991")
	wantVars := map[string]any{
		"input": map[string]any{
			"id":        "120363000000000001@newsletter",
			"server_id": "77",
		},
	}
	if !reflect.DeepEqual(vars, wantVars) {
		t.Fatalf("variables = %#v, want %#v", vars, wantVars)
	}
	if len(groups) != 1 || groups[0].ReactionCode != "❤️" || len(groups[0].Senders) != 1 {
		t.Fatalf("unexpected reaction senders: %+v", groups)
	}
	if groups[0].Senders[0].JID.String() != "100000000002@lid" || groups[0].Senders[0].ProfilePicDirectPath != "/v/t61/pic.jpg" {
		t.Fatalf("unexpected reaction sender entry: %+v", groups[0].Senders[0])
	}

	badCli, _ := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		return makeMexIQResult(req, `{"data":{"xwa2_newsletters_reaction_sender_list":null}}`)
	})
	if _, err := badCli.GetNewsletterReactionSenders(context.Background(), nl, 77); err == nil {
		t.Fatal("expected error for null reaction senders response")
	}
}

func TestGetNewsletterQuestionResponsesAndMyResponses(t *testing.T) {
	nl := types.NewJID("120363000000000001", types.NewsletterServer)
	payload, err := proto.Marshal(&waE2E.Message{
		QuestionResponseMessage: &waE2E.QuestionResponseMessage{
			Key:  &waCommon.MessageKey{RemoteJID: proto.String(nl.String()), FromMe: proto.Bool(false), ID: proto.String("RESP-1")},
			Text: proto.String("Great topic!"),
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	cli, sent := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		if _, ok := req.GetOptionalChildByTag("question_responses"); ok {
			return &waBinary.Node{
				Tag: "iq",
				Attrs: waBinary.Attrs{
					"id":   req.AttrGetter().String("id"),
					"type": "result",
					"from": nl,
				},
				Content: []waBinary.Node{{
					Tag:   "question_responses",
					Attrs: waBinary.Attrs{"server_id": "105"},
					Content: []waBinary.Node{{
						Tag: "question_response",
						Content: []waBinary.Node{
							{
								Tag:   "message",
								Attrs: waBinary.Attrs{"id": "RESP-1", "t": "1700000500", "type": "text"},
								Content: []waBinary.Node{
									{Tag: "meta", Attrs: waBinary.Attrs{"questiontype": "response", "response_server_id": "9001"}},
									{Tag: "plaintext", Content: payload},
								},
							},
							{
								Tag:     "sender",
								Attrs:   waBinary.Attrs{"lid": types.NewJID("100000000009", types.HiddenUserServer), "notify_name": "Alice"},
								Content: []waBinary.Node{{Tag: "picture", Attrs: waBinary.Attrs{"direct_path": "/v/alice.jpg"}}},
							},
							{
								Tag:     "flags",
								Content: []waBinary.Node{{Tag: "replied"}, {Tag: "starred"}},
							},
							{
								Tag:     "reactions",
								Content: []waBinary.Node{{Tag: "reaction", Attrs: waBinary.Attrs{"code": "like"}}},
							},
						},
					}},
				}},
			}
		}
		return &waBinary.Node{
			Tag: "iq",
			Attrs: waBinary.Attrs{
				"id":   req.AttrGetter().String("id"),
				"type": "result",
				"from": nl,
			},
			Content: []waBinary.Node{{
				Tag:   "my_question_responses",
				Attrs: waBinary.Attrs{"server_id": "105"},
				Content: []waBinary.Node{{
					Tag: "question_response",
					Content: []waBinary.Node{
						{
							Tag:   "message",
							Attrs: waBinary.Attrs{"id": "RESP-1", "t": "1700000500", "type": "text", "is_sender": "true"},
							Content: []waBinary.Node{
								{Tag: "meta", Attrs: waBinary.Attrs{"questiontype": "response", "response_server_id": "9001"}},
								{Tag: "plaintext", Content: payload},
							},
						},
						{
							Tag:     "reactions",
							Content: []waBinary.Node{{Tag: "reaction", Attrs: waBinary.Attrs{"code": "like"}}},
						},
					},
				}},
			}},
		}
	})

	responses, err := cli.GetNewsletterQuestionResponses(context.Background(), nl, 105, &GetNewsletterQuestionResponsesParams{
		Count:       20,
		Before:      "cursor-1",
		Filter:      types.NewsletterQuestionResponseFilterStarred,
		SearchQuery: "topic",
	})
	if err != nil {
		t.Fatal(err)
	}
	req := (*sent)[0]
	if req.AttrGetter().String("xmlns") != "newsletter" || req.AttrGetter().String("type") != "get" || req.AttrGetter().JID("to") != nl {
		t.Fatalf("unexpected question responses IQ attrs: %#v", req.Attrs)
	}
	qrNode, ok := req.GetOptionalChildByTag("question_responses")
	if !ok || qrNode.AttrGetter().Int("server_id") != 105 || qrNode.AttrGetter().Int("count") != 20 || qrNode.AttrGetter().String("before") != "cursor-1" {
		t.Fatalf("unexpected <question_responses> node: %+v", qrNode)
	}
	filtersNode, ok := qrNode.GetOptionalChildByTag("filters")
	if !ok {
		t.Fatal("missing <filters>")
	}
	if _, ok := filtersNode.GetOptionalChildByTag("starred"); !ok {
		t.Fatal("missing <starred> filter")
	}
	searchNode, ok := qrNode.GetOptionalChildByTag("search")
	if !ok || searchNode.AttrGetter().String("text") != "topic" {
		t.Fatalf("unexpected <search> node: %+v", searchNode)
	}

	if len(responses) != 1 {
		t.Fatalf("got %d responses, want 1", len(responses))
	}
	r := responses[0]
	if r.ResponseServerID != "9001" || r.Text != "Great topic!" || r.SenderLID.String() != "100000000009@lid" || r.SenderNotifyName != "Alice" || r.SenderPictureDirectPath != "/v/alice.jpg" || !r.Replied || !r.Starred || r.ReactionCode != "like" {
		t.Fatalf("unexpected parsed question response: %+v", r)
	}

	myResponses, err := cli.GetMyNewsletterQuestionResponses(context.Background(), nl, 105)
	if err != nil {
		t.Fatal(err)
	}
	myReq := (*sent)[1]
	myNode, ok := myReq.GetOptionalChildByTag("my_question_responses")
	if !ok || myNode.AttrGetter().Int("server_id") != 105 {
		t.Fatalf("unexpected <my_question_responses> node: %+v", myNode)
	}
	if len(myResponses) != 1 || !myResponses[0].IsSender || myResponses[0].ResponseServerID != "9001" || myResponses[0].ReactionCode != "like" {
		t.Fatalf("unexpected my responses: %+v", myResponses)
	}

	if _, err := cli.GetNewsletterQuestionResponses(context.Background(), nl, 105, &GetNewsletterQuestionResponsesParams{SearchQuery: "ab"}); err == nil {
		t.Fatal("expected short search query error")
	}
	if _, err := cli.GetNewsletterQuestionResponses(context.Background(), nl, 105, &GetNewsletterQuestionResponsesParams{Filter: "bogus"}); err == nil {
		t.Fatal("expected invalid filter error")
	}

	// Server ID mismatch in response must fail.
	mismatchCli, _ := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		return &waBinary.Node{
			Tag:     "iq",
			Attrs:   waBinary.Attrs{"id": req.AttrGetter().String("id"), "type": "result", "from": nl},
			Content: []waBinary.Node{{Tag: "question_responses", Attrs: waBinary.Attrs{"server_id": "999"}}},
		}
	})
	if _, err := mismatchCli.GetNewsletterQuestionResponses(context.Background(), nl, 105, nil); err == nil {
		t.Fatal("expected server_id mismatch error")
	}
}

func TestNewsletterQuestionResponseMutationsAndActions(t *testing.T) {
	nl := types.NewJID("120363000000000001", types.NewsletterServer)
	cli, sent := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		if req.Tag == "iq" {
			return makeMexIQResult(req, `{"data":{"xwa2_newsletter_question_response_state_update":{"id":"120363000000000001@newsletter"}}}`)
		}
		return &waBinary.Node{
			Tag: "ack",
			Attrs: waBinary.Attrs{
				"id":                 req.AttrGetter().String("id"),
				"t":                  "1700000600",
				"response_server_id": "777",
			},
		}
	})

	// 1. Send question response
	sendRes, err := cli.SendNewsletterQuestionResponse(context.Background(), nl, 105, "My answer", "MSG-SEND-1")
	if err != nil {
		t.Fatal(err)
	}
	if sendRes.ResponseServerID != "777" || sendRes.ID != "MSG-SEND-1" || sendRes.Timestamp.Unix() != 1700000600 {
		t.Fatalf("unexpected send result: %+v", sendRes)
	}
	sendNode := (*sent)[0]
	if sendNode.Tag != "message" || sendNode.AttrGetter().String("type") != "text" || sendNode.AttrGetter().Int("server_id") != 105 {
		t.Fatalf("unexpected send message stanza: %+v", sendNode)
	}
	metaNode, ok := sendNode.GetOptionalChildByTag("meta")
	if !ok || metaNode.AttrGetter().String("questiontype") != "response" {
		t.Fatalf("unexpected send meta node: %+v", metaNode)
	}
	ptNode, ok := sendNode.GetOptionalChildByTag("plaintext")
	if !ok {
		t.Fatal("missing plaintext node")
	}
	var decoded waE2E.Message
	if err := proto.Unmarshal(ptNode.Content.([]byte), &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.GetQuestionResponseMessage().GetText() != "My answer" || decoded.GetQuestionResponseMessage().GetKey().GetID() != "MSG-SEND-1" {
		t.Fatalf("unexpected question response proto: %+v", decoded.GetQuestionResponseMessage())
	}

	// 2. Delete my question response
	if err := cli.DeleteMyNewsletterQuestionResponse(context.Background(), nl, 105, "777", "MSG-DEL-1"); err != nil {
		t.Fatal(err)
	}
	delNode := (*sent)[1]
	if delNode.AttrGetter().String("edit") != "7" || delNode.AttrGetter().String("type") != "text" || delNode.AttrGetter().Int("server_id") != 105 {
		t.Fatalf("unexpected delete stanza: %+v", delNode)
	}
	delMeta, ok := delNode.GetOptionalChildByTag("meta")
	if !ok || delMeta.AttrGetter().String("questiontype") != "response" || delMeta.AttrGetter().String("response_server_id") != "777" {
		t.Fatalf("unexpected delete meta: %+v", delMeta)
	}

	// 3. Like and unlike question response
	if err := cli.NewsletterSendQuestionResponseReaction(context.Background(), nl, 105, "777", types.NewsletterQuestionResponseLikeReaction, "MSG-LIKE-1"); err != nil {
		t.Fatal(err)
	}
	likeNode := (*sent)[2]
	if likeNode.AttrGetter().String("type") != "reaction" || likeNode.AttrGetter().OptionalString("edit") != "" {
		t.Fatalf("unexpected like stanza: %+v", likeNode)
	}
	reactChild, ok := likeNode.GetOptionalChildByTag("reaction")
	if !ok || reactChild.AttrGetter().String("code") != "like" {
		t.Fatalf("unexpected like reaction child: %+v", reactChild)
	}

	if err := cli.NewsletterSendQuestionResponseReaction(context.Background(), nl, 105, "777", "", "MSG-UNLIKE-1"); err != nil {
		t.Fatal(err)
	}
	unlikeNode := (*sent)[3]
	if unlikeNode.AttrGetter().String("type") != "reaction" || unlikeNode.AttrGetter().String("edit") != "7" {
		t.Fatalf("unexpected unlike stanza: %+v", unlikeNode)
	}

	// 4. Update question response state via MEX
	if err := cli.UpdateNewsletterQuestionResponseState(context.Background(), nl, 105, "777", types.NewsletterQuestionResponseStateStar); err != nil {
		t.Fatal(err)
	}
	vars := assertMexRequest(t, (*sent)[4], "24636260219323456")
	wantVars := map[string]any{
		"newsletter_id":      "120363000000000001@newsletter",
		"server_id":          "105",
		"response_server_id": "777",
		"state":              "STAR",
	}
	if !reflect.DeepEqual(vars, wantVars) {
		t.Fatalf("state update vars = %#v, want %#v", vars, wantVars)
	}

	if err := cli.UpdateNewsletterQuestionResponseState(context.Background(), nl, 105, "777", "BOGUS"); err == nil {
		t.Fatal("expected invalid state error")
	}
}

func TestNewsletterDisclosuresLabelsAndPreservationOnReceive(t *testing.T) {
	nl := types.NewJID("120363000000000001", types.NewsletterServer)

	// 1. MEX mutations for AI-content and paid-partnership labels.
	cli, sent := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		q := req.GetChildByTag("query")
		switch q.AttrGetter().String("query_id") {
		case "27909718265289596":
			return makeMexIQResult(req, `{"data":{"xwa2_newsletter_label_ai_content":{"id":"120363000000000001@newsletter"}}}`)
		case "26102375079404865":
			return makeMexIQResult(req, `{"data":{"xwa2_newsletter_label_paid_partnership":{"id":"120363000000000001@newsletter"}}}`)
		default:
			return &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"id": req.AttrGetter().String("id"), "t": "1700000700", "server_id": "201"}}
		}
	})

	if err := cli.LabelNewsletterAIContent(context.Background(), nl, 200, ""); err != nil {
		t.Fatal(err)
	}
	aiVars := assertMexRequest(t, (*sent)[0], "27909718265289596")
	if !reflect.DeepEqual(aiVars, map[string]any{"newsletter_id": nl.String(), "server_id": "200", "message_type": "MESSAGE"}) {
		t.Fatalf("unexpected AI label vars: %#v", aiVars)
	}

	if err := cli.AddNewsletterPaidPartnershipLabel(context.Background(), nl, 200, types.NewsletterLabelMessageTypeStatus); err != nil {
		t.Fatal(err)
	}
	ppVars := assertMexRequest(t, (*sent)[1], "26102375079404865")
	if !reflect.DeepEqual(ppVars, map[string]any{"newsletter_id": nl.String(), "server_id": "200", "message_type": "STATUS"}) {
		t.Fatalf("unexpected paid partnership vars: %#v", ppVars)
	}

	// 2. Sending a channel message with NewsletterAIContent adds <meta><ai_content/></meta>.
	if _, err := cli.SendMessage(context.Background(), nl, &waE2E.Message{Conversation: proto.String("AI post")}, SendRequestExtra{
		ID:                  "AI-SEND-1",
		NewsletterAIContent: true,
	}); err != nil {
		t.Fatal(err)
	}
	pubMeta, ok := (*sent)[2].GetOptionalChildByTag("meta")
	if !ok {
		t.Fatal("missing <meta> on published AI newsletter message")
	}
	if _, ok := pubMeta.GetOptionalChildByTag("ai_content"); !ok {
		t.Fatal("missing <ai_content/> inside <meta> on published AI newsletter message")
	}

	// 3. Receiving incoming channel messages & statuses MUST NOT drop disclosures,
	// even when split across multiple <meta> elements or combined with edit timestamps.
	payload, err := proto.Marshal(&waE2E.Message{Conversation: proto.String("Sponsored AI post")})
	if err != nil {
		t.Fatal(err)
	}
	for _, isStatus := range []bool{false, true} {
		var gotMsg *events.Message
		recvCli, _ := newTestNewsletterClient(t, nil)
		recvCli.AddEventHandler(func(evt any) {
			if m, ok := evt.(*events.Message); ok {
				gotMsg = m
			}
		})
		node := &waBinary.Node{
			Tag:   "message",
			Attrs: waBinary.Attrs{"id": "DISC-1", "from": nl, "t": "1700000800", "type": "text", "server_id": "301"},
			Content: []waBinary.Node{
				{Tag: "plaintext", Content: payload},
				{Tag: "meta", Attrs: waBinary.Attrs{"msg_edit_t": "1700000850000", "original_msg_t": "1700000800"}, Content: []waBinary.Node{{Tag: "ai_content"}}},
				{Tag: "meta", Content: []waBinary.Node{{Tag: "paid_partnership"}}},
			},
		}
		if isStatus {
			node.Tag = "status"
			recvCli.handleStatusMessage(context.Background(), node)
		} else {
			recvCli.handleEncryptedMessage(context.Background(), node)
		}
		if gotMsg == nil || gotMsg.NewsletterMeta == nil {
			t.Fatalf("isStatus=%v: missing message or NewsletterMeta", isStatus)
		}
		if !gotMsg.NewsletterMeta.HasAIContentLabel || !gotMsg.NewsletterMeta.HasPaidPartnershipLabel {
			t.Fatalf("isStatus=%v: disclosure dropped: %+v", isStatus, gotMsg.NewsletterMeta)
		}
		if gotMsg.NewsletterMeta.EditTS.UnixMilli() != 1700000850000 || gotMsg.NewsletterMeta.OriginalTS.Unix() != 1700000800 {
			t.Fatalf("isStatus=%v: edit timestamps lost: %+v", isStatus, gotMsg.NewsletterMeta)
		}
	}

	// 4. Fetching channel history (parseNewsletterMessages) MUST NOT drop disclosures.
	msgs := cli.parseNewsletterMessages(&waBinary.Node{
		Tag: "messages",
		Content: []waBinary.Node{{
			Tag:   "message",
			Attrs: waBinary.Attrs{"server_id": "301", "id": "DISC-1", "type": "text", "t": "1700000800"},
			Content: []waBinary.Node{
				{Tag: "plaintext", Content: payload},
				{Tag: "meta", Content: []waBinary.Node{{Tag: "ai_content"}, {Tag: "paid_partnership"}}},
			},
		}},
	})
	if len(msgs) != 1 || !msgs[0].HasAIContentLabel || !msgs[0].HasPaidPartnershipLabel {
		t.Fatalf("parseNewsletterMessages dropped disclosures: %+v", msgs)
	}
}

func TestNewsletterEngagementNotifications(t *testing.T) {
	nl := types.NewJID("120363000000000001", types.NewsletterServer)
	cli, _ := newTestNewsletterClient(t, nil)
	var (
		gotAI       *events.NewsletterAIContentUpdate
		gotPP       *events.NewsletterPaidPartnershipUpdate
		gotState    *events.NewsletterQuestionResponseStateChange
		gotQRR      []*events.NewsletterQuestionResponseReaction
		gotLiveUpds int
	)
	cli.AddEventHandler(func(evt any) {
		switch e := evt.(type) {
		case *events.NewsletterAIContentUpdate:
			gotAI = e
		case *events.NewsletterPaidPartnershipUpdate:
			gotPP = e
		case *events.NewsletterQuestionResponseStateChange:
			gotState = e
		case *events.NewsletterQuestionResponseReaction:
			gotQRR = append(gotQRR, e)
		case *events.NewsletterLiveUpdate:
			gotLiveUpds++
		}
	})

	// MEX notifications
	cli.handleMexNotification(context.Background(), &waBinary.Node{
		Tag:   "notification",
		Attrs: waBinary.Attrs{"t": "1700001000"},
		Content: []waBinary.Node{
			{
				Tag:     "update",
				Attrs:   waBinary.Attrs{"op_name": "NotificationNewsletterAIContentUpdate"},
				Content: []byte(`{"data":{"xwa2_notify_newsletter_ai_content_update":{"newsletter_id":"120363000000000001@newsletter","server_id":"401","message_type":"MESSAGE"}}}`),
			},
			{
				Tag:     "update",
				Attrs:   waBinary.Attrs{"op_name": "NotificationNewsletterPaidPartnershipUpdate"},
				Content: []byte(`{"data":{"xwa2_notify_newsletter_paid_partnership_update":{"newsletter_id":"120363000000000001@newsletter","server_id":402,"message_type":"STATUS"}}}`),
			},
			{
				Tag:     "update",
				Attrs:   waBinary.Attrs{"op_name": "NewsletterResponseStateUpdate"},
				Content: []byte(`{"data":{"xwa2_notify_newsletter_response_state_update":{"newsletter_id":"120363000000000001@newsletter","server_id":"105","response_server_id":"9001","response_state":"HIDE"}}}`),
			},
		},
	})
	if gotAI == nil || gotAI.ID != nl || gotAI.MessageServerID != 401 || gotAI.MessageType != types.NewsletterLabelMessageTypeMessage {
		t.Fatalf("unexpected AI content notification: %+v", gotAI)
	}
	if gotPP == nil || gotPP.ID != nl || gotPP.MessageServerID != 402 || gotPP.MessageType != types.NewsletterLabelMessageTypeStatus {
		t.Fatalf("unexpected paid partnership notification: %+v", gotPP)
	}
	if gotState == nil || gotState.QuestionServerID != 105 || gotState.ResponseServerID != "9001" || gotState.State != types.NewsletterQuestionResponseStateHide {
		t.Fatalf("unexpected response state notification: %+v", gotState)
	}

	// Newsletter question response reaction & revoke notifications
	respPayload, err := proto.Marshal(&waE2E.Message{
		QuestionResponseMessage: &waE2E.QuestionResponseMessage{Text: proto.String("Liked response")},
	})
	if err != nil {
		t.Fatal(err)
	}
	cli.handleNewsletterNotification(context.Background(), &waBinary.Node{
		Tag:   "notification",
		Attrs: waBinary.Attrs{"from": nl, "t": "1700001100"},
		Content: []waBinary.Node{{
			Tag:   "question_response_reaction",
			Attrs: waBinary.Attrs{"id": "RESP-1", "server_id": "105"},
			Content: []waBinary.Node{
				{Tag: "reaction", Attrs: waBinary.Attrs{"code": "like"}},
				{Tag: "plaintext", Content: respPayload},
			},
		}},
	})
	cli.handleNewsletterNotification(context.Background(), &waBinary.Node{
		Tag:   "notification",
		Attrs: waBinary.Attrs{"from": nl, "t": "1700001200", "offline": "0"},
		Content: []waBinary.Node{{
			Tag:     "question_response_reaction",
			Attrs:   waBinary.Attrs{"id": "RESP-1", "server_id": "105"},
			Content: []waBinary.Node{{Tag: "reaction"}},
		}},
	})
	if gotLiveUpds != 0 {
		t.Fatalf("question_response_reaction emitted %d unexpected NewsletterLiveUpdate events", gotLiveUpds)
	}
	if len(gotQRR) != 2 {
		t.Fatalf("got %d question response reaction events, want 2", len(gotQRR))
	}
	if gotQRR[0].ReactionCode != "like" || gotQRR[0].Message.GetQuestionResponseMessage().GetText() != "Liked response" || gotQRR[0].Offline {
		t.Fatalf("unexpected like notification: %+v", gotQRR[0])
	}
	if gotQRR[1].ReactionCode != "" || !gotQRR[1].Offline || gotQRR[1].Message != nil {
		t.Fatalf("unexpected revoke notification: %+v", gotQRR[1])
	}
}
