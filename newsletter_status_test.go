// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func newNewsletterStatusTestClient(t *testing.T, respond func(node *waBinary.Node) *waBinary.Node) (*Client, *sentNodes) {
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

func TestSendNewsletterStatusTextMediaRevokeAndErrorAck(t *testing.T) {
	ctx := context.Background()
	channel := types.NewJID("120363000000001", types.NewsletterServer)

	t.Run("text_and_ai_content", func(t *testing.T) {
		cli, sent := newNewsletterStatusTestClient(t, func(node *waBinary.Node) *waBinary.Node {
			return &waBinary.Node{
				Tag: "ack",
				Attrs: waBinary.Attrs{
					"id":        node.AttrGetter().OptionalString("id"),
					"from":      channel,
					"class":     "status",
					"t":         "1700001000",
					"server_id": "105",
				},
			}
		})
		resp, err := cli.SendNewsletterStatus(ctx, channel, &waE2E.Message{
			Conversation: proto.String("channel hello"),
		}, SendNewsletterStatusExtra{ID: "CH-ST-1", AIContent: true})
		if err != nil {
			t.Fatalf("SendNewsletterStatus failed: %v", err)
		}
		if resp.ID != "CH-ST-1" || resp.ServerID != 105 || resp.Timestamp.Unix() != 1700001000 || resp.Chat != channel {
			t.Fatalf("unexpected response: %+v", resp)
		}
		if len(sent.nodes) != 1 {
			t.Fatalf("sent %d nodes, want 1", len(sent.nodes))
		}
		n := sent.nodes[0]
		if n.Tag != "status" || n.Attrs["id"] != "CH-ST-1" || n.Attrs["to"] != channel || n.Attrs["type"] != "text" {
			t.Fatalf("unexpected stanza: %+v", n)
		}
		pt, ok := n.GetOptionalChildByTag("plaintext")
		if !ok {
			t.Fatal("missing <plaintext>")
		}
		var decoded waE2E.Message
		if err := proto.Unmarshal(pt.Content.([]byte), &decoded); err != nil || decoded.GetConversation() != "channel hello" {
			t.Fatalf("plaintext decode = %q, err=%v", decoded.GetConversation(), err)
		}
		if _, ok := n.GetOptionalChildByTag("meta", "ai_content"); !ok {
			t.Fatalf("missing <meta><ai_content/></meta> in %+v", n)
		}
	})

	t.Run("media_with_handle", func(t *testing.T) {
		cli, sent := newNewsletterStatusTestClient(t, func(node *waBinary.Node) *waBinary.Node {
			return &waBinary.Node{
				Tag: "ack",
				Attrs: waBinary.Attrs{
					"id":        node.AttrGetter().OptionalString("id"),
					"from":      channel,
					"class":     "status",
					"t":         "1700001001",
					"server_id": "106",
				},
			}
		})
		resp, err := cli.SendNewsletterStatus(ctx, channel, &waE2E.Message{
			ImageMessage: &waE2E.ImageMessage{Caption: proto.String("pic")},
		}, SendNewsletterStatusExtra{ID: "CH-ST-2", MediaHandle: "handle-42"})
		if err != nil {
			t.Fatalf("SendNewsletterStatus media failed: %v", err)
		}
		if resp.ServerID != 106 {
			t.Fatalf("ServerID = %d, want 106", resp.ServerID)
		}
		n := sent.nodes[0]
		if n.Tag != "status" || n.Attrs["type"] != "media" || n.Attrs["media_id"] != "handle-42" {
			t.Fatalf("unexpected media stanza: %+v", n)
		}
		pt, ok := n.GetOptionalChildByTag("plaintext")
		if !ok || pt.AttrGetter().OptionalString("mediatype") != "image" {
			t.Fatalf("plaintext = %+v, want mediatype=image", pt)
		}
	})

	t.Run("revoke", func(t *testing.T) {
		cli, sent := newNewsletterStatusTestClient(t, func(node *waBinary.Node) *waBinary.Node {
			return &waBinary.Node{
				Tag: "ack",
				Attrs: waBinary.Attrs{
					"id":    node.AttrGetter().OptionalString("id"),
					"from":  channel,
					"class": "status",
					"t":     "1700001002",
				},
			}
		})
		if _, err := cli.RevokeNewsletterStatus(ctx, channel, "CH-ST-1"); err != nil {
			t.Fatalf("RevokeNewsletterStatus failed: %v", err)
		}
		if _, err := cli.SendNewsletterStatus(ctx, channel, cli.BuildRevoke(channel, types.EmptyJID, "CH-ST-2")); err != nil {
			t.Fatalf("SendNewsletterStatus revoke failed: %v", err)
		}
		if len(sent.nodes) != 2 {
			t.Fatalf("sent %d revoke stanzas, want 2", len(sent.nodes))
		}
		for i, wantID := range []string{"CH-ST-1", "CH-ST-2"} {
			n := sent.nodes[i]
			if n.Tag != "status" || n.Attrs["id"] != wantID || n.Attrs["to"] != channel || n.Attrs["type"] != "text" || n.Attrs["edit"] != string(types.EditAttributeAdminRevoke) {
				t.Fatalf("unexpected revoke stanza[%d]: %+v", i, n)
			}
			pt, ok := n.GetOptionalChildByTag("plaintext")
			if !ok || pt.Content != nil {
				t.Fatalf("expected empty <plaintext/> on revoke[%d], got %+v", i, pt)
			}
		}
	})

	t.Run("negative_ack_and_validation", func(t *testing.T) {
		cli, _ := newNewsletterStatusTestClient(t, func(node *waBinary.Node) *waBinary.Node {
			return &waBinary.Node{
				Tag: "ack",
				Attrs: waBinary.Attrs{
					"id":    node.AttrGetter().OptionalString("id"),
					"from":  channel,
					"class": "status",
					"t":     "1700001003",
					"error": "403",
				},
			}
		})
		if _, err := cli.SendNewsletterStatus(ctx, channel, &waE2E.Message{Conversation: proto.String("nope")}); !errors.Is(err, ErrServerReturnedError) {
			t.Fatalf("err = %v, want ErrServerReturnedError", err)
		}
		if _, err := cli.SendNewsletterStatus(ctx, types.StatusBroadcastJID, &waE2E.Message{Conversation: proto.String("bad")}); err == nil {
			t.Fatal("expected error for non-newsletter destination")
		}
	})
}

func TestNewsletterStatusReactionSendAndRevoke(t *testing.T) {
	ctx := context.Background()
	channel := types.NewJID("120363000000001", types.NewsletterServer)

	cli, sent := newNewsletterStatusTestClient(t, func(node *waBinary.Node) *waBinary.Node {
		return &waBinary.Node{
			Tag: "ack",
			Attrs: waBinary.Attrs{
				"id":    node.AttrGetter().OptionalString("id"),
				"from":  channel,
				"class": "status",
				"t":     "1700001100",
			},
		}
	})

	if err := cli.NewsletterSendStatusReaction(ctx, channel, 105, "❤️", "RX-1"); err != nil {
		t.Fatalf("send reaction failed: %v", err)
	}
	if err := cli.NewsletterSendStatusReaction(ctx, channel, 105, "", "RX-2"); err != nil {
		t.Fatalf("revoke reaction failed: %v", err)
	}
	if len(sent.nodes) != 2 {
		t.Fatalf("sent %d nodes, want 2", len(sent.nodes))
	}

	add := sent.nodes[0]
	if add.Tag != "status" || add.Attrs["type"] != "reaction" || add.Attrs["server_id"] != "105" || add.Attrs["edit"] != nil {
		t.Fatalf("unexpected add reaction stanza: %+v", add)
	}
	rx, ok := add.GetOptionalChildByTag("reaction")
	if !ok || rx.AttrGetter().OptionalString("code") != "❤️" {
		t.Fatalf("reaction child = %+v", rx)
	}

	rev := sent.nodes[1]
	if rev.Tag != "status" || rev.Attrs["type"] != "reaction" || rev.Attrs["server_id"] != "105" || rev.Attrs["edit"] != string(types.EditAttributeSenderRevoke) {
		t.Fatalf("unexpected revoke reaction stanza: %+v", rev)
	}
	rxRev, ok := rev.GetOptionalChildByTag("reaction")
	if !ok || rxRev.AttrGetter().OptionalString("code") != "" {
		t.Fatalf("revoke reaction child = %+v", rxRev)
	}
}

func TestGetNewsletterStatusesAndUpdatesAndMalformedParsing(t *testing.T) {
	ctx := context.Background()
	channel := types.NewJID("120363000000001", types.NewsletterServer)
	textPayload, err := proto.Marshal(&waE2E.Message{Conversation: proto.String("status body")})
	if err != nil {
		t.Fatal(err)
	}
	mediaPayload, err := proto.Marshal(&waE2E.Message{ImageMessage: &waE2E.ImageMessage{Caption: proto.String("cap")}})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("get_statuses", func(t *testing.T) {
		cli, sent := newNewsletterStatusTestClient(t, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag:   "statuses",
				Attrs: waBinary.Attrs{"jid": channel, "t": "1700002000"},
				Content: []waBinary.Node{
					{
						Tag:   "status",
						Attrs: waBinary.Attrs{"id": "S1", "server_id": "101", "t": "1700001900", "type": "text", "is_sender": "true"},
						Content: []waBinary.Node{
							{Tag: "plaintext", Content: textPayload},
							{Tag: "views_count", Attrs: waBinary.Attrs{"type": "views", "count": "42"}},
							{Tag: "reactions", Content: []waBinary.Node{{Tag: "reaction", Attrs: waBinary.Attrs{"code": "🔥", "count": "7"}}}},
						},
					},
					{
						Tag:   "status",
						Attrs: waBinary.Attrs{"id": "S2", "server_id": "102", "t": "1700001950", "type": "media"},
						Content: []waBinary.Node{
							{Tag: "plaintext", Attrs: waBinary.Attrs{"mediatype": "image"}, Content: mediaPayload},
						},
					},
					{
						Tag:     "status",
						Attrs:   waBinary.Attrs{"id": "S3", "server_id": "103", "t": "1700001960", "type": "text", "edit": "8"},
						Content: []waBinary.Node{{Tag: "plaintext"}},
					},
				},
			})
		})

		got, err := cli.GetNewsletterStatuses(ctx, channel, &GetNewsletterStatusesParams{
			Count:    50,
			After:    100,
			ViewRole: types.NewsletterRoleAdmin,
		})
		if err != nil {
			t.Fatalf("GetNewsletterStatuses failed: %v", err)
		}
		if len(sent.nodes) != 1 {
			t.Fatalf("sent %d IQs, want 1", len(sent.nodes))
		}
		iq := sent.nodes[0]
		if iq.Attrs["xmlns"] != "newsletter" || iq.Attrs["type"] != "get" || iq.Attrs["to"] != types.ServerJID {
			t.Fatalf("unexpected IQ attrs: %+v", iq.Attrs)
		}
		stReq, ok := iq.GetOptionalChildByTag("statuses")
		if !ok || stReq.Attrs["type"] != "jid" || stReq.Attrs["jid"] != channel || stReq.Attrs["count"] != "50" || stReq.Attrs["after"] != "100" || stReq.Attrs["view_role"] != "admin" {
			t.Fatalf("unexpected <statuses> request: %+v", stReq)
		}

		if len(got) != 3 {
			t.Fatalf("got %d statuses, want 3", len(got))
		}
		if got[0].MessageServerID != 101 || got[0].MessageID != "S1" || !got[0].IsSender || got[0].Message.GetConversation() != "status body" || !got[0].ViewsCountPresent || got[0].ViewsCount != 42 || got[0].ReactionCounts["🔥"] != 7 {
			t.Fatalf("status[0] = %+v", got[0])
		}
		if got[1].MessageServerID != 102 || got[1].MediaType != "image" || got[1].Message.GetImageMessage().GetCaption() != "cap" {
			t.Fatalf("status[1] = %+v", got[1])
		}
		if got[2].MessageServerID != 103 || got[2].Edit != types.EditAttributeAdminRevoke || got[2].Message != nil {
			t.Fatalf("status[2] = %+v", got[2])
		}

		// Both Before and After must be rejected.
		if _, err := cli.GetNewsletterStatuses(ctx, channel, &GetNewsletterStatusesParams{Before: 105, After: 100}); err == nil {
			t.Fatal("expected error when both Before and After are set")
		}
	})

	t.Run("get_status_updates", func(t *testing.T) {
		cli, sent := newNewsletterStatusTestClient(t, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag: "status_updates",
				Content: []waBinary.Node{{
					Tag:   "statuses",
					Attrs: waBinary.Attrs{"jid": channel, "t": "1700002100"},
					Content: []waBinary.Node{{
						Tag:   "status",
						Attrs: waBinary.Attrs{"server_id": "101"},
						Content: []waBinary.Node{
							{Tag: "views_count", Attrs: waBinary.Attrs{"type": "views", "count": "99"}},
							{Tag: "reactions", Content: []waBinary.Node{{Tag: "reaction", Attrs: waBinary.Attrs{"code": "👍", "count": "12"}}}},
						},
					}},
				}},
			})
		})

		since := time.Unix(1700001800, 0)
		got, err := cli.GetNewsletterStatusUpdates(ctx, channel, &GetNewsletterStatusUpdatesParams{Since: since})
		if err != nil {
			t.Fatalf("GetNewsletterStatusUpdates failed: %v", err)
		}
		iq := sent.nodes[0]
		if iq.Attrs["to"] != channel || iq.Attrs["xmlns"] != "newsletter" || iq.Attrs["type"] != "get" {
			t.Fatalf("unexpected updates IQ attrs: %+v", iq.Attrs)
		}
		su, ok := iq.GetOptionalChildByTag("status_updates")
		if !ok || su.Attrs["count"] != "100" || su.Attrs["after"] != "99" || su.Attrs["since"] != "1700001800" {
			t.Fatalf("unexpected <status_updates> request: %+v", su)
		}
		if len(got) != 1 || got[0].MessageServerID != 101 || got[0].ViewsCount != 99 || got[0].ReactionCounts["👍"] != 12 {
			t.Fatalf("updates = %+v", got)
		}
	})

	t.Run("malformed_responses", func(t *testing.T) {
		cli, _ := newNewsletterStatusTestClient(t, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag:     "statuses",
				Content: []waBinary.Node{{Tag: "status", Attrs: waBinary.Attrs{"id": "missing-server-id"}}},
			})
		})
		if _, err := cli.GetNewsletterStatuses(ctx, channel, nil); err == nil {
			t.Fatal("expected error for status missing server_id")
		}

		cliMissing, _ := newNewsletterStatusTestClient(t, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node)
		})
		if _, err := cliMissing.GetNewsletterStatuses(ctx, channel, nil); err == nil {
			t.Fatal("expected error for missing <statuses>")
		}
	})
}

func TestNewsletterMarkStatusViewedAndMyReactions(t *testing.T) {
	ctx := context.Background()
	channel := types.NewJID("120363000000001", types.NewsletterServer)

	t.Run("view_receipt", func(t *testing.T) {
		cli, sent := newNewsletterStatusTestClient(t, func(node *waBinary.Node) *waBinary.Node {
			return &waBinary.Node{
				Tag: "ack",
				Attrs: waBinary.Attrs{
					"id":    node.AttrGetter().OptionalString("id"),
					"from":  channel,
					"class": "receipt",
					"type":  "view",
				},
			}
		})
		if err := cli.NewsletterMarkStatusViewed(ctx, channel, []types.MessageServerID{101, 102}); err != nil {
			t.Fatalf("NewsletterMarkStatusViewed failed: %v", err)
		}
		n := sent.nodes[0]
		if n.Tag != "receipt" || n.Attrs["to"] != channel || n.Attrs["type"] != "view" || n.Attrs["class"] != "status" {
			t.Fatalf("unexpected receipt stanza: %+v", n)
		}
		list, ok := n.GetOptionalChildByTag("list")
		if !ok || len(list.GetChildren()) != 2 || list.GetChildren()[0].Attrs["server_id"] != "101" || list.GetChildren()[1].Attrs["server_id"] != "102" {
			t.Fatalf("unexpected receipt list: %+v", list)
		}
	})

	t.Run("my_reactions", func(t *testing.T) {
		cli, sent := newNewsletterStatusTestClient(t, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag:   "my_addons",
				Attrs: waBinary.Attrs{"type": "status"},
				Content: []waBinary.Node{{
					Tag:   "statuses",
					Attrs: waBinary.Attrs{"jid": channel},
					Content: []waBinary.Node{{
						Tag:   "status",
						Attrs: waBinary.Attrs{"server_id": "101"},
						Content: []waBinary.Node{{
							Tag:   "reaction",
							Attrs: waBinary.Attrs{"code": "❤️", "t": "1700003000"},
						}},
					}},
				}},
			})
		})
		got, err := cli.GetNewsletterStatusMyReactions(ctx, channel, 25)
		if err != nil {
			t.Fatalf("GetNewsletterStatusMyReactions failed: %v", err)
		}
		iq := sent.nodes[0]
		ma, ok := iq.GetOptionalChildByTag("my_addons")
		if !ok || ma.Attrs["type"] != "status" || ma.Attrs["limit"] != "25" || ma.Attrs["jid"] != channel {
			t.Fatalf("unexpected my_addons request: %+v", ma)
		}
		if len(got) != 1 || got[0].JID != channel || len(got[0].Reactions) != 1 || got[0].Reactions[0].MessageServerID != 101 || got[0].Reactions[0].Code != "❤️" || got[0].Reactions[0].Timestamp.Unix() != 1700003000 {
			t.Fatalf("my reactions = %+v", got)
		}
	})
}
