// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"testing"

	"github.com/polymorfa/libsignal-protocol-go/session"
	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func TestViewOnceMediaMetaNode(t *testing.T) {
	cli := &Client{}

	viewOnceCases := map[string]*waE2E.Message{
		"viewOnce image": {
			ViewOnceMessage: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{}},
			},
		},
		"viewOnce video": {
			ViewOnceMessage: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{VideoMessage: &waE2E.VideoMessage{}},
			},
		},
		"viewOnce ptv": {
			ViewOnceMessage: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{PtvMessage: &waE2E.VideoMessage{}},
			},
		},
		"viewOnceV2 image": {
			ViewOnceMessageV2: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{}},
			},
		},
		"viewOnceV2Extension ptt audio": {
			ViewOnceMessageV2Extension: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{AudioMessage: &waE2E.AudioMessage{PTT: proto.Bool(true)}},
			},
		},
		"ephemeral viewOnce image": {
			EphemeralMessage: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{
					ViewOnceMessage: &waE2E.FutureProofMessage{
						Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{}},
					},
				},
			},
		},
		"dsm viewOnce image": {
			DeviceSentMessage: &waE2E.DeviceSentMessage{
				DestinationJID: proto.String("200000000002@lid"),
				Message: &waE2E.Message{
					ViewOnceMessage: &waE2E.FutureProofMessage{
						Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{}},
					},
				},
			},
		},
		"direct image viewOnce flag": {
			ImageMessage: &waE2E.ImageMessage{ViewOnce: proto.Bool(true)},
		},
		"direct video viewOnce flag": {
			VideoMessage: &waE2E.VideoMessage{ViewOnce: proto.Bool(true)},
		},
		"direct ptv viewOnce flag": {
			PtvMessage: &waE2E.VideoMessage{ViewOnce: proto.Bool(true)},
		},
		"direct audio viewOnce flag": {
			AudioMessage: &waE2E.AudioMessage{ViewOnce: proto.Bool(true)},
		},
		"ephemeral direct image viewOnce flag": {
			EphemeralMessage: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{ViewOnce: proto.Bool(true)}},
			},
		},
	}

	nonViewOnceCases := map[string]*waE2E.Message{
		"conversation":  {Conversation: proto.String("hi")},
		"plain image":   {ImageMessage: &waE2E.ImageMessage{}},
		"image false":   {ImageMessage: &waE2E.ImageMessage{ViewOnce: proto.Bool(false)}},
		"plain video":   {VideoMessage: &waE2E.VideoMessage{}},
		"plain audio":   {AudioMessage: &waE2E.AudioMessage{}},
		"ext text flag": {ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("hi"), ViewOnce: proto.Bool(true)}},
		"viewOnce interactive": {
			ViewOnceMessage: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{}},
			},
		},
		"viewOnceV2 list": {
			ViewOnceMessageV2: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{ListMessage: &waE2E.ListMessage{}},
			},
		},
		"viewOnceV2Extension document": {
			ViewOnceMessageV2Extension: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{}},
			},
		},
		"viewOnce sticker": {
			ViewOnceMessage: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{StickerMessage: &waE2E.StickerMessage{}},
			},
		},
		"viewOnce conversation": {
			ViewOnceMessage: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{Conversation: proto.String("text")},
			},
		},
	}

	for name, msg := range viewOnceCases {
		t.Run("view_once/"+name, func(t *testing.T) {
			content := cli.getMessageContent(waBinary.Node{Tag: "participants"}, msg, waBinary.Attrs{"type": "media"}, false, nodeExtraParams{})
			node := waBinary.Node{Tag: "message", Content: content}
			metas := node.GetChildrenByTag("meta")
			if len(metas) != 1 {
				t.Fatalf("meta count = %d, want 1 (content: %#v)", len(metas), content)
			}
			if got := metas[0].AttrGetter().OptionalString("view_once"); got != "true" {
				t.Fatalf("meta view_once = %q, want \"true\"", got)
			}
		})
	}

	for name, msg := range nonViewOnceCases {
		t.Run("not_view_once/"+name, func(t *testing.T) {
			content := cli.getMessageContent(waBinary.Node{Tag: "participants"}, msg, waBinary.Attrs{"type": "media"}, false, nodeExtraParams{})
			node := waBinary.Node{Tag: "message", Content: content}
			for _, meta := range node.GetChildrenByTag("meta") {
				if got := meta.AttrGetter().OptionalString("view_once"); got != "" {
					t.Fatalf("unexpected meta view_once = %q", got)
				}
			}
		})
	}
	if isViewOnceMedia(nil) {
		t.Fatal("isViewOnceMedia(nil) = true, want false")
	}
	if isViewOnceMedia(&waE2E.Message{ViewOnceMessage: &waE2E.FutureProofMessage{}}) {
		t.Fatal("isViewOnceMedia(empty viewOnce) = true, want false")
	}
}

func TestViewOnceMetaMergesWithExistingMetaAndSurvivesRetry(t *testing.T) {
	ctx := context.Background()
	ownPN := types.JID{User: "15550000011", Device: 1, Server: types.DefaultUserServer}
	ownLID := types.JID{User: "100000000011", Device: 1, Server: types.HiddenUserServer}
	ownPrimary := types.JID{User: "100000000011", Device: 0, Server: types.HiddenUserServer}
	peerLID := types.JID{User: "200000000022", Device: 0, Server: types.HiddenUserServer}

	companion, _ := newSignalTestDevice(ownPN, &lidStub{})
	companion.LID = ownLID
	cli := NewClient(companion, waLog.Noop)
	sent := &sentNodes{}
	cli.testSendHook = sent.hook

	for _, target := range []types.JID{peerLID, ownPrimary} {
		dev, _ := newSignalTestDevice(target, &lidStub{})
		builder := session.NewBuilderFromSignal(companion, target.SignalAddress(), pbSerializer)
		if err := builder.ProcessBundle(ctx, signalTestBundle(t, dev, uint32(target.Device))); err != nil {
			t.Fatal(err)
		}
	}

	msg := &waE2E.Message{
		ViewOnceMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{ViewOnce: proto.Bool(true)}},
		},
	}

	t.Run("merges with caller meta without mutating extraParams", func(t *testing.T) {
		extraMeta := &waBinary.Node{
			Tag:   "meta",
			Attrs: waBinary.Attrs{"deprecated_lid_session": true},
		}
		content := cli.getMessageContent(waBinary.Node{Tag: "participants"}, msg, waBinary.Attrs{"type": "media"}, false, nodeExtraParams{metaNode: extraMeta})
		node := waBinary.Node{Tag: "message", Content: content}
		metas := node.GetChildrenByTag("meta")
		if len(metas) != 1 {
			t.Fatalf("meta count = %d, want 1", len(metas))
		}
		if metas[0].Attrs["view_once"] != "true" || metas[0].Attrs["deprecated_lid_session"] != true {
			t.Fatalf("merged meta attrs = %#v", metas[0].Attrs)
		}
		if _, mutated := extraMeta.Attrs["view_once"]; mutated {
			t.Fatal("getMessageContent mutated caller extraParams.metaNode")
		}
	})

	t.Run("self-device retry preserves meta view_once and mediatype", func(t *testing.T) {
		sent.nodes = nil
		msgID := types.MessageID("3EB0VIEWONCE1")
		if err := cli.addRecentMessage(ctx, peerLID, msgID, msg, nil); err != nil {
			t.Fatal(err)
		}
		receipt := &events.Receipt{
			MessageSource: types.MessageSource{
				Chat:     peerLID,
				Sender:   ownPrimary,
				IsFromMe: true,
			},
			MessageIDs: []types.MessageID{msgID},
			Type:       types.ReceiptTypeRetry,
		}
		retryNode := &waBinary.Node{
			Tag:   "receipt",
			Attrs: waBinary.Attrs{"from": ownPrimary, "recipient": peerLID, "id": string(msgID), "type": "retry"},
			Content: []waBinary.Node{{
				Tag:   "retry",
				Attrs: waBinary.Attrs{"id": string(msgID), "t": "1700000000", "count": "1", "v": "1"},
			}},
		}
		if err := cli.handleRetryReceipt(ctx, receipt, retryNode); err != nil {
			t.Fatal(err)
		}
		if len(sent.nodes) != 1 {
			t.Fatalf("sent nodes = %d, want 1", len(sent.nodes))
		}
		stanza := sent.nodes[0]
		if got := stanza.AttrGetter().OptionalString("type"); got != "media" {
			t.Fatalf("retry type = %q, want media", got)
		}
		enc := stanza.GetChildByTag("enc")
		if got := enc.AttrGetter().OptionalString("mediatype"); got != "image" {
			t.Fatalf("retry mediatype = %q, want image", got)
		}
		metas := stanza.GetChildrenByTag("meta")
		if len(metas) != 1 || metas[0].AttrGetter().OptionalString("view_once") != "true" {
			t.Fatalf("retry meta nodes = %#v, want single meta view_once=\"true\"", metas)
		}
	})
}
