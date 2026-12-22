// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"testing"
	"time"

	"github.com/polymorfa/libsignal-protocol-go/protocol"
	"github.com/polymorfa/libsignal-protocol-go/session"
	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type statusTestSenderKeys struct {
	store.SenderKeyStore
	keys map[string][]byte
}

func (s *statusTestSenderKeys) PutSenderKey(_ context.Context, group, user string, key []byte) error {
	if s.keys == nil {
		s.keys = make(map[string][]byte)
	}
	s.keys[group+" "+user] = append([]byte(nil), key...)
	return nil
}

func (s *statusTestSenderKeys) GetSenderKey(_ context.Context, group, user string) ([]byte, error) {
	return s.keys[group+" "+user], nil
}

func decryptTestEncNode(t *testing.T, receiver *store.Device, sender types.JID, enc waBinary.Node) *waE2E.Message {
	t.Helper()
	ciphertext, ok := enc.Content.([]byte)
	if !ok {
		t.Fatalf("enc content = %T, want []byte", enc.Content)
	}
	builder := session.NewBuilderFromSignal(receiver, sender.SignalAddress(), pbSerializer)
	cipher := session.NewCipher(builder, sender.SignalAddress())
	var (
		padded []byte
		err    error
	)
	switch encType := enc.AttrGetter().String("type"); encType {
	case "pkmsg":
		msg, parseErr := protocol.NewPreKeySignalMessageFromBytes(ciphertext, pbSerializer.PreKeySignalMessage, pbSerializer.SignalMessage)
		if parseErr != nil {
			t.Fatalf("parse pkmsg: %v", parseErr)
		}
		padded, err = cipher.DecryptMessage(context.Background(), msg)
	case "msg":
		msg, parseErr := protocol.NewSignalMessageFromBytes(ciphertext, pbSerializer.SignalMessage)
		if parseErr != nil {
			t.Fatalf("parse msg: %v", parseErr)
		}
		padded, err = cipher.Decrypt(context.Background(), msg)
	default:
		t.Fatalf("unexpected enc type %q", encType)
	}
	if err != nil {
		t.Fatalf("decrypt enc: %v", err)
	}
	unpadded, err := unpadMessage(padded, 2)
	if err != nil {
		t.Fatalf("unpad: %v", err)
	}
	var out waE2E.Message
	if err := proto.Unmarshal(unpadded, &out); err != nil {
		t.Fatalf("unmarshal decrypted message: %v", err)
	}
	return &out
}

func setupStatusReactionClient(t *testing.T, lids store.LIDStore) (
	cli *Client,
	ownLID types.JID,
	ownOtherDev *store.Device,
	ownOtherJID types.JID,
	posterLID types.JID,
	posterDev *store.Device,
	sent *sentNodes,
) {
	t.Helper()
	ctx := context.Background()
	ownPN := types.JID{User: "15550000100", Device: 1, Server: types.DefaultUserServer}
	ownLID = types.JID{User: "100000000100", Device: 1, Server: types.HiddenUserServer}
	ownOtherJID = types.JID{User: "100000000100", Device: 0, Server: types.HiddenUserServer}
	posterLID = types.JID{User: "200000000200", Device: 0, Server: types.HiddenUserServer}
	posterHosted := types.JID{User: "200000000200", Device: HostedDeviceID, Server: types.HostedLIDServer}
	bystanderLID := types.JID{User: "300000000300", Device: 0, Server: types.HiddenUserServer}

	companion, _ := newSignalTestDevice(ownPN, lids)
	companion.LID = ownLID
	companion.SenderKeys = &statusTestSenderKeys{}
	cli = NewClient(companion, waLog.Noop)
	sent = &sentNodes{}
	cli.testSendHook = func(payload []byte) error {
		if err := sent.hook(payload); err != nil {
			return err
		}
		node := sent.nodes[len(sent.nodes)-1]
		if node.Tag == "message" {
			id := node.AttrGetter().String("id")
			cli.receiveResponse(ctx, &waBinary.Node{
				Tag:   "ack",
				Attrs: waBinary.Attrs{"id": id, "class": "message", "t": "1700000000"},
			})
		}
		return nil
	}

	ownOtherDev, _ = newSignalTestDevice(ownOtherJID, &lidStub{})
	posterDev, _ = newSignalTestDevice(posterLID, &lidStub{})
	bystanderDev, _ := newSignalTestDevice(bystanderLID, &lidStub{})
	for _, pair := range []struct {
		jid types.JID
		dev *store.Device
	}{
		{ownOtherJID, ownOtherDev},
		{posterLID, posterDev},
		{bystanderLID, bystanderDev},
	} {
		builder := session.NewBuilderFromSignal(companion, pair.jid.SignalAddress(), pbSerializer)
		if err := builder.ProcessBundle(ctx, signalTestBundle(t, pair.dev, uint32(pair.jid.Device))); err != nil {
			t.Fatal(err)
		}
	}

	ensureMap(&cli.userDevicesCache)[ownLID.ToNonAD()] = deviceCache{devices: []types.JID{ownOtherJID, ownLID}}
	ensureMap(&cli.userDevicesCache)[posterLID] = deviceCache{devices: []types.JID{posterLID, posterHosted}}
	ensureMap(&cli.userDevicesCache)[bystanderLID] = deviceCache{devices: []types.JID{bystanderLID}}
	return
}

func TestSendStatusReactionPairwiseFanout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	posterPN := types.NewJID("15559990200", types.DefaultUserServer)
	posterLIDExpected := types.NewJID("200000000200", types.HiddenUserServer)

	cli, ownLID, ownOtherDev, ownOtherJID, posterLID, posterDev, sent := setupStatusReactionClient(t, &lidStub{
		pn:  posterPN,
		lid: posterLIDExpected,
	})

	t.Run("react to poster status fans out pairwise only to poster and own devices", func(t *testing.T) {
		sent.nodes = nil
		reaction := cli.BuildReaction(types.StatusBroadcastJID, posterPN, "STATUS_ID_1", "❤️")
		_, err := cli.SendMessage(ctx, types.StatusBroadcastJID, reaction, SendRequestExtra{ID: "3EB0STATREACT1"})
		if err != nil {
			t.Fatalf("SendMessage failed: %v", err)
		}
		if len(sent.nodes) != 1 {
			t.Fatalf("sent nodes = %d, want 1 (no privacy IQ or broadcast)", len(sent.nodes))
		}
		stanza := sent.nodes[0]
		if stanza.Tag != "message" {
			t.Fatalf("tag = %q, want message", stanza.Tag)
		}
		ag := stanza.AttrGetter()
		if ag.JID("to") != types.StatusBroadcastJID || ag.String("type") != "reaction" {
			t.Fatalf("unexpected stanza attrs: %#v", stanza.Attrs)
		}
		if ag.OptionalString("phash") != "" {
			t.Fatalf("unexpected phash on pairwise status reaction: %q", ag.OptionalString("phash"))
		}

		// Must include empty <enc v="2" type="skmsg"/> without decrypt-fail
		topEncs := stanza.GetChildrenByTag("enc")
		if len(topEncs) != 1 {
			t.Fatalf("top enc count = %d, want 1", len(topEncs))
		}
		if topEncs[0].AttrGetter().String("type") != "skmsg" || topEncs[0].AttrGetter().String("v") != "2" {
			t.Fatalf("unexpected top enc attrs: %#v", topEncs[0].Attrs)
		}
		if topEncs[0].Content != nil {
			t.Fatalf("expected empty skmsg enc content, got %#v", topEncs[0].Content)
		}
		if topEncs[0].AttrGetter().OptionalString("decrypt-fail") != "" {
			t.Fatalf("empty skmsg should not carry decrypt-fail, got %q", topEncs[0].AttrGetter().OptionalString("decrypt-fail"))
		}

		// Must include single <meta content_type="add_on"/>
		metas := stanza.GetChildrenByTag("meta")
		if len(metas) != 1 || metas[0].AttrGetter().OptionalString("content_type") != "add_on" {
			t.Fatalf("meta nodes = %#v, want single meta content_type=\"add_on\"", metas)
		}

		// Must fan out only to posterLID and ownOtherJID (no bystander, no hosted 99, no own current device)
		participantsNode := stanza.GetChildByTag("participants")
		participants := participantsNode.GetChildren()
		if len(participants) != 2 {
			t.Fatalf("participant count = %d, want 2: %#v", len(participants), participants)
		}
		gotByJID := make(map[types.JID]waBinary.Node, len(participants))
		for _, toNode := range participants {
			gotByJID[toNode.AttrGetter().JID("jid")] = toNode.GetChildByTag("enc")
		}
		posterEnc, ok := gotByJID[posterLID]
		if !ok {
			t.Fatalf("missing poster device %s in %v", posterLID, gotByJID)
		}
		ownEnc, ok := gotByJID[ownOtherJID]
		if !ok {
			t.Fatalf("missing own other device %s in %v", ownOtherJID, gotByJID)
		}
		if posterEnc.AttrGetter().OptionalString("decrypt-fail") != string(events.DecryptFailHide) {
			t.Fatalf("poster enc decrypt-fail = %q, want hide", posterEnc.AttrGetter().OptionalString("decrypt-fail"))
		}
		if ownEnc.AttrGetter().OptionalString("decrypt-fail") != string(events.DecryptFailHide) {
			t.Fatalf("own enc decrypt-fail = %q, want hide", ownEnc.AttrGetter().OptionalString("decrypt-fail"))
		}

		// Poster receives raw ReactionMessage (no SKDM, no DSM)
		posterMsg := decryptTestEncNode(t, posterDev, ownLID, posterEnc)
		if posterMsg.SenderKeyDistributionMessage != nil || posterMsg.DeviceSentMessage != nil {
			t.Fatalf("poster received unexpected wrapper/SKDM: %+v", posterMsg)
		}
		if posterMsg.GetReactionMessage().GetText() != "❤️" || posterMsg.GetReactionMessage().GetKey().GetID() != "STATUS_ID_1" {
			t.Fatalf("poster received wrong reaction: %+v", posterMsg)
		}

		// Own other device receives DeviceSentMessage wrapping ReactionMessage
		ownMsg := decryptTestEncNode(t, ownOtherDev, ownLID, ownEnc)
		if ownMsg.SenderKeyDistributionMessage != nil {
			t.Fatalf("own device received unexpected SKDM: %+v", ownMsg)
		}
		dsm := ownMsg.GetDeviceSentMessage()
		if dsm == nil || dsm.GetDestinationJID() != types.StatusBroadcastJID.String() {
			t.Fatalf("own device did not receive status DeviceSentMessage: %+v", ownMsg)
		}
		if dsm.GetMessage().GetReactionMessage().GetText() != "❤️" {
			t.Fatalf("own device DSM reaction text = %q, want ❤️", dsm.GetMessage().GetReactionMessage().GetText())
		}

		// No sender key should have been created for status@broadcast
		skStore := cli.Store.SenderKeys.(*statusTestSenderKeys)
		if len(skStore.keys) != 0 {
			t.Fatalf("status reaction created sender key: %v", skStore.keys)
		}
	})

	t.Run("remove status reaction sets edit=7 and still sends pairwise", func(t *testing.T) {
		sent.nodes = nil
		unreact := cli.BuildReaction(types.StatusBroadcastJID, posterLID, "STATUS_ID_1", "")
		_, err := cli.SendMessage(ctx, types.StatusBroadcastJID, unreact, SendRequestExtra{ID: "3EB0STATUNREACT"})
		if err != nil {
			t.Fatalf("SendMessage failed: %v", err)
		}
		stanza := sent.nodes[0]
		if stanza.AttrGetter().OptionalString("edit") != string(types.EditAttributeSenderRevoke) {
			t.Fatalf("edit attr = %q, want %q", stanza.AttrGetter().OptionalString("edit"), types.EditAttributeSenderRevoke)
		}
		participantsNode := stanza.GetChildByTag("participants")
		if len(participantsNode.GetChildren()) != 2 {
			t.Fatalf("participants = %d, want 2", len(participantsNode.GetChildren()))
		}
	})

	t.Run("react to own status fans out only to own other devices", func(t *testing.T) {
		sent.nodes = nil
		selfReact := cli.BuildReaction(types.StatusBroadcastJID, types.EmptyJID, "OWN_STATUS_1", "🔥")
		_, err := cli.SendMessage(ctx, types.StatusBroadcastJID, selfReact, SendRequestExtra{ID: "3EB0STATSELF"})
		if err != nil {
			t.Fatalf("SendMessage failed: %v", err)
		}
		participantsNode := sent.nodes[0].GetChildByTag("participants")
		participants := participantsNode.GetChildren()
		if len(participants) != 1 || participants[0].AttrGetter().JID("jid") != ownOtherJID {
			t.Fatalf("self status reaction participants = %#v, want only %s", participants, ownOtherJID)
		}
	})

	t.Run("enc reaction to status fans out pairwise using TargetMessageKey", func(t *testing.T) {
		sent.nodes = nil
		encReact := &waE2E.Message{
			EncReactionMessage: &waE2E.EncReactionMessage{
				TargetMessageKey: &waCommon.MessageKey{
					RemoteJID:   proto.String(types.StatusBroadcastJID.String()),
					FromMe:      proto.Bool(false),
					ID:          proto.String("STATUS_ID_2"),
					Participant: proto.String(posterLID.String()),
				},
				EncPayload: []byte("payload"),
				EncIV:      []byte("iv"),
			},
		}
		_, err := cli.SendMessage(ctx, types.StatusBroadcastJID, encReact, SendRequestExtra{ID: "3EB0STATENCREACT"})
		if err != nil {
			t.Fatalf("SendMessage failed: %v", err)
		}
		participantsNode := sent.nodes[0].GetChildByTag("participants")
		participants := participantsNode.GetChildren()
		if len(participants) != 2 {
			t.Fatalf("participants = %d, want 2", len(participants))
		}
	})

	t.Run("missing or invalid participant is rejected without broadcasting", func(t *testing.T) {
		badMessages := map[string]*waE2E.Message{
			"nil key": {ReactionMessage: &waE2E.ReactionMessage{Text: proto.String("👍")}},
			"non-self missing participant": {ReactionMessage: &waE2E.ReactionMessage{
				Key:  &waCommon.MessageKey{RemoteJID: proto.String(types.StatusBroadcastJID.String()), FromMe: proto.Bool(false), ID: proto.String("S1")},
				Text: proto.String("👍"),
			}},
			"non-user participant": {ReactionMessage: &waE2E.ReactionMessage{
				Key: &waCommon.MessageKey{
					RemoteJID:   proto.String(types.StatusBroadcastJID.String()),
					FromMe:      proto.Bool(false),
					ID:          proto.String("S2"),
					Participant: proto.String("120363000000001@g.us"),
				},
				Text: proto.String("👍"),
			}},
		}
		for name, msg := range badMessages {
			t.Run(name, func(t *testing.T) {
				sent.nodes = nil
				if _, err := cli.SendMessage(ctx, types.StatusBroadcastJID, msg, SendRequestExtra{ID: "3EB0STATBAD"}); err == nil {
					t.Fatal("expected error for malformed status reaction key")
				}
				if len(sent.nodes) != 0 {
					t.Fatalf("sent %d nodes on error, want 0", len(sent.nodes))
				}
			})
		}
	})
}

func TestStatusReactionRetrySkipsSKDMAndWrapsDSMForSelf(t *testing.T) {
	ctx := context.Background()
	cli, ownLID, ownOtherDev, ownOtherJID, posterLID, posterDev, sent := setupStatusReactionClient(t, &lidStub{})

	msgID := types.MessageID("3EB0STATRETRY1")
	reaction := cli.BuildReaction(types.StatusBroadcastJID, posterLID, "STATUS_ID_RETRY", "😂")
	if err := cli.addRecentMessage(ctx, types.StatusBroadcastJID, msgID, reaction, nil); err != nil {
		t.Fatal(err)
	}

	t.Run("poster retry has no SKDM and includes content_type add_on", func(t *testing.T) {
		sent.nodes = nil
		receipt := &events.Receipt{
			MessageSource: types.MessageSource{
				Chat:    types.StatusBroadcastJID,
				Sender:  posterLID,
				IsGroup: true,
			},
			MessageIDs: []types.MessageID{msgID},
			Type:       types.ReceiptTypeRetry,
		}
		retryNode := &waBinary.Node{
			Tag:   "receipt",
			Attrs: waBinary.Attrs{"from": types.StatusBroadcastJID, "participant": posterLID, "id": string(msgID), "type": "retry"},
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
		if stanza.AttrGetter().String("type") != "reaction" {
			t.Fatalf("retry type = %q, want reaction", stanza.AttrGetter().String("type"))
		}
		enc := stanza.GetChildByTag("enc")
		metas := stanza.GetChildrenByTag("meta")
		if len(metas) != 1 || metas[0].AttrGetter().OptionalString("content_type") != "add_on" {
			t.Fatalf("retry meta = %#v, want content_type=\"add_on\"", metas)
		}
		got := decryptTestEncNode(t, posterDev, ownLID, enc)
		if got.SenderKeyDistributionMessage != nil || got.DeviceSentMessage != nil {
			t.Fatalf("poster retry had unexpected SKDM/DSM: %+v", got)
		}
		if got.GetReactionMessage().GetText() != "😂" {
			t.Fatalf("poster retry reaction = %+v", got)
		}
	})

	t.Run("own device retry wraps DeviceSentMessage with no SKDM", func(t *testing.T) {
		sent.nodes = nil
		receipt := &events.Receipt{
			MessageSource: types.MessageSource{
				Chat:     types.StatusBroadcastJID,
				Sender:   ownOtherJID,
				IsGroup:  true,
				IsFromMe: true,
			},
			MessageIDs: []types.MessageID{msgID},
			Type:       types.ReceiptTypeRetry,
		}
		retryNode := &waBinary.Node{
			Tag:   "receipt",
			Attrs: waBinary.Attrs{"from": types.StatusBroadcastJID, "participant": ownOtherJID, "id": string(msgID), "type": "retry"},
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
		if stanza.AttrGetter().String("type") != "reaction" {
			t.Fatalf("self retry type = %q, want reaction", stanza.AttrGetter().String("type"))
		}
		enc := stanza.GetChildByTag("enc")
		metas := stanza.GetChildrenByTag("meta")
		if len(metas) != 1 || metas[0].AttrGetter().OptionalString("content_type") != "add_on" {
			t.Fatalf("self retry meta = %#v, want content_type=\"add_on\"", metas)
		}
		got := decryptTestEncNode(t, ownOtherDev, ownLID, enc)
		if got.SenderKeyDistributionMessage != nil {
			t.Fatalf("self retry had unexpected SKDM: %+v", got)
		}
		dsm := got.GetDeviceSentMessage()
		if dsm == nil || dsm.GetDestinationJID() != types.StatusBroadcastJID.String() || dsm.GetMessage().GetReactionMessage().GetText() != "😂" {
			t.Fatalf("self retry did not wrap reaction in status DSM: %+v", got)
		}
	})
}
