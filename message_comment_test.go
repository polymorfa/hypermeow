// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"testing"

	"github.com/polymorfa/libsignal-protocol-go/session"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

type commentTestStore struct {
	store.NoopStore
	senderKey, secret []byte
	author            types.JID
}

func (s *commentTestStore) GetMessageSecret(_ context.Context, _, sender types.JID, id types.MessageID) ([]byte, types.JID, error) {
	if sender != s.author || id != "parent" {
		return nil, types.EmptyJID, nil
	}
	return s.secret, s.author, nil
}
func (s *commentTestStore) PutSenderKey(_ context.Context, _, _ string, key []byte) error {
	s.senderKey = key
	return nil
}
func (s *commentTestStore) GetSenderKey(context.Context, string, string) ([]byte, error) {
	return s.senderKey, nil
}

func TestSendCommentAndRetry(t *testing.T) {
	parent := messageFixture(nil).Info
	parent.Sender = parent.Sender.ToNonAD()
	own := types.NewJID("1", types.DefaultUserServer)
	device, _ := newSignalTestDevice(own, &lidStub{pn: parent.Sender, lid: parent.SenderAlt})
	device.LID = types.NewJID("5", types.HiddenUserServer)
	keys := &commentTestStore{author: parent.Sender}
	device.MsgSecrets, device.SenderKeys = keys, keys
	cli := NewClient(device, nil)
	ensureMap(&cli.groupCache)[parent.Chat] = &groupMetaCache{CommunityAnnouncementGroup: true}
	if _, err := cli.SendComment(t.Context(), &parent, "reply"); !errors.Is(err, ErrOriginalMessageSecretNotFound) {
		t.Fatal(err)
	}
	keys.secret = []byte{1}
	if _, err := cli.SendComment(t.Context(), &parent, "reply"); err == nil {
		t.Fatal("accepted short parent secret")
	}
	keys.secret = make([]byte, 32)
	sent := &sentNodes{}
	cli.testSendHook = func(data []byte) error {
		if err := sent.hook(data); err != nil {
			return err
		}
		n := sent.nodes[len(sent.nodes)-1]
		if n.Tag != "message" {
			t.Fatalf("unexpected stanza: %s", n.Tag)
		}
		if len(sent.nodes) == 1 && !cli.receiveResponse(t.Context(), &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"id": n.Attrs["id"], "t": "123", "class": "message"}}) {
			t.Fatal("no waiter")
		}
		return nil
	}
	resp, err := cli.SendComment(t.Context(), &parent, "reply")
	if err != nil {
		t.Fatal(err)
	}
	msg := cli.getRecentMessage(parent.Chat, resp.ID).wa
	if len(msg.GetMessageContextInfo().GetMessageSecret()) != 32 || len(msg.GetEncCommentMessage().GetEncIV()) != 12 || msg.GetEncCommentMessage().GetTargetMessageKey().GetParticipant() != parent.Sender.String() {
		t.Fatal("invalid comment envelope")
	}
	decoded, err := cli.DecryptComment(t.Context(), &events.Message{Info: types.MessageInfo{MessageSource: types.MessageSource{Chat: parent.Chat, Sender: device.LID}}, Message: msg})
	if err != nil || decoded.GetExtendedTextMessage().GetText() != "reply" {
		t.Fatal(decoded, err)
	}
	peerID := parent.SenderAlt
	peer, _ := newSignalTestDevice(peerID, &lidStub{})
	builder := session.NewBuilderFromSignal(device, peerID.SignalAddress(), pbSerializer)
	if err = builder.ProcessBundle(t.Context(), signalTestBundle(t, peer, 0)); err != nil {
		t.Fatal(err)
	}
	receipt := &events.Receipt{MessageSource: types.MessageSource{Chat: parent.Chat, Sender: peerID, IsGroup: true}}
	retry := &waBinary.Node{Tag: "receipt", Attrs: waBinary.Attrs{"from": parent.Chat, "participant": peerID, "type": "retry"}, Content: []waBinary.Node{
		{Tag: "retry", Attrs: waBinary.Attrs{"id": resp.ID, "count": "1", "t": "123"}},
	}}
	if err = cli.handleRetryReceipt(t.Context(), receipt, retry); err != nil {
		t.Fatal(err)
	}
	if len(sent.nodes) != 2 {
		t.Fatal(sent.tags())
	}
	for _, node := range sent.nodes {
		meta, ok := node.GetOptionalChildByTag("meta")
		if !ok || len(meta.Attrs) != 2 || meta.Attrs["thread_msg_id"] != parent.ID || meta.Attrs["thread_msg_sender_jid"] != peerID || node.Attrs["type"] != "text" || node.Attrs["to"] != parent.Chat {
			t.Fatalf("unexpected comment stanza %v %v", node.Attrs, meta.Attrs)
		}
	}
}
