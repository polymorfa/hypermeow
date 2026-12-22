// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"maps"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waAICommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	"github.com/polymorfa/hypermeow/util/gcmutil"
)

type actionSecrets struct {
	store.NoopStore
	chat, sender types.JID
	id           string
	secret       []byte
}

func (s *actionSecrets) GetMessageSecret(_ context.Context, chat, sender types.JID, id string) ([]byte, types.JID, error) {
	if chat != s.chat || sender.ToNonAD() != s.sender.ToNonAD() || id != s.id {
		return nil, types.EmptyJID, nil
	}
	return s.secret, s.sender, nil
}

func TestPollVoteStanza(t *testing.T) {
	r := newInteractiveRelay(t, false, false)
	info := &types.MessageInfo{MessageSource: types.MessageSource{Chat: r.chat, Sender: r.chat}, ID: "original"}
	secrets := &actionSecrets{chat: r.chat, sender: r.chat, id: info.ID, secret: bytes.Repeat([]byte{9}, 32)}
	r.cli.Store.MsgSecrets = secrets
	vote, err := r.cli.BuildPollVote(t.Context(), info, []string{"Yes"})
	if err != nil {
		t.Fatal(err)
	}
	node := r.send(t, vote, SendRequestExtra{ID: "vote"})
	meta := node.GetChildByTag("meta")
	enc := node.GetChildByTag("participants", "to", "enc")
	wantEnc := waBinary.Attrs{"type": "msg", "v": "2", "decrypt-fail": "hide"}
	if node.Attrs["type"] != "poll" || len(node.GetChildren()) != 2 || !maps.Equal(meta.Attrs, waBinary.Attrs{"polltype": "vote"}) || !maps.Equal(enc.Attrs, wantEnc) {
		t.Fatalf("unexpected stanza: %v", node)
	}
	wire := r.decrypt(t, r.chat, enc)
	if !proto.Equal(wire, vote) {
		t.Fatal("message changed in transit")
	}
	evt := &events.Message{Info: types.MessageInfo{MessageSource: types.MessageSource{Chat: r.chat, Sender: r.cli.getOwnLID()}}, Message: wire}
	v, err := r.cli.DecryptPollVote(t.Context(), evt)
	hash := sha256.Sum256([]byte("Yes"))
	if err != nil || len(v.GetSelectedOptions()) != 1 || !bytes.Equal(v.SelectedOptions[0], hash[:]) || !proto.Equal(wire.PollUpdateMessage.PollCreationMessageKey, getKeyFromInfo(info)) || wire.PollUpdateMessage.GetSenderTimestampMS() == 0 {
		t.Fatalf("bad vote: %v %v", v, err)
	}
}

type groupKeyStore struct {
	store.NoopStore
	key []byte
}

func (s *groupKeyStore) PutSenderKey(_ context.Context, _, _ string, key []byte) error {
	s.key = key
	return nil
}

func (s *groupKeyStore) GetSenderKey(context.Context, string, string) ([]byte, error) {
	return s.key, nil
}

func TestGroupVoteAndKeep(t *testing.T) {
	r := newInteractiveRelay(t, false, false)
	peer := r.chat
	r.chat = types.NewJID("123456789", types.GroupServer)
	r.cli.Store.SenderKeys = &groupKeyStore{}
	r.cli.groupCache = map[types.JID]*groupMetaCache{r.chat: {AddressingMode: types.AddressingModeLID, Members: []types.JID{peer}}}
	info := &types.MessageInfo{MessageSource: types.MessageSource{Chat: r.chat, Sender: peer, IsGroup: true}, ID: "original"}
	r.cli.Store.MsgSecrets = &actionSecrets{chat: r.chat, sender: peer, id: info.ID, secret: make([]byte, 32)}
	vote, err := r.cli.BuildPollVote(t.Context(), info, nil)
	if err != nil {
		t.Fatal(err)
	}
	keep := BuildKeepInChat(r.chat, peer, info.ID, false, true)
	if keep.KeepInChatMessage.Key.GetParticipant() != peer.String() {
		t.Fatal("missing group participant")
	}
	for _, msg := range []*waE2E.Message{vote, keep} {
		node := r.send(t, msg, SendRequestExtra{})
		enc := node.GetChildByTag("enc")
		if !maps.Equal(enc.Attrs, waBinary.Attrs{"v": "2", "type": "skmsg", "decrypt-fail": "hide"}) || node.GetChildByTag("participants", "to", "enc").Attrs["decrypt-fail"] != "hide" {
			t.Fatalf("missing group decrypt-fail: %v", node)
		}
	}
}

func TestKeepAndUnkeep(t *testing.T) {
	r := newInteractiveRelay(t, false, false)
	for _, fromMe := range []bool{true, false} {
		for _, keep := range []bool{true, false} {
			before := time.Now().UnixMilli()
			msg := BuildKeepInChat(r.chat, r.chat, "original", fromMe, keep)
			k := msg.KeepInChatMessage
			want := waE2E.KeepType_KEEP_FOR_ALL
			if !keep {
				want = waE2E.KeepType_UNDO_KEEP_FOR_ALL
			}
			if k.GetKeepType() != want || k.Key.GetFromMe() != fromMe || k.Key.GetID() != "original" || k.Key.GetRemoteJID() != r.chat.String() || k.Key.Participant != nil || k.GetTimestampMS() < before || k.GetTimestampMS() > time.Now().UnixMilli() {
				t.Fatalf("wrong keep message: %v", k)
			}
			node := r.send(t, msg, SendRequestExtra{})
			edit, ok := node.Attrs["edit"]
			if ok != (fromMe && !keep) || (ok && edit != "7") || node.GetChildByTag("participants", "to", "enc").Attrs["decrypt-fail"] != "hide" {
				t.Fatalf("wrong keep metadata: %v", node)
			}
		}
	}
}

func TestInlineBotSidecarAndSecretReply(t *testing.T) {
	r := newInteractiveRelay(t, false, true)
	bot := types.NewMetaAIJID
	msg := &waE2E.Message{Conversation: new("Hello"), MessageContextInfo: &waE2E.MessageContextInfo{BotMetadata: &waAICommon.BotMetadata{PersonaID: new("custom")}}}
	node := r.send(t, msg, SendRequestExtra{ID: "invoke", InlineBotJID: bot})
	sidecar := node.GetChildByTag("bot", "to")
	if sidecar.Attrs["jid"] != bot || node.Attrs["type"] != "text" {
		t.Fatalf("missing bot sidecar: %v", node)
	}
	recipient := r.decrypt(t, r.chat, node.GetChildByTag("participants", "to", "enc"))
	invoke := r.decrypt(t, bot, sidecar.GetChildByTag("enc"))
	for _, wire := range []*waE2E.Message{recipient, invoke} {
		inner := wire.GetBotInvokeMessage().GetMessage()
		if inner.GetConversation() != "Hello" || inner.GetMessageContextInfo().GetBotMetadata().GetPersonaID() != "custom" || wire.GetMessageContextInfo().GetBotMetadata().GetPersonaID() != "custom" {
			t.Fatalf("lost conversation or persona: %v", inner)
		}
	}
	secret := recipient.MessageContextInfo.GetMessageSecret()
	botSecret := invoke.MessageContextInfo.GetBotMessageSecret()
	if len(secret) != 32 || !bytes.Equal(botSecret, applyBotMessageHKDF(secret)) || invoke.MessageContextInfo.MessageSecret != nil {
		t.Fatal("wrong bot secret scope")
	}
	if getTypeFromMessage(&waE2E.Message{BotInvokeMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{}}}}) != "media" {
		t.Fatal("bot media type lost")
	}
	r.cli.Store.MsgSecrets = &actionSecrets{chat: r.chat, sender: r.cli.getOwnLID(), id: "invoke", secret: secret}
	info := &types.MessageInfo{ID: "reply", MessageSource: types.MessageSource{Chat: r.chat, Sender: bot}, MsgMetaInfo: types.MsgMetaInfo{TargetID: "invoke"}}
	key, aad := generateMsgSecretKey("", bot, info.ID, r.cli.getOwnLID(), botSecret)
	plain, err := proto.Marshal(&waE2E.Message{Conversation: new("Reply")})
	if err != nil {
		t.Fatal(err)
	}
	iv := make([]byte, 12)
	ciphertext, err := gcmutil.Encrypt(key, iv, plain, aad)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := proto.Marshal(&waE2E.MessageSecretMessage{EncIV: iv, EncPayload: ciphertext})
	if err != nil {
		t.Fatal(err)
	}
	var got string
	var failed int
	r.cli.AddEventHandler(func(evt any) {
		switch e := evt.(type) {
		case *events.Message:
			got = e.Message.GetConversation()
		case *events.UndecryptableMessage:
			failed++
		}
	})
	for _, content := range []any{payload, []byte{}, nil} {
		r.cli.decryptMessages(t.Context(), info, &waBinary.Node{Tag: "message", Attrs: waBinary.Attrs{"from": bot, "id": info.ID}, Content: []waBinary.Node{{Tag: "enc", Attrs: waBinary.Attrs{"type": "msmsg", "v": "2"}, Content: content}}})
	}
	if got != "Reply" || failed != 2 {
		t.Fatalf("reply=%q failures=%d", got, failed)
	}
}
