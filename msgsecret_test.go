// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	"github.com/polymorfa/hypermeow/util/gcmutil"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type memMsgSecretStore struct {
	store.NoopStore
	secret     []byte
	origSender types.JID
}

func (m *memMsgSecretStore) GetMessageSecret(_ context.Context, _, _ types.JID, _ types.MessageID) ([]byte, types.JID, error) {
	return m.secret, m.origSender, nil
}

func TestDecryptSecretEncryptedMessageUsesAlternateSender(t *testing.T) {
	ctx := context.Background()
	peerPN := types.NewJID("15550002222", types.DefaultUserServer)
	peerLID := types.NewJID("200000000002", types.HiddenUserServer)
	msgSecret := bytes.Repeat([]byte{0x42}, 32)
	iv := bytes.Repeat([]byte{0x11}, 12)
	editedProto := &waE2E.Message{Conversation: proto.String("edited text")}
	editedBytes, err := proto.Marshal(editedProto)
	if err != nil {
		t.Fatal(err)
	}

	makeEditEvent := func(encOrigSender, encModSender, storedOrigSender, evtSender, evtSenderAlt types.JID) (*Client, *events.Message) {
		key, aad := generateMsgSecretKey(EncSecretMessageEdit, encModSender, "ORIG-1", encOrigSender, msgSecret)
		ciphertext, err := gcmutil.Encrypt(key, iv, editedBytes, aad)
		if err != nil {
			t.Fatal(err)
		}
		dev := &store.Device{
			MsgSecrets: &memMsgSecretStore{secret: msgSecret, origSender: storedOrigSender},
			LIDs:       &lidStub{pn: peerPN, lid: peerLID},
		}
		cli := &Client{Store: dev, Log: waLog.Noop}
		evt := &events.Message{
			Info: types.MessageInfo{
				MessageSource: types.MessageSource{
					Chat:      peerPN,
					Sender:    evtSender,
					SenderAlt: evtSenderAlt,
				},
				ID: "EDIT-1",
			},
			Message: &waE2E.Message{
				SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
					TargetMessageKey: &waCommon.MessageKey{
						RemoteJID: proto.String(peerPN.String()),
						FromMe:    proto.Bool(false),
						ID:        proto.String("ORIG-1"),
					},
					EncPayload:    ciphertext,
					EncIV:         iv,
					SecretEncType: waE2E.SecretEncryptedMessage_MESSAGE_EDIT.Enum(),
				},
			},
		}
		return cli, evt
	}

	t.Run("encrypted with LID while event arrives from PN with SenderAlt LID", func(t *testing.T) {
		cli, evt := makeEditEvent(peerLID, peerLID, peerLID, peerPN, peerLID)
		got, err := cli.DecryptSecretEncryptedMessage(ctx, evt)
		if err != nil {
			t.Fatalf("DecryptSecretEncryptedMessage error = %v", err)
		}
		if got.GetConversation() != "edited text" {
			t.Fatalf("decrypted text = %q, want %q", got.GetConversation(), "edited text")
		}
	})

	t.Run("asymmetric orig PN and mod SenderAlt LID", func(t *testing.T) {
		cli, evt := makeEditEvent(peerPN, peerLID, peerPN, peerPN, peerLID)
		got, err := cli.DecryptSecretEncryptedMessage(ctx, evt)
		if err != nil {
			t.Fatalf("DecryptSecretEncryptedMessage error = %v", err)
		}
		if got.GetConversation() != "edited text" {
			t.Fatalf("decrypted text = %q, want %q", got.GetConversation(), "edited text")
		}
	})

	t.Run("encrypted with LID while event omits SenderAlt but LID store has mapping", func(t *testing.T) {
		cli, evt := makeEditEvent(peerLID, peerLID, peerPN, peerPN, types.EmptyJID)
		got, err := cli.DecryptSecretEncryptedMessage(ctx, evt)
		if err != nil {
			t.Fatalf("DecryptSecretEncryptedMessage error = %v", err)
		}
		if got.GetConversation() != "edited text" {
			t.Fatalf("decrypted text = %q, want %q", got.GetConversation(), "edited text")
		}
	})

	t.Run("wrong key still returns authentication failure", func(t *testing.T) {
		cli, evt := makeEditEvent(types.NewJID("999", types.HiddenUserServer), peerLID, peerPN, peerPN, peerLID)
		_, err := cli.DecryptSecretEncryptedMessage(ctx, evt)
		if err == nil || !strings.Contains(err.Error(), "message authentication failed") {
			t.Fatalf("err = %v, want message authentication failed", err)
		}
	})
}
