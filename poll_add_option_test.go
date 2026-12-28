// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	"github.com/polymorfa/hypermeow/util/gcmutil"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type testPollSecretStore struct {
	store.NoopStore
	secret     []byte
	origSender types.JID
}

func (s *testPollSecretStore) GetMessageSecret(context.Context, types.JID, types.JID, types.MessageID) ([]byte, types.JID, error) {
	return s.secret, s.origSender, nil
}

func TestDecryptSecretEncryptedPollAddOptionUsesPollAddOptionUseCase(t *testing.T) {
	chat := types.NewJID("120363000000000001", types.GroupServer)
	pollCreator := types.NewJID("1001", types.HiddenUserServer)
	contributor := types.NewJID("2002", types.HiddenUserServer)
	pollID := types.MessageID("POLL-1")
	secret := bytes.Repeat([]byte{0x5A}, 32)
	iv := bytes.Repeat([]byte{0x07}, 12)

	pollKey := &waCommon.MessageKey{
		RemoteJID:   proto.String(chat.String()),
		FromMe:      proto.Bool(false),
		ID:          proto.String(pollID),
		Participant: proto.String(pollCreator.String()),
	}
	inner := &waE2E.Message{
		PollAddOptionMessage: &waE2E.PollAddOptionMessage{
			PollCreationMessageKey: pollKey,
			AddOption:              &waE2E.PollCreationMessage_Option{OptionName: proto.String("Friday")},
		},
	}
	plaintext, err := proto.Marshal(inner)
	if err != nil {
		t.Fatal(err)
	}
	// Encrypt exactly as WAWebAddonEncryption.js:201-205 + WAUseCaseSecret.js:15 do:
	// HKDF info = stanzaId + parentMsgOriginalSender + modificationSender + "Poll Add Option", no AAD.
	key, aad := generateMsgSecretKey(EncSecretPollAddOption, contributor, pollID, pollCreator, secret)
	if len(aad) != 0 {
		t.Fatalf("expected empty AAD for Poll Add Option, got %x", aad)
	}
	ciphertext, err := gcmutil.Encrypt(key, iv, plaintext, nil)
	if err != nil {
		t.Fatal(err)
	}

	outer := &waE2E.Message{
		SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
			TargetMessageKey: pollKey,
			EncPayload:       ciphertext,
			EncIV:            iv,
			SecretEncType:    waE2E.SecretEncryptedMessage_POLL_ADD_OPTION.Enum(),
		},
		MessageContextInfo: &waE2E.MessageContextInfo{
			MessageAssociation: &waE2E.MessageAssociation{
				AssociationType:  waE2E.MessageAssociation_POLL_ADD_OPTION.Enum(),
				ParentMessageKey: pollKey,
			},
		},
	}

	cli := NewClient(&store.Device{MsgSecrets: &testPollSecretStore{secret: secret, origSender: pollCreator}}, waLog.Noop)
	evt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: chat, Sender: contributor, IsGroup: true},
			ID:            "ADDOPT-1",
		},
		Message:    outer,
		RawMessage: outer,
	}

	decrypted, err := cli.DecryptSecretEncryptedMessage(context.Background(), evt)
	if err != nil {
		t.Fatalf("DecryptSecretEncryptedMessage failed: %v", err)
	}
	if got := decrypted.GetPollAddOptionMessage().GetAddOption().GetOptionName(); got != "Friday" {
		t.Fatalf("optionName = %q, want Friday", got)
	}

	// Verify stanza type and NO <meta polltype=...> on send.
	if got := getTypeFromMessage(outer); got != "poll" {
		t.Errorf("getTypeFromMessage(POLL_ADD_OPTION) = %q, want poll", got)
	}
	content := cli.getMessageContent(waBinary.Node{Tag: "participants"}, outer, waBinary.Attrs{"type": "poll"}, false, nodeExtraParams{})
	for _, n := range content {
		if n.Tag == "meta" {
			t.Errorf("POLL_ADD_OPTION must not emit <meta polltype=...>, got %v", n)
		}
	}
}

func TestBuildAndDecryptPollAddOptionRoundTrip(t *testing.T) {
	chat := types.NewJID("120363000000000001", types.GroupServer)
	pollCreator := types.NewJID("1001", types.HiddenUserServer)
	ownLID := types.NewJID("2002", types.HiddenUserServer)
	ownPN := types.NewJID("15550002002", types.DefaultUserServer)
	pollID := types.MessageID("POLL-2")
	secret := bytes.Repeat([]byte{0x7C}, 32)

	dev := &store.Device{
		ID:         &ownPN,
		LID:        ownLID,
		MsgSecrets: &testPollSecretStore{secret: secret, origSender: pollCreator},
	}
	cli := NewClient(dev, waLog.Noop)

	pollInfo := &types.MessageInfo{
		MessageSource: types.MessageSource{Chat: chat, Sender: pollCreator, IsGroup: true},
		ID:            pollID,
	}

	built, err := cli.BuildPollAddOption(context.Background(), pollInfo, "Saturday")
	if err != nil {
		t.Fatalf("BuildPollAddOption: %v", err)
	}
	sec := built.GetSecretEncryptedMessage()
	if sec == nil || sec.GetSecretEncType() != waE2E.SecretEncryptedMessage_POLL_ADD_OPTION {
		t.Fatalf("unexpected secretEncryptedMessage: %+v", sec)
	}
	assoc := built.GetMessageContextInfo().GetMessageAssociation()
	if assoc.GetAssociationType() != waE2E.MessageAssociation_POLL_ADD_OPTION || assoc.GetParentMessageKey().GetID() != pollID {
		t.Fatalf("unexpected messageAssociation: %+v", assoc)
	}

	evt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: chat, Sender: ownLID, IsGroup: true, IsFromMe: true},
			ID:            "ADDOPT-2",
		},
		Message:    built,
		RawMessage: built,
	}
	decrypted, err := cli.DecryptPollAddOption(context.Background(), evt)
	if err != nil {
		t.Fatalf("DecryptPollAddOption: %v", err)
	}
	if decrypted.GetAddOption().GetOptionName() != "Saturday" {
		t.Fatalf("optionName = %q, want Saturday", decrypted.GetAddOption().GetOptionName())
	}
	if decrypted.GetPollCreationMessageKey().GetID() != pollID {
		t.Fatalf("pollCreationMessageKey.ID = %q, want %q", decrypted.GetPollCreationMessageKey().GetID(), pollID)
	}

	// Outgoing validation.
	if _, err := cli.BuildPollAddOption(context.Background(), pollInfo, ""); err == nil {
		t.Fatal("expected error for empty option name")
	}
	if _, err := cli.BuildPollAddOption(context.Background(), pollInfo, strings.Repeat("a", maxPollAddOptionOutgoingLength+1)); err == nil {
		t.Fatal("expected error for over-length option name")
	}
}

func TestDecryptPollAddOptionMalformedInputs(t *testing.T) {
	chat := types.NewJID("120363000000000001", types.GroupServer)
	pollCreator := types.NewJID("1001", types.HiddenUserServer)
	contributor := types.NewJID("2002", types.HiddenUserServer)
	secret := bytes.Repeat([]byte{0x33}, 32)
	cli := NewClient(&store.Device{MsgSecrets: &testPollSecretStore{secret: secret, origSender: pollCreator}}, waLog.Noop)

	if _, err := cli.DecryptPollAddOption(context.Background(), &events.Message{
		Message: &waE2E.Message{Conversation: proto.String("nope")},
	}); !errors.Is(err, ErrNotPollAddOptionMessage) {
		t.Fatalf("non-poll err = %v, want ErrNotPollAddOptionMessage", err)
	}

	// Wrong IV length.
	badIV := &waE2E.Message{
		SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
			TargetMessageKey: &waCommon.MessageKey{ID: proto.String("P1"), RemoteJID: proto.String(chat.String()), Participant: proto.String(pollCreator.String())},
			EncIV:            []byte{1, 2, 3},
			EncPayload:       []byte{1, 2, 3},
			SecretEncType:    waE2E.SecretEncryptedMessage_POLL_ADD_OPTION.Enum(),
		},
	}
	if _, err := cli.DecryptPollAddOption(context.Background(), &events.Message{Message: badIV}); err == nil {
		t.Fatal("expected error for invalid IV length")
	}

	// Mismatched inner pollCreationMessageKey ID.
	pollKey := &waCommon.MessageKey{
		RemoteJID:   proto.String(chat.String()),
		FromMe:      proto.Bool(false),
		ID:          proto.String("POLL-TARGET"),
		Participant: proto.String(pollCreator.String()),
	}
	mismatchedInner := &waE2E.Message{
		PollAddOptionMessage: &waE2E.PollAddOptionMessage{
			PollCreationMessageKey: &waCommon.MessageKey{ID: proto.String("OTHER-POLL")},
			AddOption:              &waE2E.PollCreationMessage_Option{OptionName: proto.String("Sunday")},
		},
	}
	pt, _ := proto.Marshal(mismatchedInner)
	key, _ := generateMsgSecretKey(EncSecretPollAddOption, contributor, "POLL-TARGET", pollCreator, secret)
	iv := bytes.Repeat([]byte{0x01}, 12)
	ct, _ := gcmutil.Encrypt(key, iv, pt, nil)
	mismatchEvt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: chat, Sender: contributor, IsGroup: true},
			ID:            "ADDOPT-MISMATCH",
		},
		Message: &waE2E.Message{
			SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
				TargetMessageKey: pollKey,
				EncIV:            iv,
				EncPayload:       ct,
				SecretEncType:    waE2E.SecretEncryptedMessage_POLL_ADD_OPTION.Enum(),
			},
		},
	}
	if _, err := cli.DecryptPollAddOption(context.Background(), mismatchEvt); err == nil {
		t.Fatal("expected error for mismatched pollCreationMessageKey ID")
	}
}

func TestPollStanzaMetaByKind(t *testing.T) {
	cli := &Client{}
	tests := []struct {
		name         string
		msg          *waE2E.Message
		wantType     string
		wantPollType string
	}{
		{
			name:         "poll creation",
			msg:          &waE2E.Message{PollCreationMessage: &waE2E.PollCreationMessage{Name: proto.String("q")}},
			wantType:     "poll",
			wantPollType: "creation",
		},
		{
			name:         "poll vote",
			msg:          &waE2E.Message{PollUpdateMessage: &waE2E.PollUpdateMessage{}},
			wantType:     "poll",
			wantPollType: "vote",
		},
		{
			name: "poll edit",
			msg: &waE2E.Message{SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
				SecretEncType: waE2E.SecretEncryptedMessage_POLL_EDIT.Enum(),
			}},
			wantType:     "poll",
			wantPollType: "edit",
		},
		{
			name: "poll add option",
			msg: &waE2E.Message{SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
				SecretEncType: waE2E.SecretEncryptedMessage_POLL_ADD_OPTION.Enum(),
			}},
			wantType:     "poll",
			wantPollType: "",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := getTypeFromMessage(tc.msg); got != tc.wantType {
				t.Errorf("getTypeFromMessage() = %q, want %q", got, tc.wantType)
			}
			nodes := cli.getMessageContent(waBinary.Node{Tag: "participants"}, tc.msg, waBinary.Attrs{"type": tc.wantType}, false, nodeExtraParams{})
			var gotPollType string
			for _, n := range nodes {
				if n.Tag == "meta" {
					gotPollType, _ = n.Attrs["polltype"].(string)
				}
			}
			if gotPollType != tc.wantPollType {
				t.Errorf("<meta polltype> = %q, want %q", gotPollType, tc.wantPollType)
			}
		})
	}
}
