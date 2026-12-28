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
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type memSenderKeyStore struct {
	keys map[string][]byte
}

func (m *memSenderKeyStore) PutSenderKey(_ context.Context, group, user string, key []byte) error {
	if m.keys == nil {
		m.keys = make(map[string][]byte)
	}
	m.keys[group+"\x00"+user] = append([]byte(nil), key...)
	return nil
}

func (m *memSenderKeyStore) GetSenderKey(_ context.Context, group, user string) ([]byte, error) {
	return m.keys[group+"\x00"+user], nil
}

func setupSendAttrTestClient(t *testing.T) (*Client, types.JID, types.JID, *sentNodes) {
	t.Helper()
	ownPN := types.JID{User: "15550000001", Device: 1, Server: types.DefaultUserServer}
	ownLID := types.JID{User: "100000000001", Device: 1, Server: types.HiddenUserServer}
	peerLID := types.JID{User: "200000000002", Device: 0, Server: types.HiddenUserServer}

	companion, _ := newSignalTestDevice(ownPN, &lidStub{})
	companion.LID = ownLID
	companion.SenderKeys = &memSenderKeyStore{}
	cli := NewClient(companion, waLog.Noop)
	sent := &sentNodes{}
	cli.testSendHook = sent.hook

	peerDevice, _ := newSignalTestDevice(peerLID, &lidStub{})
	builder := session.NewBuilderFromSignal(companion, peerLID.SignalAddress(), pbSerializer)
	if err := builder.ProcessBundle(context.Background(), signalTestBundle(t, peerDevice, uint32(peerLID.Device))); err != nil {
		t.Fatal(err)
	}
	ensureMap(&cli.userDevicesCache)[peerLID] = deviceCache{devices: []types.JID{peerLID}}
	ensureMap(&cli.userDevicesCache)[ownLID.ToNonAD()] = deviceCache{devices: []types.JID{ownLID}}
	ensureMap(&cli.userDevicesCache)[ownPN.ToNonAD()] = deviceCache{devices: []types.JID{ownPN}}

	return cli, ownLID, peerLID, sent
}

func TestShouldHideDecryptFailMatrix(t *testing.T) {
	hideCases := map[string]*waE2E.Message{
		"reaction":     {ReactionMessage: &waE2E.ReactionMessage{Text: proto.String("👍")}},
		"enc reaction": {EncReactionMessage: &waE2E.EncReactionMessage{}},
		"poll vote": {PollUpdateMessage: &waE2E.PollUpdateMessage{
			Vote: &waE2E.PollEncValue{EncPayload: []byte("vote")},
		}},
		"keep in chat": {KeepInChatMessage: &waE2E.KeepInChatMessage{}},
		"edited wrapper": {EditedMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
				Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
				EditedMessage: &waE2E.Message{Conversation: proto.String("edited")},
			}},
		}},
		"protocol edited message": {ProtocolMessage: &waE2E.ProtocolMessage{
			Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
			EditedMessage: &waE2E.Message{Conversation: proto.String("edited")},
		}},
		"pin in chat": {PinInChatMessage: &waE2E.PinInChatMessage{}},
		"bot invoke request welcome": {BotInvokeMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
				Type: waE2E.ProtocolMessage_REQUEST_WELCOME_MESSAGE.Enum(),
			}},
		}},
		"enc event response": {EncEventResponseMessage: &waE2E.EncEventResponseMessage{}},
		"secret enc event edit": {SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
			SecretEncType: waE2E.SecretEncryptedMessage_EVENT_EDIT.Enum(),
		}},
		"secret enc message edit": {SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
			SecretEncType: waE2E.SecretEncryptedMessage_MESSAGE_EDIT.Enum(),
		}},
		"secret enc poll add option": {SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
			SecretEncType: waE2E.SecretEncryptedMessage_POLL_ADD_OPTION.Enum(),
		}},
		"secret enc poll edit": {SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
			SecretEncType: waE2E.SecretEncryptedMessage_POLL_EDIT.Enum(),
		}},
		"message history notice": {MessageHistoryNotice: &waE2E.MessageHistoryNotice{}},
		"conditional reveal":     {ConditionalRevealMessage: &waE2E.ConditionalRevealMessage{}},
		"status notification":    {StatusNotificationMessage: &waE2E.StatusNotificationMessage{}},
		"protocol ephemeral sync response": {ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_EPHEMERAL_SYNC_RESPONSE.Enum(),
		}},
		"protocol request welcome": {ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_REQUEST_WELCOME_MESSAGE.Enum(),
		}},
		"protocol group member label change": {ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_GROUP_MEMBER_LABEL_CHANGE.Enum(),
		}},
		"protocol message unschedule": {ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_MESSAGE_UNSCHEDULE.Enum(),
		}},
		"protocol ai metadata operation": {ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_AI_METADATA_OPERATION.Enum(),
		}},
		"protocol group root key request": {ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_Type(42).Enum(),
		}},
		"protocol membership form key fingerprint verification": {ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_Type(43).Enum(),
		}},
		"protocol group root key share": {ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_Type(44).Enum(),
		}},
		"ephemeral wrapped reaction": {EphemeralMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{Text: proto.String("🔥")}},
		}},
		"dsm wrapped edited message": {DeviceSentMessage: &waE2E.DeviceSentMessage{
			DestinationJID: proto.String("200000000002@lid"),
			Message: &waE2E.Message{EditedMessage: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
					Type:          waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
					EditedMessage: &waE2E.Message{Conversation: proto.String("edited")},
				}},
			}},
		}},
		"dsm + ephemeral wrapped pin": {DeviceSentMessage: &waE2E.DeviceSentMessage{
			DestinationJID: proto.String("200000000002@lid"),
			Message: &waE2E.Message{EphemeralMessage: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{PinInChatMessage: &waE2E.PinInChatMessage{}},
			}},
		}},
		"skdm alongside reaction": {
			SenderKeyDistributionMessage: &waE2E.SenderKeyDistributionMessage{GroupID: proto.String("120363000000001@g.us")},
			ReactionMessage:              &waE2E.ReactionMessage{Text: proto.String("👍")},
		},
	}

	showCases := map[string]*waE2E.Message{
		"nil":            nil,
		"conversation":   {Conversation: proto.String("hello")},
		"extended text":  {ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("hi")}},
		"image":          {ImageMessage: &waE2E.ImageMessage{}},
		"view once img":  {ViewOnceMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{}}}},
		"ephemeral text": {EphemeralMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{Conversation: proto.String("ephemeral")}}},
		"poll creation":  {PollCreationMessage: &waE2E.PollCreationMessage{}},
		"poll update without vote": {PollUpdateMessage: &waE2E.PollUpdateMessage{
			Metadata: &waE2E.PollUpdateMessageMetadata{},
		}},
		"protocol revoke": {ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_REVOKE.Enum(),
			Key:  &waCommon.MessageKey{ID: proto.String("ORIG"), FromMe: proto.Bool(true)},
		}},
		"protocol ephemeral setting": {ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_EPHEMERAL_SETTING.Enum(),
		}},
		"protocol message edit without payload": {ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
		}},
		"secret enc unknown": {SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
			SecretEncType: waE2E.SecretEncryptedMessage_UNKNOWN.Enum(),
		}},
		"secret enc message schedule": {SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
			SecretEncType: waE2E.SecretEncryptedMessage_MESSAGE_SCHEDULE.Enum(),
		}},
		"bot invoke text": {BotInvokeMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("@bot hi")}},
		}},
		"skdm alongside text": {
			SenderKeyDistributionMessage: &waE2E.SenderKeyDistributionMessage{GroupID: proto.String("120363000000001@g.us")},
			Conversation:                 proto.String("hello"),
		},
	}

	cli, _, peerLID, _ := setupSendAttrTestClient(t)
	ctx := context.Background()

	checkDM := func(t *testing.T, msg *waE2E.Message, wantHide bool) {
		t.Helper()
		if msg == nil {
			return
		}
		plaintext, dsmPlaintext, err := marshalMessage(peerLID, msg)
		if err != nil {
			t.Fatal(err)
		}
		node, _, err := cli.prepareMessageNode(ctx, peerLID, "3EB0TEST", msg, []types.JID{peerLID}, plaintext, dsmPlaintext, &MessageDebugTimings{}, nodeExtraParams{})
		if err != nil {
			t.Fatal(err)
		}
		participants := node.GetChildByTag("participants")
		if len(participants.GetChildren()) != 1 {
			t.Fatalf("participants count = %d, want 1", len(participants.GetChildren()))
		}
		enc := participants.GetChildren()[0].GetChildByTag("enc")
		got := enc.AttrGetter().OptionalString("decrypt-fail")
		want := ""
		if wantHide {
			want = string(events.DecryptFailHide)
		}
		if got != want {
			t.Fatalf("enc decrypt-fail = %q, want %q", got, want)
		}
	}

	for name, msg := range hideCases {
		t.Run("hide/"+name, func(t *testing.T) {
			checkDM(t, msg, true)
		})
	}
	for name, msg := range showCases {
		t.Run("show/"+name, func(t *testing.T) {
			checkDM(t, msg, false)
		})
	}
}

func TestDecryptFailHideOnGroupSkmsgAndRetries(t *testing.T) {
	ctx := context.Background()
	cli, ownLID, peerLID, sent := setupSendAttrTestClient(t)
	groupJID := types.NewJID("120363000000001", types.GroupServer)

	t.Run("group skmsg hides reaction", func(t *testing.T) {
		sent.nodes = nil
		reaction := cli.BuildReaction(groupJID, peerLID, "TARGET1", "👍")
		_, _, err := cli.sendGroup(ctx, ownLID, groupJID, []types.JID{peerLID, ownLID.ToNonAD()}, "3EB0GRPREACT", reaction, &MessageDebugTimings{}, nodeExtraParams{})
		if err != nil {
			t.Fatal(err)
		}
		if len(sent.nodes) != 1 {
			t.Fatalf("sent nodes = %d, want 1", len(sent.nodes))
		}
		node := sent.nodes[0]
		skEnc := node.GetChildByTag("enc")
		if skEnc.AttrGetter().String("type") != "skmsg" {
			t.Fatalf("top enc type = %q, want skmsg", skEnc.AttrGetter().String("type"))
		}
		if got := skEnc.AttrGetter().OptionalString("decrypt-fail"); got != string(events.DecryptFailHide) {
			t.Fatalf("skmsg decrypt-fail = %q, want %q", got, events.DecryptFailHide)
		}
		participants := node.GetChildByTag("participants")
		for _, to := range participants.GetChildren() {
			enc := to.GetChildByTag("enc")
			if got := enc.AttrGetter().OptionalString("decrypt-fail"); got != string(events.DecryptFailHide) {
				t.Fatalf("skdm enc decrypt-fail = %q, want %q", got, events.DecryptFailHide)
			}
		}
	})

	t.Run("group skmsg does not hide revoke", func(t *testing.T) {
		sent.nodes = nil
		revoke := cli.BuildRevoke(groupJID, types.EmptyJID, "TARGET2")
		_, _, err := cli.sendGroup(ctx, ownLID, groupJID, []types.JID{peerLID, ownLID.ToNonAD()}, "3EB0GRPREVOKE", revoke, &MessageDebugTimings{}, nodeExtraParams{})
		if err != nil {
			t.Fatal(err)
		}
		if len(sent.nodes) != 1 {
			t.Fatalf("sent nodes = %d, want 1", len(sent.nodes))
		}
		node := sent.nodes[0]
		if got := node.AttrGetter().OptionalString("edit"); got != string(types.EditAttributeSenderRevoke) {
			t.Fatalf("revoke edit attr = %q, want %q", got, types.EditAttributeSenderRevoke)
		}
		skEnc := node.GetChildByTag("enc")
		if got := skEnc.AttrGetter().OptionalString("decrypt-fail"); got != "" {
			t.Fatalf("revoke skmsg decrypt-fail = %q, want empty", got)
		}
		participants := node.GetChildByTag("participants")
		for _, to := range participants.GetChildren() {
			enc := to.GetChildByTag("enc")
			if got := enc.AttrGetter().OptionalString("decrypt-fail"); got != "" {
				t.Fatalf("revoke skdm enc decrypt-fail = %q, want empty", got)
			}
		}
	})

	t.Run("retry resend sets decrypt-fail hide for hidden types and omits for text/revoke", func(t *testing.T) {
		ownPrimary := types.JID{User: ownLID.User, Device: 0, Server: types.HiddenUserServer}
		ownPrimaryDev, _ := newSignalTestDevice(ownPrimary, &lidStub{})
		ownBuilder := session.NewBuilderFromSignal(cli.Store, ownPrimary.SignalAddress(), pbSerializer)
		if err := ownBuilder.ProcessBundle(ctx, signalTestBundle(t, ownPrimaryDev, 0)); err != nil {
			t.Fatal(err)
		}

		cases := []struct {
			name     string
			chat     types.JID
			sender   types.JID
			isGroup  bool
			isFromMe bool
			msgID    types.MessageID
			msg      *waE2E.Message
			wantHide bool
		}{
			{
				name:     "dm reaction retry",
				chat:     peerLID,
				sender:   peerLID,
				msgID:    "3EB0RETRY1",
				msg:      cli.BuildReaction(peerLID, peerLID, "ORIG1", "❤️"),
				wantHide: true,
			},
			{
				name:     "self-device dsm edit retry",
				chat:     peerLID,
				sender:   ownPrimary,
				isFromMe: true,
				msgID:    "3EB0RETRY1SELF",
				msg:      cli.BuildEdit(peerLID, "ORIG1SELF", &waE2E.Message{Conversation: proto.String("edited")}),
				wantHide: true,
			},
			{
				name:     "group edit retry",
				chat:     groupJID,
				sender:   peerLID,
				isGroup:  true,
				msgID:    "3EB0RETRY2",
				msg:      cli.BuildEdit(groupJID, "ORIG2", &waE2E.Message{Conversation: proto.String("fixed")}),
				wantHide: true,
			},
			{
				name:     "dm revoke retry",
				chat:     peerLID,
				sender:   peerLID,
				msgID:    "3EB0RETRY3",
				msg:      cli.BuildRevoke(peerLID, types.EmptyJID, "ORIG3"),
				wantHide: false,
			},
			{
				name:     "dm text retry",
				chat:     peerLID,
				sender:   peerLID,
				msgID:    "3EB0RETRY4",
				msg:      &waE2E.Message{Conversation: proto.String("hello")},
				wantHide: false,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				sent.nodes = nil
				if err := cli.addRecentMessage(ctx, tc.chat, tc.msgID, tc.msg, nil); err != nil {
					t.Fatal(err)
				}
				receipt := &events.Receipt{
					MessageSource: types.MessageSource{
						Chat:     tc.chat,
						Sender:   tc.sender,
						IsGroup:  tc.isGroup,
						IsFromMe: tc.isFromMe,
					},
					MessageIDs: []types.MessageID{tc.msgID},
					Type:       types.ReceiptTypeRetry,
				}
				attrs := waBinary.Attrs{"from": tc.chat, "id": string(tc.msgID), "type": "retry"}
				if tc.isGroup {
					attrs["participant"] = tc.sender
				} else if tc.isFromMe {
					attrs["from"] = tc.sender
					attrs["recipient"] = tc.chat
				}
				retryNode := &waBinary.Node{
					Tag:   "receipt",
					Attrs: attrs,
					Content: []waBinary.Node{{
						Tag:   "retry",
						Attrs: waBinary.Attrs{"id": string(tc.msgID), "t": "1700000000", "count": "1", "v": "1"},
					}},
				}
				if err := cli.handleRetryReceipt(ctx, receipt, retryNode); err != nil {
					t.Fatal(err)
				}
				if len(sent.nodes) != 1 {
					t.Fatalf("sent nodes = %d, want 1", len(sent.nodes))
				}
				enc := sent.nodes[0].GetChildByTag("enc")
				got := enc.AttrGetter().OptionalString("decrypt-fail")
				want := ""
				if tc.wantHide {
					want = string(events.DecryptFailHide)
				}
				if got != want {
					t.Fatalf("retry enc decrypt-fail = %q, want %q", got, want)
				}
			})
		}
	})
}
