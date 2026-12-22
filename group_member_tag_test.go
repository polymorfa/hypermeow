// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/polymorfa/libsignal-protocol-go/groups"
	"github.com/polymorfa/libsignal-protocol-go/protocol"
	"github.com/polymorfa/libsignal-protocol-go/session"
	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/proto/waWeb"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type memberTagSenderKeyStore struct {
	mu   sync.Mutex
	keys map[string][]byte
}

func newMemSenderKeyStore() *memberTagSenderKeyStore {
	return &memberTagSenderKeyStore{keys: make(map[string][]byte)}
}

func (s *memberTagSenderKeyStore) PutSenderKey(_ context.Context, group, user string, session []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keys[group+"|"+user] = append([]byte(nil), session...)
	return nil
}

func (s *memberTagSenderKeyStore) GetSenderKey(_ context.Context, group, user string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	val := s.keys[group+"|"+user]
	if val == nil {
		return nil, nil
	}
	return append([]byte(nil), val...), nil
}

func TestGroupMemberTagValidation(t *testing.T) {
	valid := []string{
		"",
		"Hi",
		"Team Lead",
		strings.Repeat("a", 30),
		"Dev-Ops 1",
		"المشرف",
	}
	for _, label := range valid {
		if !isValidGroupMemberTag(label) {
			t.Errorf("isValidGroupMemberTag(%q) = false, want true", label)
		}
	}

	invalid := []string{
		"a",
		"   ",
		strings.Repeat("a", 31),
		"dev@ops",
		"#admin",
		"100%",
		"$vip",
		"a/b",
		`a\b`,
		"a~b",
		"a·b",
		"a^b",
		"a`b",
		"ab\ncd",
		"ab\x00cd",
		string([]byte{0xff, 0xfe, 'a', 'b'}),
	}
	for _, label := range invalid {
		if isValidGroupMemberTag(label) {
			t.Errorf("isValidGroupMemberTag(%q) = true, want false", label)
		}
	}

	cli := &Client{Log: waLog.Noop}
	if _, err := cli.SetGroupMemberTag(context.Background(), types.NewJID("15551234567", types.DefaultUserServer), "Team Lead"); err == nil {
		t.Fatal("expected error for non-group JID")
	}
	if _, err := cli.SetGroupMemberTag(context.Background(), types.NewJID("120363000000001", types.GroupServer), "a"); err == nil {
		t.Fatal("expected error for invalid tag")
	}
}

func TestGroupMemberTagSendStanza(t *testing.T) {
	ownPN := types.JID{User: "15550000000", Device: 7, Server: types.DefaultUserServer}
	ownLID := types.JID{User: "100000000000000", Device: 7, Server: types.HiddenUserServer}
	peerLID := types.NewJID("100000000000001", types.HiddenUserServer)
	groupJID := types.NewJID("120363000000001", types.GroupServer)

	newClient := func(t *testing.T) (*Client, *store.Device, *sentNodes) {
		t.Helper()
		companion, _ := newSignalTestDevice(ownPN, &lidStub{})
		companion.LID = ownLID
		companion.SenderKeys = newMemSenderKeyStore()
		peerDev, _ := newSignalTestDevice(peerLID, &lidStub{})
		peerDev.SenderKeys = newMemSenderKeyStore()
		builder := session.NewBuilderFromSignal(companion, peerLID.SignalAddress(), pbSerializer)
		if err := builder.ProcessBundle(context.Background(), signalTestBundle(t, peerDev, 0)); err != nil {
			t.Fatal(err)
		}
		cli := NewClient(companion, waLog.Noop)
		cli.groupCache = map[types.JID]*groupMetaCache{
			groupJID: {
				AddressingMode: types.AddressingModeLID,
				Members:        []types.JID{peerLID},
			},
		}
		ensureMap(&cli.userDevicesCache)[peerLID] = deviceCache{devices: []types.JID{peerLID}}
		sent := &sentNodes{}
		cli.testSendHook = func(raw []byte) error {
			if err := sent.hook(raw); err != nil {
				return err
			}
			sent.mu.Lock()
			node := sent.nodes[len(sent.nodes)-1]
			sent.mu.Unlock()
			if node.Tag == "message" {
				ack := &waBinary.Node{
					Tag: "ack",
					Attrs: waBinary.Attrs{
						"id":    node.AttrGetter().String("id"),
						"class": "message",
						"from":  groupJID,
						"t":     "1700002000",
					},
				}
				if !cli.receiveResponse(context.Background(), ack) {
					t.Error("message ack had no waiter")
				}
			}
			return nil
		}
		return cli, peerDev, sent
	}

	for _, tc := range []struct {
		name       string
		send       func(*Client) (SendResponse, error)
		wantLabel  string
		wantReason string
	}{
		{
			name: "set tag",
			send: func(cli *Client) (SendResponse, error) {
				return cli.SetGroupMemberTag(context.Background(), groupJID, "Team Lead")
			},
			wantLabel:  "Team Lead",
			wantReason: "user_update",
		},
		{
			name: "clear tag",
			send: func(cli *Client) (SendResponse, error) {
				return cli.ClearGroupMemberTag(context.Background(), groupJID)
			},
			wantLabel:  "",
			wantReason: "user_delete",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli, peerDev, sent := newClient(t)
			before := time.Now().Unix()
			resp, err := tc.send(cli)
			after := time.Now().Unix()
			if err != nil {
				t.Fatal(err)
			}
			if resp.ID == "" {
				t.Fatal("expected non-empty response ID")
			}

			sent.mu.Lock()
			var msgNode *waBinary.Node
			for _, n := range sent.nodes {
				if n.Tag == "message" {
					msgNode = n
				}
			}
			sent.mu.Unlock()
			if msgNode == nil {
				t.Fatal("expected a <message> stanza to be sent")
			}

			ag := msgNode.AttrGetter()
			if ag.JID("to") != groupJID || ag.String("type") != "text" {
				t.Fatalf("unexpected message attrs: %#v", msgNode.Attrs)
			}

			metaNodes := msgNode.GetChildrenByTag("meta")
			if len(metaNodes) != 1 {
				t.Fatalf("expected 1 <meta> child, got %d (%#v)", len(metaNodes), metaNodes)
			}
			mag := metaNodes[0].AttrGetter()
			if mag.String("appdata") != "member_tag" || mag.String("tag_reason") != tc.wantReason {
				t.Fatalf("unexpected <meta> attrs: %#v (want appdata=member_tag tag_reason=%s)", metaNodes[0].Attrs, tc.wantReason)
			}

			participants := msgNode.GetChildByTag("participants")
			toNodes := participants.GetChildrenByTag("to")
			if len(toNodes) != 1 {
				t.Fatalf("expected 1 participant <to> node, got %d", len(toNodes))
			}
			partEnc := toNodes[0].GetChildByTag("enc")
			if partEnc.AttrGetter().String("decrypt-fail") != string(events.DecryptFailHide) {
				t.Fatalf("participant <enc> missing decrypt-fail=hide: %#v", partEnc.Attrs)
			}

			skEnc, ok := msgNode.GetOptionalChildByTag("enc")
			if !ok {
				t.Fatalf("missing skmsg <enc> child in %s", msgNode)
			}
			skAG := skEnc.AttrGetter()
			if skAG.String("type") != "skmsg" || skAG.String("v") != "2" || skAG.String("decrypt-fail") != string(events.DecryptFailHide) {
				t.Fatalf("unexpected skmsg <enc> attrs: %#v", skEnc.Attrs)
			}
			if skAG.OptionalString("mediatype") != "" {
				t.Fatalf("unexpected mediatype on skmsg: %q", skAG.OptionalString("mediatype"))
			}

			// Decrypt the SKDM and skmsg on the peer device to verify the exact serialized protobuf.
			peerBuilder := session.NewBuilderFromSignal(peerDev, ownLID.SignalAddress(), pbSerializer)
			peerCipher := session.NewCipher(peerBuilder, ownLID.SignalAddress())
			pkMsg, err := protocol.NewPreKeySignalMessageFromBytes(partEnc.Content.([]byte), pbSerializer.PreKeySignalMessage, pbSerializer.SignalMessage)
			if err != nil {
				t.Fatal(err)
			}
			paddedSKDM, err := peerCipher.DecryptMessage(context.Background(), pkMsg)
			if err != nil {
				t.Fatal(err)
			}
			skdmPlain, err := unpadMessage(paddedSKDM, 2)
			if err != nil {
				t.Fatal(err)
			}
			var skdmProto waE2E.Message
			if err := proto.Unmarshal(skdmPlain, &skdmProto); err != nil {
				t.Fatal(err)
			}
			senderKeyName := protocol.NewSenderKeyName(groupJID.String(), ownLID.SignalAddress())
			peerGroupBuilder := groups.NewGroupSessionBuilder(peerDev, pbSerializer)
			sdkm, err := protocol.NewSenderKeyDistributionMessageFromBytes(skdmProto.GetSenderKeyDistributionMessage().GetAxolotlSenderKeyDistributionMessage(), pbSerializer.SenderKeyDistributionMessage)
			if err != nil {
				t.Fatal(err)
			}
			if err := peerGroupBuilder.Process(context.Background(), senderKeyName, sdkm); err != nil {
				t.Fatal(err)
			}
			peerGroupCipher := groups.NewGroupCipher(peerGroupBuilder, senderKeyName, peerDev)
			skMsg, err := protocol.NewSenderKeyMessageFromBytes(skEnc.Content.([]byte), pbSerializer.SenderKeyMessage)
			if err != nil {
				t.Fatal(err)
			}
			padded, err := peerGroupCipher.Decrypt(context.Background(), skMsg)
			if err != nil {
				t.Fatal(err)
			}
			plaintext, err := unpadMessage(padded, 2)
			if err != nil {
				t.Fatal(err)
			}
			var decoded waE2E.Message
			if err := proto.Unmarshal(plaintext, &decoded); err != nil {
				t.Fatal(err)
			}
			pm := decoded.GetProtocolMessage()
			if pm.GetType() != waE2E.ProtocolMessage_GROUP_MEMBER_LABEL_CHANGE || pm.GetMemberLabel() == nil {
				t.Fatalf("unexpected protocol message: %#v", pm)
			}
			if pm.GetMemberLabel().GetLabel() != tc.wantLabel {
				t.Fatalf("label = %q, want %q", pm.GetMemberLabel().GetLabel(), tc.wantLabel)
			}
			ts := pm.GetMemberLabel().GetLabelTimestamp()
			if ts < before || ts > after {
				t.Fatalf("labelTimestamp = %d, want in [%d, %d]", ts, before, after)
			}
		})
	}
}

func TestGroupMemberTagMetaMerge(t *testing.T) {
	cli := &Client{}
	msg := &waE2E.Message{
		ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_GROUP_MEMBER_LABEL_CHANGE.Enum(),
			MemberLabel: &waE2E.MemberLabel{
				Label:          proto.String("Mod"),
				LabelTimestamp: proto.Int64(1700000000),
			},
		},
	}
	content := cli.getMessageContent(
		waBinary.Node{Tag: "participants"},
		msg,
		waBinary.Attrs{"type": "text"},
		false,
		nodeExtraParams{
			metaNode: &waBinary.Node{
				Tag:   "meta",
				Attrs: waBinary.Attrs{"deprecated_lid_session": false},
			},
		},
	)
	var metas []waBinary.Node
	for _, n := range content {
		if n.Tag == "meta" {
			metas = append(metas, n)
		}
	}
	if len(metas) != 1 {
		t.Fatalf("expected 1 merged <meta> node, got %d: %#v", len(metas), metas)
	}
	ag := metas[0].AttrGetter()
	if ag.String("appdata") != "member_tag" || ag.String("tag_reason") != "user_update" || ag.Bool("deprecated_lid_session") {
		t.Fatalf("unexpected merged <meta> attrs: %#v", metas[0].Attrs)
	}
}

func TestGroupMemberTagReceive(t *testing.T) {
	groupJID := types.NewJID("120363000000001", types.GroupServer)
	senderLID := types.NewJID("100000000000001", types.HiddenUserServer)
	senderPN := types.NewJID("15551234567", types.DefaultUserServer)

	t.Run("live set and clear from another member", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			label     *string
			wantLabel string
		}{
			{name: "set", label: proto.String("Team Lead"), wantLabel: "Team Lead"},
			{name: "clear empty", label: proto.String(""), wantLabel: ""},
			{name: "clear nil", label: nil, wantLabel: ""},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cli := &Client{Log: waLog.Noop}
				var gotTags []*events.GroupMemberTag
				var gotMsgs []*events.Message
				cli.AddEventHandler(func(evt any) {
					switch v := evt.(type) {
					case *events.GroupMemberTag:
						gotTags = append(gotTags, v)
					case *events.Message:
						gotMsgs = append(gotMsgs, v)
					}
				})

				info := &types.MessageInfo{
					MessageSource: types.MessageSource{
						Chat:      groupJID,
						Sender:    senderLID,
						SenderAlt: senderPN,
						IsGroup:   true,
						IsFromMe:  false,
					},
					ID: "MSG-TAG-1",
				}
				msg := &waE2E.Message{
					ProtocolMessage: &waE2E.ProtocolMessage{
						Type: waE2E.ProtocolMessage_GROUP_MEMBER_LABEL_CHANGE.Enum(),
						MemberLabel: &waE2E.MemberLabel{
							Label:          tc.label,
							LabelTimestamp: proto.Int64(1700003000),
						},
					},
				}
				if failed := cli.handleDecryptedMessage(context.Background(), info, msg, 0); failed {
					t.Fatal("handleDecryptedMessage reported failure")
				}
				if len(gotTags) != 1 {
					t.Fatalf("expected 1 GroupMemberTag event, got %d", len(gotTags))
				}
				if len(gotMsgs) != 1 {
					t.Fatalf("expected 1 Message event for backwards compatibility, got %d", len(gotMsgs))
				}
				got := gotTags[0]
				if got.Chat != groupJID || got.Sender != senderLID || got.SenderAlt != senderPN || got.Label != tc.wantLabel || !got.Timestamp.Equal(time.Unix(1700003000, 0)) || got.MessageID != "MSG-TAG-1" || got.IsFromMe || got.UnavailableRequestID != "" {
					t.Fatalf("unexpected GroupMemberTag event: %#v", got)
				}
			})
		}
	})

	t.Run("from own other device wrapped in DeviceSentMessage", func(t *testing.T) {
		cli := &Client{Log: waLog.Noop}
		var gotTags []*events.GroupMemberTag
		cli.AddEventHandler(func(evt any) {
			if v, ok := evt.(*events.GroupMemberTag); ok {
				gotTags = append(gotTags, v)
			}
		})
		info := &types.MessageInfo{
			MessageSource: types.MessageSource{
				Chat:     groupJID,
				Sender:   types.JID{User: senderLID.User, Device: 2, Server: types.HiddenUserServer},
				IsGroup:  true,
				IsFromMe: true,
			},
			ID: "MSG-SELF-1",
		}
		msg := &waE2E.Message{
			DeviceSentMessage: &waE2E.DeviceSentMessage{
				DestinationJID: proto.String(groupJID.String()),
				Message: &waE2E.Message{
					ProtocolMessage: &waE2E.ProtocolMessage{
						Type: waE2E.ProtocolMessage_GROUP_MEMBER_LABEL_CHANGE.Enum(),
						MemberLabel: &waE2E.MemberLabel{
							Label:          proto.String("Owner"),
							LabelTimestamp: proto.Int64(1700004000),
						},
					},
				},
			},
		}
		if failed := cli.handleDecryptedMessage(context.Background(), info, msg, 0); failed {
			t.Fatal("handleDecryptedMessage reported failure")
		}
		if len(gotTags) != 1 || gotTags[0].Label != "Owner" || !gotTags[0].IsFromMe || gotTags[0].Sender != senderLID {
			t.Fatalf("unexpected GroupMemberTag events: %#v", gotTags)
		}
	})

	t.Run("placeholder resend recovery from primary phone", func(t *testing.T) {
		cli := &Client{Log: waLog.Noop}
		var gotTags []*events.GroupMemberTag
		cli.AddEventHandler(func(evt any) {
			if v, ok := evt.(*events.GroupMemberTag); ok {
				gotTags = append(gotTags, v)
			}
		})
		webMsgBytes, err := proto.Marshal(&waWeb.WebMessageInfo{
			Key: &waCommon.MessageKey{
				RemoteJID:   proto.String(groupJID.String()),
				FromMe:      proto.Bool(false),
				ID:          proto.String("MSG-PDO-1"),
				Participant: proto.String(senderLID.String()),
			},
			MessageTimestamp: proto.Uint64(1700005000),
			Message: &waE2E.Message{
				ProtocolMessage: &waE2E.ProtocolMessage{
					Type: waE2E.ProtocolMessage_GROUP_MEMBER_LABEL_CHANGE.Enum(),
					MemberLabel: &waE2E.MemberLabel{
						Label:          proto.String("Recovered"),
						LabelTimestamp: proto.Int64(1700005000),
					},
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		resp := &waE2E.PeerDataOperationRequestResponseMessage{
			PeerDataOperationRequestType: waE2E.PeerDataOperationRequestType_PLACEHOLDER_MESSAGE_RESEND.Enum(),
			StanzaID:                     proto.String("PDO-REQ-1"),
			PeerDataOperationResult: []*waE2E.PeerDataOperationRequestResponseMessage_PeerDataOperationResult{{
				PlaceholderMessageResendResponse: &waE2E.PeerDataOperationRequestResponseMessage_PeerDataOperationResult_PlaceholderMessageResendResponse{
					WebMessageInfoBytes: webMsgBytes,
				},
			}},
		}
		if !cli.handlePlaceholderResendResponse(resp) {
			t.Fatal("handlePlaceholderResendResponse returned false")
		}
		if len(gotTags) != 1 {
			t.Fatalf("expected 1 GroupMemberTag event, got %d", len(gotTags))
		}
		got := gotTags[0]
		if got.Chat != groupJID || got.Sender != senderLID || got.Label != "Recovered" || got.MessageID != "MSG-PDO-1" || got.UnavailableRequestID != "PDO-REQ-1" {
			t.Fatalf("unexpected recovered GroupMemberTag: %#v", got)
		}
	})

	t.Run("malformed inputs ignored", func(t *testing.T) {
		cases := []struct {
			name string
			info *types.MessageInfo
			msg  *waE2E.Message
		}{
			{
				name: "non-group chat",
				info: &types.MessageInfo{MessageSource: types.MessageSource{Chat: senderPN, Sender: senderPN}},
				msg: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
					Type:        waE2E.ProtocolMessage_GROUP_MEMBER_LABEL_CHANGE.Enum(),
					MemberLabel: &waE2E.MemberLabel{Label: proto.String("Mod"), LabelTimestamp: proto.Int64(1)},
				}},
			},
			{
				name: "missing sender",
				info: &types.MessageInfo{MessageSource: types.MessageSource{Chat: groupJID}},
				msg: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
					Type:        waE2E.ProtocolMessage_GROUP_MEMBER_LABEL_CHANGE.Enum(),
					MemberLabel: &waE2E.MemberLabel{Label: proto.String("Mod"), LabelTimestamp: proto.Int64(1)},
				}},
			},
			{
				name: "nil memberLabel",
				info: &types.MessageInfo{MessageSource: types.MessageSource{Chat: groupJID, Sender: senderLID}},
				msg: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
					Type: waE2E.ProtocolMessage_GROUP_MEMBER_LABEL_CHANGE.Enum(),
				}},
			},
			{
				name: "missing labelTimestamp",
				info: &types.MessageInfo{MessageSource: types.MessageSource{Chat: groupJID, Sender: senderLID}},
				msg: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
					Type:        waE2E.ProtocolMessage_GROUP_MEMBER_LABEL_CHANGE.Enum(),
					MemberLabel: &waE2E.MemberLabel{Label: proto.String("Mod")},
				}},
			},
			{
				name: "invalid label",
				info: &types.MessageInfo{MessageSource: types.MessageSource{Chat: groupJID, Sender: senderLID}},
				msg: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
					Type:        waE2E.ProtocolMessage_GROUP_MEMBER_LABEL_CHANGE.Enum(),
					MemberLabel: &waE2E.MemberLabel{Label: proto.String("a"), LabelTimestamp: proto.Int64(1)},
				}},
			},
			{
				name: "wrong protocol message type",
				info: &types.MessageInfo{MessageSource: types.MessageSource{Chat: groupJID, Sender: senderLID}},
				msg: &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
					Type:        waE2E.ProtocolMessage_REVOKE.Enum(),
					MemberLabel: &waE2E.MemberLabel{Label: proto.String("Mod"), LabelTimestamp: proto.Int64(1)},
				}},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if evt := parseGroupMemberTagEvent(tc.info, tc.msg, ""); evt != nil {
					t.Fatalf("expected nil event for %s, got %#v", tc.name, evt)
				}
			})
		}
	})
}
