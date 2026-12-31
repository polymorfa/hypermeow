// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"compress/zlib"
	"context"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/proto/waHistorySync"
	"github.com/polymorfa/hypermeow/proto/waLidMigrationSyncPayload"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

var (
	pairOwnPN  = types.NewJID("15550000001", types.DefaultUserServer)
	pairOwnLID = types.NewJID("100000000000001", types.HiddenUserServer)
	pairPN     = types.NewJID("15550000002", types.DefaultUserServer)
	pairLID    = types.NewJID("100000000000002", types.HiddenUserServer)
)

// plainLIDs implements only LIDStore.
type plainLIDs struct {
	store.LIDStore
	server []store.LIDMapping
}

func (s *plainLIDs) PutLIDMapping(_ context.Context, lid, pn types.JID) error {
	s.server = append(s.server, store.LIDMapping{LID: lid, PN: pn})
	return nil
}

func (s *plainLIDs) PutManyLIDMappings(_ context.Context, mappings []store.LIDMapping) error {
	s.server = append(s.server, mappings...)
	return nil
}

type accountLIDs struct {
	plainLIDs
	account []store.LIDMapping
}

func (s *accountLIDs) PutAccountLIDMappings(_ context.Context, mappings []store.LIDMapping) error {
	s.account = append(s.account, mappings...)
	return nil
}

func pairTestClient(lids store.LIDStore) *Client {
	own := types.NewADJID(pairOwnPN.User, types.WhatsAppDomain, 1)
	return NewClient(&store.Device{
		ID: &own, LID: types.NewADJID(pairOwnLID.User, types.LIDDomain, 1),
		LIDs: lids, Contacts: &store.NoopStore{}, MsgSecrets: &store.NoopStore{},
	}, waLog.Noop)
}

func storeRecipientOf(t *testing.T, cli *Client, attrs waBinary.Attrs) {
	t.Helper()
	attrs["id"], attrs["t"], attrs["type"] = "MSG", "1700000000", "text"
	info, err := cli.parseMessageInfo(&waBinary.Node{Tag: "message", Attrs: attrs})
	if err != nil {
		t.Fatal(err)
	}
	cli.storeMessageLIDMapping(context.Background(), info)
}

func historyWithPairs(t *testing.T) *waE2E.HistorySyncNotification {
	t.Helper()
	raw, err := proto.Marshal(&waHistorySync.HistorySync{
		SyncType:                 waHistorySync.HistorySync_RECENT.Enum(),
		PhoneNumberToLidMappings: []*waHistorySync.PhoneNumberToLIDMapping{{PnJID: proto.String(pairPN.String()), LidJID: proto.String(pairLID.String())}},
		InlineContacts:           []*waHistorySync.InlineContact{{PnJID: proto.String(pairPN.String()), LidJID: proto.String(pairLID.String())}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var packed bytes.Buffer
	w := zlib.NewWriter(&packed)
	if _, err = w.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	return &waE2E.HistorySyncNotification{InitialHistBootstrapInlinePayload: packed.Bytes()}
}

func TestAccountLIDStoreReceivesPairsFromOwnDevices(t *testing.T) {
	want := store.LIDMapping{LID: pairLID, PN: pairPN}
	ownDevice := types.NewADJID(pairOwnLID.User, types.LIDDomain, 2)
	for name, run := range map[string]struct {
		pairs int
		do    func(*Client)
	}{
		"history sync": {2, func(cli *Client) {
			if _, err := cli.DownloadHistorySync(context.Background(), historyWithPairs(t), true); err != nil {
				t.Fatal(err)
			}
		}},
		"message to a LID": {1, func(cli *Client) {
			storeRecipientOf(t, cli, waBinary.Attrs{"from": ownDevice, "recipient": pairLID, "peer_recipient_pn": pairPN})
		}},
		"message to a phone number": {1, func(cli *Client) {
			storeRecipientOf(t, cli, waBinary.Attrs{
				"from": types.NewADJID(pairOwnPN.User, types.WhatsAppDomain, 2), "recipient": pairPN, "peer_recipient_lid": pairLID,
			})
		}},
		"blocklist": {1, func(cli *Client) {
			cli.testSendHook = func(raw []byte) error {
				unpacked, err := waBinary.Unpack(raw)
				if err != nil {
					return err
				}
				request, err := waBinary.Unmarshal(unpacked)
				if err != nil {
					return err
				}
				cli.receiveResponse(context.Background(), &waBinary.Node{
					Tag: "iq", Attrs: waBinary.Attrs{"id": request.Attrs["id"], "type": "result"},
					Content: []waBinary.Node{{
						Tag: "list", Attrs: waBinary.Attrs{"dhash": "hash", "addressing_mode": "lid"},
						Content: []waBinary.Node{{Tag: "item", Attrs: waBinary.Attrs{"jid": pairLID, "pn_jid": pairPN, "active": "true"}}},
					}},
				})
				return nil
			}
			if _, err := cli.GetBlocklist(context.Background(), ""); err != nil {
				t.Fatal(err)
			}
		}},
		"shadow client": {1, func(cli *Client) {
			shadow := &shadowLIDStore{inner: cli.Store.LIDs}
			if err := store.PutAccountLIDMappings(context.Background(), shadow, []store.LIDMapping{want}); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			lids := &accountLIDs{}
			run.do(pairTestClient(lids))
			if len(lids.server) != 0 || !slices.Equal(lids.account, slices.Repeat([]store.LIDMapping{want}, run.pairs)) {
				t.Fatalf("account pairs = %v, other pairs = %v", lids.account, lids.server)
			}

			plain := &plainLIDs{}
			run.do(pairTestClient(plain))
			if !slices.Equal(plain.server, slices.Repeat([]store.LIDMapping{want}, run.pairs)) {
				t.Fatalf("store without the extension got %v", plain.server)
			}
		})
	}
}

func TestIncomingSenderPairGoesToTheLIDStore(t *testing.T) {
	lids := &accountLIDs{}
	storeRecipientOf(t, pairTestClient(lids), waBinary.Attrs{"from": pairLID, "sender_pn": pairPN})
	if len(lids.account) != 0 || !slices.Equal(lids.server, []store.LIDMapping{{LID: pairLID, PN: pairPN}}) {
		t.Fatalf("account pairs = %v, other pairs = %v", lids.account, lids.server)
	}
}

func TestLIDMigrationMappingMessageIsIgnored(t *testing.T) {
	number, account := uint64(15550000002), uint64(100000000000002)
	payload, err := proto.Marshal(&waLidMigrationSyncPayload.LIDMigrationMappingSyncPayload{
		PnToLidMappings:          []*waLidMigrationSyncPayload.LIDMigrationMapping{{Pn: &number, AssignedLid: &account}},
		ChatDbMigrationTimestamp: proto.Uint64(1700000000),
	})
	if err != nil {
		t.Fatal(err)
	}
	lids := &accountLIDs{}
	cli := pairTestClient(lids)
	info := &types.MessageInfo{MessageSource: types.MessageSource{Chat: pairOwnPN, Sender: pairOwnPN, IsFromMe: true}, ID: "PAIRS"}
	cli.handleProtocolMessage(context.Background(), info, &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		LidMigrationMappingSyncMessage: &waE2E.LIDMigrationMappingSyncMessage{EncodedMappingPayload: payload},
	}})
	if len(lids.account) != 0 || len(lids.server) != 0 || cli.Store.LIDMigrationTimestamp != 0 {
		t.Fatalf("stored %v and %v, timestamp %d", lids.account, lids.server, cli.Store.LIDMigrationTimestamp)
	}
}
