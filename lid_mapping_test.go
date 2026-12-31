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

type recordedLIDs struct {
	store.LIDStore
	pairs []store.LIDMapping
}

func (s *recordedLIDs) PutLIDMapping(_ context.Context, lid, pn types.JID) error {
	s.pairs = append(s.pairs, store.LIDMapping{LID: lid, PN: pn})
	return nil
}

func (s *recordedLIDs) PutManyLIDMappings(_ context.Context, mappings []store.LIDMapping) error {
	s.pairs = append(s.pairs, mappings...)
	return nil
}

func pairTestClient(lids store.LIDStore) *Client {
	own := types.NewADJID(pairOwnPN.User, types.WhatsAppDomain, 1)
	return NewClient(&store.Device{
		ID: &own, LID: types.NewADJID(pairOwnLID.User, types.LIDDomain, 1),
		LIDs: lids, Contacts: &store.NoopStore{}, MsgSecrets: &store.NoopStore{},
	}, waLog.Noop)
}

func receiveMessage(cli *Client, attrs waBinary.Attrs) {
	attrs["id"], attrs["t"], attrs["type"] = "MSG", "1700000000", "text"
	cli.handleEncryptedMessage(context.Background(), &waBinary.Node{Tag: "message", Attrs: attrs})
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

func TestEverySourceStoresItsLIDMappings(t *testing.T) {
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
			receiveMessage(cli, waBinary.Attrs{"from": ownDevice, "recipient": pairLID, "peer_recipient_pn": pairPN})
		}},
		"message to a phone number": {1, func(cli *Client) {
			receiveMessage(cli, waBinary.Attrs{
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
		"incoming message": {1, func(cli *Client) {
			receiveMessage(cli, waBinary.Attrs{"from": pairLID, "sender_pn": pairPN})
		}},
	} {
		t.Run(name, func(t *testing.T) {
			lids := &recordedLIDs{}
			run.do(pairTestClient(lids))
			if !slices.Equal(lids.pairs, slices.Repeat([]store.LIDMapping{want}, run.pairs)) {
				t.Fatalf("stored %v", lids.pairs)
			}
		})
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
	lids := &recordedLIDs{}
	cli := pairTestClient(lids)
	info := &types.MessageInfo{MessageSource: types.MessageSource{Chat: pairOwnPN, Sender: pairOwnPN, IsFromMe: true}, ID: "PAIRS"}
	cli.handleProtocolMessage(context.Background(), info, &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		LidMigrationMappingSyncMessage: &waE2E.LIDMigrationMappingSyncMessage{EncodedMappingPayload: payload},
	}})
	if len(lids.pairs) != 0 || cli.Store.LIDMigrationTimestamp != 0 {
		t.Fatalf("stored %v, timestamp %d", lids.pairs, cli.Store.LIDMigrationTimestamp)
	}
}

// A device stored before its account kept its own mappings has no own pair yet.
func TestConnectStoresTheOwnLIDMapping(t *testing.T) {
	lids := &recordedLIDs{LIDStore: &store.NoopStore{}}
	device := pairTestClient(lids).Store
	device.SetAllStores(&store.NoopStore{})
	cli := NewClient(device, waLog.Noop)
	cli.DisablePostConnectPassiveIQ = true
	cli.paired.Store(true)
	cli.handleConnectSuccess(context.Background(), &waBinary.Node{
		Tag: "success", Attrs: waBinary.Attrs{"lid": device.LID, "t": "1700000000"},
	})
	if !slices.Equal(lids.pairs, []store.LIDMapping{{LID: device.GetLID(), PN: device.GetJID()}}) {
		t.Fatalf("stored %v", lids.pairs)
	}
}

func TestStoreLIDPNMappingAcceptsEitherOrderAndIgnoresInvalid(t *testing.T) {
	lids := &recordedLIDs{}
	cli := pairTestClient(lids)
	cli.StoreLIDPNMapping(context.Background(), pairLID, pairPN)
	cli.StoreLIDPNMapping(context.Background(), pairPN, pairLID)
	cli.StoreLIDPNMapping(context.Background(), pairPN, pairPN)
	cli.StoreLIDPNMapping(context.Background(), pairLID, pairLID)
	cli.StoreLIDPNMapping(context.Background(), pairLID, types.EmptyJID)
	want := []store.LIDMapping{
		{LID: pairLID, PN: pairPN},
		{LID: pairLID, PN: pairPN},
	}
	if !slices.Equal(lids.pairs, want) {
		t.Fatalf("stored %v, want %v", lids.pairs, want)
	}
}
