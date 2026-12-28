// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/polymorfa/libsignal-protocol-go/ecc"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waAdv"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func TestPreparePeerMessageFetchesPreKeysWhenSessionMissing(t *testing.T) {
	ctx := context.Background()
	ownPN := types.JID{User: "15550001111", Device: 2, Server: types.DefaultUserServer}
	ownLID := types.JID{User: "100000000001", Device: 2, Server: types.HiddenUserServer}
	primaryPN := ownPN.ToNonAD()
	primaryLID := ownLID.ToNonAD()

	ownDev, _ := newSignalTestDevice(ownPN, &lidStub{pn: ownPN, lid: ownLID})
	ownDev.LID = ownLID
	ownDev.Account = &waAdv.ADVSignedDeviceIdentity{}

	primaryDev, _ := newSignalTestDevice(primaryPN, &lidStub{pn: primaryPN, lid: primaryLID})
	primaryDev.LID = primaryLID

	cli := &Client{
		Store: ownDev,
		Log:   waLog.Noop,
	}
	preKeyFetches := 0
	installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		if node.AttrGetter().OptionalString("xmlns") == "encrypt" {
			preKeyFetches++
			return iqResult(node, waBinary.Node{
				Tag:     "list",
				Content: []waBinary.Node{peerTestPreKeyNode(t, primaryDev, primaryPN)},
			})
		}
		return nil
	})

	msg := &waE2E.Message{
		ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_APP_STATE_SYNC_KEY_REQUEST.Enum(),
			AppStateSyncKeyRequest: &waE2E.AppStateSyncKeyRequest{
				KeyIDs: []*waE2E.AppStateSyncKeyId{{KeyID: []byte{1, 2, 3, 4}}},
			},
		},
	}

	var timings MessageDebugTimings
	node, err := cli.preparePeerMessageNode(ctx, primaryPN, "PEER-1", msg, &timings)
	if err != nil {
		t.Fatalf("preparePeerMessageNode error = %v", err)
	}
	if preKeyFetches != 1 {
		t.Fatalf("prekey fetches = %d, want 1", preKeyFetches)
	}
	enc := node.GetChildByTag("enc")
	if got := enc.AttrGetter().OptionalString("type"); got != "pkmsg" {
		t.Fatalf("enc type = %q, want pkmsg", got)
	}
	if _, hasDevID := node.GetOptionalChildByTag("device-identity"); !hasDevID {
		t.Fatal("missing <device-identity> on pkmsg peer message")
	}

	// Second peer message reuses the established session without fetching prekeys again.
	node2, err := cli.preparePeerMessageNode(ctx, primaryPN, "PEER-2", msg, &timings)
	if err != nil {
		t.Fatalf("second preparePeerMessageNode error = %v", err)
	}
	if preKeyFetches != 1 {
		t.Fatalf("prekey fetches after second call = %d, want 1", preKeyFetches)
	}
	enc2 := node2.GetChildByTag("enc")
	if got := enc2.AttrGetter().OptionalString("type"); got != "pkmsg" && got != "msg" {
		t.Fatalf("second enc type = %q", got)
	}
}

func peerTestPreKeyNode(t *testing.T, dev *store.Device, jid types.JID) waBinary.Node {
	t.Helper()
	otk, err := dev.PreKeys.GenOnePreKey(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var reg [4]byte
	binary.BigEndian.PutUint32(reg[:], dev.RegistrationID)
	return waBinary.Node{
		Tag:   "user",
		Attrs: waBinary.Attrs{"jid": jid},
		Content: []waBinary.Node{
			{Tag: "registration", Content: reg[:]},
			{Tag: "type", Content: []byte{ecc.DjbType}},
			{Tag: "identity", Content: dev.IdentityKey.Pub[:]},
			preKeyToNode(otk),
			preKeyToNode(dev.SignedPreKey),
		},
	}
}
