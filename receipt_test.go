// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"testing"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func TestMarkReadOwnStatusUsesReadSelfAndStatusClass(t *testing.T) {
	ctx := context.Background()
	ownPN := types.NewJID("15550001111", types.DefaultUserServer)
	ownLID := types.NewJID("100000000001", types.HiddenUserServer)
	otherLID := types.NewJID("200000000002", types.HiddenUserServer)
	ts := time.Unix(1700000000, 0)

	cli := &Client{
		Store: &store.Device{ID: &ownPN, LID: ownLID},
		Log:   waLog.Noop,
	}
	cli.privacySettingsCache.Store(&types.PrivacySettings{
		ReadReceipts: types.PrivacySettingAll,
	})
	sent := installIQResponder(t, cli, nil)

	cases := []struct {
		name     string
		sender   types.JID
		wantType string
	}{
		{"own PN", ownPN, string(types.ReceiptTypeReadSelf)},
		{"own PN with device", types.JID{User: ownPN.User, Device: 3, Server: types.DefaultUserServer}, string(types.ReceiptTypeReadSelf)},
		{"own LID", ownLID, string(types.ReceiptTypeReadSelf)},
		{"PSA status", types.PSAJID, string(types.ReceiptTypeReadSelf)},
		{"other user status with read receipts enabled", otherLID, string(types.ReceiptTypeRead)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sent.nodes = nil
			if err := cli.MarkRead(ctx, []types.MessageID{"ST-1"}, ts, types.StatusBroadcastJID, tc.sender); err != nil {
				t.Fatalf("MarkRead error = %v", err)
			}
			if len(sent.nodes) != 1 {
				t.Fatalf("sent %d nodes, want 1", len(sent.nodes))
			}
			node := sent.nodes[0]
			if node.Tag != "receipt" {
				t.Fatalf("tag = %q, want receipt", node.Tag)
			}
			ag := node.AttrGetter()
			if got := ag.OptionalString("type"); got != tc.wantType {
				t.Errorf("type = %q, want %q", got, tc.wantType)
			}
			if got := ag.OptionalString("class"); got != "status" {
				t.Errorf("class = %q, want status", got)
			}
			if got := ag.OptionalJIDOrEmpty("to"); got != types.StatusBroadcastJID {
				t.Errorf("to = %v, want %v", got, types.StatusBroadcastJID)
			}
			if got := ag.OptionalJIDOrEmpty("participant"); got != tc.sender.ToNonAD() {
				t.Errorf("participant = %v, want %v", got, tc.sender.ToNonAD())
			}
		})
	}

	// Verify incoming own-status read-self receipt parses cleanly with IsFromMe and Class="status".
	incoming := &waBinary.Node{
		Tag: "receipt",
		Attrs: waBinary.Attrs{
			"from":        types.StatusBroadcastJID,
			"id":          "ST-1",
			"participant": ownLID,
			"t":           "1700000000",
			"type":        "read-self",
			"class":       "status",
		},
	}
	receipt, participants, err := cli.parseReceipt(incoming)
	if err != nil {
		t.Fatalf("parseReceipt error = %v", err)
	}
	if participants != nil {
		t.Fatalf("unexpected grouped participants: %v", participants)
	}
	if receipt.Chat != types.StatusBroadcastJID || !receipt.IsFromMe || receipt.Type != types.ReceiptTypeReadSelf || receipt.Class != "status" {
		t.Fatalf("parsed receipt = %+v", receipt)
	}
}
