// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"testing"
	"time"

	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

func TestPlayedReceipts(t *testing.T) {
	cli := NewClient(&store.Device{}, nil)
	sent := &sentNodes{}
	cli.testSendHook = sent.hook
	stamp := time.UnixMilli(1700000000123)
	sender := types.JID{User: "2", Device: 3, Server: types.HiddenUserServer}
	for _, tc := range []struct {
		server      string
		privacy     types.PrivacySetting
		requested   types.ReceiptType
		want, ts    string
		participant bool
	}{
		{types.NewsletterServer, types.PrivacySettingAll, types.ReceiptTypePlayed, "played-self", "1700000000123", true},
		{types.GroupServer, types.PrivacySettingNone, types.ReceiptTypePlayed, "played", "1700000000123", true},
		{types.DefaultUserServer, types.PrivacySettingNone, types.ReceiptTypePlayed, "played-self", "1700000000123", false},
		{types.HiddenUserServer, types.PrivacySettingAll, types.ReceiptTypePlayed, "played", "1700000000123", false},
		{types.GroupServer, types.PrivacySettingAll, types.ReceiptTypePlayedSelf, "played-self", "1700000000123", true},
		{types.NewsletterServer, types.PrivacySettingAll, types.ReceiptTypeRead, "read-self", "1700000000", true},
	} {
		cli.privacySettingsCache.Store(&types.PrivacySettings{ReadReceipts: tc.privacy})
		chat := types.NewJID("1", tc.server)
		if err := cli.MarkRead(t.Context(), []types.MessageID{"id"}, stamp, chat, sender, tc.requested); err != nil {
			t.Fatal(err)
		}
		node := sent.nodes[len(sent.nodes)-1]
		participant, ok := node.Attrs["participant"]
		wantParticipant := sender
		if tc.requested == types.ReceiptTypeRead {
			wantParticipant = sender.ToNonAD()
		}
		if node.Tag != "receipt" || node.Attrs["type"] != tc.want || node.Attrs["id"] != "id" || node.Attrs["to"] != chat || node.Attrs["t"] != tc.ts || ok != tc.participant || ok && participant != wantParticipant {
			t.Errorf("%s %s: %v", tc.server, tc.requested, node.Attrs)
		}
	}
}
