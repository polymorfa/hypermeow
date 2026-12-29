// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package types

import (
	"encoding/json"
	"testing"
)

func TestNewsletterViewerMetadataDerivesMuteFromSettings(t *testing.T) {
	var vm NewsletterViewerMetadata
	raw := `{"role":"OWNER","settings":[{"type":"MUTE_FOLLOWER_ACTIVITY","value":"OFF"},{"type":"MUTE_ADMIN_ACTIVITY","value":"ON"}]}`
	if err := json.Unmarshal([]byte(raw), &vm); err != nil {
		t.Fatal(err)
	}
	if vm.Role != NewsletterRoleOwner || vm.Mute != NewsletterMuteOn {
		t.Fatalf("viewer metadata = %+v", vm)
	}
	if len(vm.Settings) != 2 {
		t.Fatalf("settings = %+v", vm.Settings)
	}

	var legacy NewsletterViewerMetadata
	if err := json.Unmarshal([]byte(`{"role":"SUBSCRIBER","mute":"OFF"}`), &legacy); err != nil {
		t.Fatal(err)
	}
	if legacy.Mute != NewsletterMuteOff || legacy.Role != NewsletterRoleSubscriber {
		t.Fatalf("legacy viewer metadata = %+v", legacy)
	}
}

func TestNewsletterReactionsModeUnmarshalText(t *testing.T) {
	var rs NewsletterReactionSettings
	if err := json.Unmarshal([]byte(`{"value":"BLOCKLIST"}`), &rs); err != nil {
		t.Fatal(err)
	}
	if rs.Value != NewsletterReactionsModeBlocklist {
		t.Fatalf("reaction mode = %q, want blocklist", rs.Value)
	}
}

func TestNewsletterPinnedMessageUnmarshalJSON(t *testing.T) {
	for _, raw := range []string{
		`{"message_id":"42","expiry_ts":"1700086400"}`,
		`{"message_id":42,"expiry_ts":1700086400}`,
	} {
		var pm NewsletterPinnedMessage
		if err := json.Unmarshal([]byte(raw), &pm); err != nil {
			t.Fatalf("%s: %v", raw, err)
		}
		if pm.ServerID != 42 || pm.Expiry.Unix() != 1700086400 {
			t.Fatalf("%s: got %+v", raw, pm)
		}
	}
	for _, bad := range []string{
		`{"message_id":"0","expiry_ts":"1700086400"}`,
		`{"message_id":"42","expiry_ts":"0"}`,
		`{"message_id":"abc","expiry_ts":"1700086400"}`,
		`{"message_id":"42"}`,
	} {
		var pm NewsletterPinnedMessage
		if err := json.Unmarshal([]byte(bad), &pm); err == nil {
			t.Fatalf("expected error for %s", bad)
		}
	}
}
