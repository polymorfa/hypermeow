// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package store

import (
	"bytes"
	"testing"
)

func TestDevicePropsAdvertiseInlineContacts(t *testing.T) {
	if !DeviceProps.GetHistorySyncConfig().GetSupportInlineContacts() {
		t.Fatal("device properties do not advertise inline contact history")
	}
}

func TestDefaultWAVersion(t *testing.T) {
	want := WAVersionContainer{2, 3000, 1057172481}
	if got := GetWAVersion(); got != want {
		t.Fatalf("GetWAVersion() = %s, want %s", got, want)
	}
	appVer := BaseClientPayload.GetUserAgent().GetAppVersion()
	if appVer.GetPrimary() != want[0] || appVer.GetSecondary() != want[1] || appVer.GetTertiary() != want[2] {
		t.Fatalf("BaseClientPayload AppVersion = %d.%d.%d, want %s", appVer.GetPrimary(), appVer.GetSecondary(), appVer.GetTertiary(), want)
	}
	wantHash := want.Hash()
	if !bytes.Equal(waVersionHash[:], wantHash[:]) {
		t.Fatalf("waVersionHash = %x, want %x", waVersionHash, wantHash)
	}
}
