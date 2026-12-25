// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package sqlstore_test

import (
	"context"
	"testing"

	"github.com/polymorfa/hypermeow/proto/waAdv"
	"github.com/polymorfa/hypermeow/store/sqlstore"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

// What is stored under the LID stays. The rest moves, but no session of a device
// with another identity under the LID.
func TestMigratePNToLIDKeepsLIDRows(t *testing.T) {
	ctx := context.Background()
	container, err := sqlstore.New(ctx, "sqlite3", "file:"+t.TempDir()+"/test.db?_foreign_keys=on", waLog.Noop)
	if err != nil {
		t.Fatal(err)
	}
	defer container.Close()
	device := container.NewDevice()
	own := types.NewJID("15550000001", types.DefaultUserServer)
	device.ID = &own
	device.Account = testAccount()
	if err = container.PutDevice(ctx, device); err != nil {
		t.Fatal(err)
	}
	pn, lid := types.NewJID("15550000002", types.DefaultUserServer), types.NewJID("200000000000002", types.HiddenUserServer)
	from, to := pn.SignalAddressUser()+":", lid.SignalAddressUser()+":"
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	// Device 1 has the same identity under both, 2 another one, 3 only the phone number.
	for address, identity := range map[string]byte{from + "1": 1, to + "1": 1, from + "2": 2, to + "2": 9, from + "3": 3} {
		must(device.Identities.PutIdentity(ctx, address, [32]byte{identity}))
	}
	for _, address := range []string{to + "1", to + "2"} {
		must(device.Sessions.PutSession(ctx, address, []byte("lid")))
	}
	for _, address := range []string{"1", "1_status", "1_pq", "2", "2_status", "2_pq", "3", "3_status", "4"} {
		must(device.Sessions.PutSession(ctx, from+address, []byte("pn")))
	}
	must(device.Sessions.MigratePNToLID(ctx, pn, lid))
	for address, want := range map[string]string{
		"1": "lid", "1_status": "pn", "1_pq": "pn", "2": "lid", "2_status": "", "2_pq": "", "3": "pn", "3_status": "pn", "4": "pn",
	} {
		if got, err := device.Sessions.GetSession(ctx, to+address); err != nil || string(got) != want {
			t.Errorf("session %s = %q, %v; want %q", address, got, err, want)
		}
		if left, err := device.Sessions.GetSession(ctx, from+address); err != nil || left != nil {
			t.Errorf("session %s left under the phone number: %q, %v", address, left, err)
		}
	}
	for address, identity := range map[string]byte{"1": 1, "2": 9, "3": 3} {
		if ok, err := device.Identities.IsTrustedIdentity(ctx, to+address, [32]byte{identity}); err != nil || !ok {
			t.Errorf("identity %s was replaced, %v", address, err)
		}
	}
}

func testAccount() *waAdv.ADVSignedDeviceIdentity {
	return &waAdv.ADVSignedDeviceIdentity{Details: []byte{1}, AccountSignature: make([]byte, 64), AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64)}
}
