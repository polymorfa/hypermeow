//go:build cgo

// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package sqlstore_test

import (
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/polymorfa/libsignal-protocol-go/ecc"
	groupRecord "github.com/polymorfa/libsignal-protocol-go/groups/state/record"

	"github.com/polymorfa/hypermeow/proto/waAdv"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/store/sqlstore"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

// Everything moves to the LID and replaces what is there, but sender keys keep
// the states of both. TestMigrationKeepsBothSessions covers sessions under both.
func TestMigratePNToLIDMergesRows(t *testing.T) {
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
	for _, address := range []string{"1", "1_status", "2_pq", "3"} {
		must(device.Sessions.PutSession(ctx, from+address, []byte(address)))
	}
	// Each number is an iteration, and its tens are the key ID.
	senderKey := func(ids ...uint32) []byte {
		serializer := store.SignalProtobufSerializer
		key := groupRecord.NewSenderKey(serializer.SenderKeyRecord, serializer.SenderKeyState)
		for _, id := range slices.Backward(ids) { // the last one added comes first
			key.AddSenderKeyState(id/10, id, make([]byte, 32), ecc.NewDjbECPublicKey([32]byte{1}))
		}
		return key.Serialize()
	}
	must(device.SenderKeys.PutSenderKey(ctx, "both", from+"1", senderKey(11, 21, 31, 41)))
	must(device.SenderKeys.PutSenderKey(ctx, "both", to+"1", senderKey(51, 61)))
	must(device.SenderKeys.PutSenderKey(ctx, "same key", from+"1", senderKey(61)))
	must(device.SenderKeys.PutSenderKey(ctx, "same key", to+"1", senderKey(65, 71)))
	must(device.SenderKeys.PutSenderKey(ctx, "phone number", from+"1", senderKey(31)))
	must(device.SenderKeys.PutSenderKey(ctx, "LID", to+"1", senderKey(41)))
	must(device.SenderKeys.PutSenderKey(ctx, "unreadable", from+"1", senderKey(51)))
	must(device.SenderKeys.PutSenderKey(ctx, "unreadable", to+"1", []byte("?")))

	must(device.Sessions.MigratePNToLID(ctx, pn, lid))
	for _, address := range []string{"1", "1_status", "2_pq", "3"} {
		if got, err := device.Sessions.GetSession(ctx, to+address); err != nil || string(got) != address {
			t.Errorf("session %s = %q, %v", address, got, err)
		}
		if left, err := device.Sessions.GetSession(ctx, from+address); err != nil || left != nil {
			t.Errorf("session %s left under the phone number: %q, %v", address, left, err)
		}
	}
	for group, want := range map[string][]byte{
		"both": senderKey(11, 21, 31, 41, 51), "phone number": senderKey(31), "LID": senderKey(41), "same key": senderKey(61, 71), "unreadable": senderKey(51),
	} {
		if got, err := device.SenderKeys.GetSenderKey(ctx, group, to+"1"); err != nil || !bytes.Equal(got, want) {
			t.Errorf("sender key %q = %s, %v; want %s", group, got, err, want)
		}
	}
	for address, identity := range map[string]byte{"1": 1, "2": 2, "3": 3} {
		if ok, err := device.Identities.IsTrustedIdentity(ctx, to+address, [32]byte{identity}); err != nil || !ok {
			t.Errorf("identity of %s trusted = %v, %v", address, ok, err)
		}
		if ok, err := device.Identities.IsTrustedIdentity(ctx, to+address, [32]byte{100}); err != nil || ok {
			t.Errorf("another identity of %s trusted = %v, %v", address, ok, err)
		}
	}
}

func testAccount() *waAdv.ADVSignedDeviceIdentity {
	return &waAdv.ADVSignedDeviceIdentity{Details: []byte{1}, AccountSignature: make([]byte, 64), AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64)}
}
