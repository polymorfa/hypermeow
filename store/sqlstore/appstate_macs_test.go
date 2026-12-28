//go:build cgo

// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package sqlstore_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"testing"

	_ "github.com/mattn/go-sqlite3"

	"github.com/polymorfa/hypermeow/proto/waAdv"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/store/sqlstore"
	"github.com/polymorfa/hypermeow/types"
)

func testMAC(n uint32) []byte {
	mac := make([]byte, 32)
	binary.BigEndian.PutUint32(mac, n)
	return mac
}

func TestAppStateMutationMACsAreReplaced(t *testing.T) {
	ctx := context.Background()
	db, err := sql.Open("sqlite3", "file:"+t.Name()+"?mode=memory&cache=shared&_foreign_keys=on")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	container := sqlstore.NewWithDB(db, "sqlite3", nil)
	if err = container.Upgrade(ctx); err != nil {
		t.Fatal(err)
	}
	newState := func(user string) store.AppStateStore {
		t.Helper()
		device := container.NewDevice()
		jid := types.NewADJID(user, 0, 3)
		device.ID = &jid
		device.Account = &waAdv.ADVSignedDeviceIdentity{Details: []byte{1}, AccountSignature: make([]byte, 64), AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64)}
		if err := container.PutDevice(ctx, device); err != nil {
			t.Fatal(err)
		}
		if err := device.AppState.PutAppStateVersion(ctx, "regular", 1, [128]byte{1}); err != nil {
			t.Fatal(err)
		}
		return device.AppState
	}
	state, other := newState("100000000001"), newState("100000000002")
	put := func(state store.AppStateStore, version uint64, macs ...store.AppStateMutationMAC) {
		t.Helper()
		if err := state.PutAppStateMutationMACs(ctx, "regular", version, macs); err != nil {
			t.Fatal(err)
		}
	}
	want := func(state store.AppStateStore, index, value uint32) {
		t.Helper()
		got, err := state.GetAppStateMutationMAC(ctx, "regular", testMAC(index))
		if err != nil || !bytes.Equal(got, testMAC(value)) {
			t.Fatalf("index %d = %x, %v; want %d", index, got, err, value)
		}
	}
	rows := func(want int) {
		t.Helper()
		var got int
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM whatsmeow_app_state_mutation_macs").Scan(&got); err != nil || got != want {
			t.Fatalf("rows = %d, %v; want %d", got, err, want)
		}
	}

	put(other, 1, store.AppStateMutationMAC{IndexMAC: testMAC(1), ValueMAC: testMAC(99)})
	// Rows left by older releases go away with the next change.
	for version := 1; version <= 3; version++ {
		if _, err = db.ExecContext(ctx, "INSERT INTO whatsmeow_app_state_mutation_macs (jid, name, version, index_mac, value_mac) VALUES ($1, 'regular', $2, $3, $4)",
			types.NewADJID("100000000001", 0, 3), version, testMAC(1), testMAC(uint32(version))); err != nil {
			t.Fatal(err)
		}
	}
	rows(4)
	want(state, 1, 3)
	put(state, 4, store.AppStateMutationMAC{IndexMAC: testMAC(1), ValueMAC: testMAC(4)})
	rows(2)
	want(state, 1, 4)

	// A repeated index keeps its last value, and the same version can be stored again.
	repeated := []store.AppStateMutationMAC{
		{IndexMAC: testMAC(1), ValueMAC: testMAC(5)},
		{IndexMAC: testMAC(2), ValueMAC: testMAC(6)},
		{IndexMAC: testMAC(1), ValueMAC: testMAC(7)},
	}
	put(state, 5, repeated...)
	put(state, 5, repeated...)
	rows(3)
	want(state, 1, 7)
	want(state, 2, 6)
	want(other, 1, 99)

	// More than one batch, with an index repeated across batches.
	many := make([]store.AppStateMutationMAC, 0, 1001)
	for i := range uint32(1000) {
		many = append(many, store.AppStateMutationMAC{IndexMAC: testMAC(i + 1), ValueMAC: testMAC(i + 1000)})
	}
	many = append(many, store.AppStateMutationMAC{IndexMAC: testMAC(1), ValueMAC: testMAC(5000)})
	put(state, 6, many...)
	put(state, 7, many...)
	rows(1001)
	want(state, 1, 5000)
	want(state, 1000, 1999)
	want(other, 1, 99)
}
