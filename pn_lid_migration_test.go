//go:build cgo

// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"database/sql"
	"testing"

	_ "github.com/mattn/go-sqlite3"

	"github.com/polymorfa/hypermeow/proto/waAdv"
	"github.com/polymorfa/hypermeow/store/sqlstore"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

// What is under the LID after a migration has to work with the identity that is there.
func TestMigratedSessionsMatchTheirIdentity(t *testing.T) {
	pn, lid := types.NewJID("555", types.DefaultUserServer), types.NewJID("9555", types.HiddenUserServer)
	pnAddress, lidAddress := pn.SignalAddress().String(), lid.SignalAddress().String()
	for _, test := range []struct {
		name                    string
		lidSession, lidIdentity bool
		pnSession, pnIdentity   bool
		wantSession             bool
	}{
		{"both under both", true, true, true, true, true},
		{"LID session without identity", true, false, true, true, true},
		{"LID session without identity, phone number without session", true, false, false, true, true},
		{"LID identity, phone number session without identity", false, true, true, false, false},
		{"only the phone number", false, false, true, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := t.Context()
			db, err := sql.Open("sqlite3", ":memory:?_foreign_keys=on")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			db.SetMaxOpenConns(1)
			container := sqlstore.NewWithDB(db, "sqlite3", nil)
			if err = container.Upgrade(ctx); err != nil {
				t.Fatal(err)
			}
			device := container.NewDevice()
			device.ID = &types.JID{User: "111", Device: 7, Server: types.DefaultUserServer}
			device.LID = types.JID{User: "8111", Device: 7, Server: types.HiddenUserServer}
			device.Account = &waAdv.ADVSignedDeviceIdentity{
				Details: []byte{1}, AccountSignature: make([]byte, 64),
				AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
			}
			if err = device.Save(ctx); err != nil {
				t.Fatal(err)
			}
			cli := NewClient(device, waLog.Noop)
			// the contact has another identity under each address
			for _, address := range []types.JID{lid, pn} {
				peer := newPQPeer(t, lid, false)
				bundle, err := nodeToPreKeyBundle(0, peerBundleNode(address, peer.device, peer.preKey, nil))
				if err != nil {
					t.Fatal(err)
				}
				if _, _, err = cli.encryptMessageForDevice(ctx, []byte("before"), address, bundle, nil, nil); err != nil {
					t.Fatal(err)
				}
			}
			for _, missing := range []struct {
				isThere bool
				remove  func() error
			}{
				{test.lidSession, func() error { return device.Sessions.DeleteSession(ctx, lidAddress) }},
				{test.lidIdentity, func() error { return device.Identities.DeleteIdentity(ctx, lidAddress) }},
				{test.pnSession, func() error { return device.Sessions.DeleteSession(ctx, pnAddress) }},
				{test.pnIdentity, func() error { return device.Identities.DeleteIdentity(ctx, pnAddress) }},
			} {
				if !missing.isThere {
					if err = missing.remove(); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err = device.Sessions.MigratePNToLID(ctx, pn, lid); err != nil {
				t.Fatal(err)
			}
			hasSession, err := device.Sessions.HasSession(ctx, lidAddress)
			if err != nil {
				t.Fatal(err)
			}
			if hasSession != test.wantSession {
				t.Errorf("has a session under the LID: %v, want %v", hasSession, test.wantSession)
			}
			if !hasSession {
				return
			}
			if _, _, err = cli.encryptMessageForDevice(ctx, []byte("after"), lid, nil, nil, nil); err != nil {
				t.Errorf("the session doesn't work: %v", err)
			}
		})
	}
}
