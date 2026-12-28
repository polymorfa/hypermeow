// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"fmt"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	"github.com/polymorfa/libsignal-protocol-go/session"
	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waAdv"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/store/sqlstore"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

// BenchmarkPrepareMessageNode encrypts a message for devices that all have a
// session: the ordinary send, without a prekey request.
func BenchmarkPrepareMessageNode(b *testing.B) {
	ownLID := types.JID{User: "100000000000000", Device: 7, Server: types.HiddenUserServer}
	group := types.NewJID("120363000000000000", types.GroupServer)
	backends := map[string]func(*testing.B) *store.Device{
		"mem": func(*testing.B) *store.Device {
			device, _ := newSignalTestDevice(ownLID, &store.NoopStore{})
			return device
		},
		"sqlite": func(b *testing.B) *store.Device {
			ctx := context.Background()
			container, err := sqlstore.New(ctx, "sqlite3", "file:"+b.TempDir()+"/bench.db?_foreign_keys=on&_journal_mode=WAL&_synchronous=NORMAL", waLog.Noop)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = container.Close() })
			device := container.NewDevice()
			ownPN := types.JID{User: "15550000000", Device: 7, Server: types.DefaultUserServer}
			device.ID = &ownPN
			device.Account = &waAdv.ADVSignedDeviceIdentity{Details: []byte{1}, AccountSignature: make([]byte, 64), AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64)}
			if err = container.PutDevice(ctx, device); err != nil {
				b.Fatal(err)
			}
			return device
		},
	}
	for _, backend := range []string{"mem", "sqlite"} {
		for _, bench := range []struct {
			name           string
			to             types.JID
			users, devices int
		}{
			{"1to1-3devices", types.NewJID("200000000000000", types.HiddenUserServer), 1, 3},
			{"group-128devices", group, 64, 2},
		} {
			b.Run(backend+"/"+bench.name, func(b *testing.B) {
				ctx := context.Background()
				device := backends[backend](b)
				device.LID = ownLID
				cli := NewClient(device, waLog.Noop)
				participants := make([]types.JID, bench.users)
				for i := range participants {
					user := types.NewJID(fmt.Sprintf("2%014d", i), types.HiddenUserServer)
					participants[i] = user
					devices := make([]types.JID, bench.devices)
					for j := range devices {
						devices[j] = types.JID{User: user.User, Device: uint16(j), Server: types.HiddenUserServer}
						peer, _ := newSignalTestDevice(devices[j], &store.NoopStore{})
						builder := session.NewBuilderFromSignal(device, devices[j].SignalAddress(), pbSerializer)
						if err := builder.ProcessBundle(ctx, signalTestBundle(b, peer, uint32(j))); err != nil {
							b.Fatal(err)
						}
					}
					ensureMap(&cli.userDevicesCache)[user] = deviceCache{devices: devices}
				}
				message := &waE2E.Message{Conversation: proto.String("An ordinary message of a usual length.")}
				plaintext, dsmPlaintext, err := marshalMessage(bench.to, message)
				if err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				for b.Loop() {
					node, _, err := cli.prepareMessageNode(ctx, bench.to, "3EB0BENCH", message, participants, plaintext, dsmPlaintext, &MessageDebugTimings{}, nodeExtraParams{})
					if err != nil {
						b.Fatal(err)
					}
					list := node.GetChildByTag("participants")
					if len(list.GetChildren()) != bench.users*bench.devices {
						b.Fatal("a device was left out")
					}
				}
			})
		}
	}
}
