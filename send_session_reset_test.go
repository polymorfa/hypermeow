// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"testing"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waMsgTransport"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

// identityChanged delivers the notification of an identity change of jid.
func identityChanged(cli *Client, jid types.JID) {
	cli.handleEncryptNotification(context.Background(), &waBinary.Node{
		Tag: "notification", Attrs: waBinary.Attrs{"from": jid.ToNonAD()}, Content: []waBinary.Node{{Tag: "identity"}},
	})
}

// fanoutFunc encrypts "sent" for devices with one of the two fanouts.
type fanoutFunc func(ctx context.Context, cli *Client, devices ...types.JID) ([]waBinary.Node, error)

var fanouts = map[string]fanoutFunc{
	"v2": func(ctx context.Context, cli *Client, devices ...types.JID) ([]waBinary.Node, error) {
		nodes, _, err := cli.encryptMessageForDevices(ctx, devices, "3EB0S1", []byte("sent"), nil, waBinary.Attrs{})
		return nodes, err
	},
	"v3": func(ctx context.Context, cli *Client, devices ...types.JID) ([]waBinary.Node, error) {
		payload := &waMsgTransport.MessageTransport_Payload{ApplicationPayload: &waCommon.SubProtocol{Payload: []byte("v3")}}
		return cli.encryptMessageForDevicesV3(ctx, devices, cli.getOwnLID(), "3EB0S1", payload, nil, nil, waBinary.Attrs{})
	},
}

type failingDeletionStore struct {
	*memSignalStore
	err error
}

func (s *failingDeletionStore) DeleteAllSessions(ctx context.Context, user string) error {
	if s.err != nil {
		return s.err
	}
	return s.memSignalStore.DeleteAllSessions(ctx, user)
}

// A session that survives an identity change is not used. Once the store works
// again it is deleted, and the device gets the message on a new session.
func TestFanoutAfterFailedIdentityChange(t *testing.T) {
	warm := lidDevice("200000000000000", 2)
	for name, scope := range sessionScopes {
		t.Run(name, func(t *testing.T) {
			cli, mem, _ := newPQChatClient(t, true)
			newPQPeer(t, warm, true).startSession(t, cli, scope.session)
			sessions := &failingDeletionStore{mem, errors.New("database is locked")}
			cli.Store.Sessions = sessions
			reinstalled := newPQPeer(t, warm, true)
			installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node { return answerBundles(t, node, reinstalled) })
			identityChanged(cli, warm)
			if nodes, err := fanouts["v2"](scope.fanout, cli, warm); !errors.Is(err, store.ErrSessionCacheInvalidated) {
				t.Fatalf("%d nodes, %v; want an error", len(nodes), err)
			}
			sessions.err = nil
			nodes, err := fanouts["v2"](scope.fanout, cli, warm)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := decryptAs(reinstalled.device, cli.getOwnLID(), encFor(t, nodes, warm)); err != nil || got != "sent" {
				t.Fatalf("device read %q, %v", got, err)
			}
		})
	}
}

// A transaction holds the identity cache of the store, which session work under
// the session lock may wait for. Changing the sessions of a user in a
// transaction returns an error instead of waiting for the session lock.
func TestUserSessionChangesInTransaction(t *testing.T) {
	ctx := context.Background()
	pn, lid := pnDevice("15550000002", 2), lidDevice("200000000000002", 2)
	for name, change := range map[string]func(context.Context, *store.Device) error{
		"migration": func(ctx context.Context, device *store.Device) error { return device.MigratePNToLID(ctx, pn, lid) },
		"deletion": func(ctx context.Context, device *store.Device) error {
			return device.DeleteUserIdentitiesAndSessions(ctx, lid.SignalAddressUser())
		},
	} {
		t.Run(name, func(t *testing.T) {
			device := newSQLTestDevice(t, pnDevice("15550000001", 7), lidDevice("100000000000001", 7))
			cli := NewClient(device, waLog.Noop)
			newPQPeer(t, pn, true).startSession(t, cli, ctx)
			locked, done := make(chan struct{}), make(chan error, 2)
			go func() {
				done <- device.EventBuffer.DoDecryptionTxn(ctx, func(tx context.Context) error {
					go func() {
						done <- device.WithSessionStateLock(ctx, func(ctx context.Context) error {
							close(locked)
							_, err := device.Identities.IsTrustedIdentity(ctx, lid.SignalAddress().String(), [32]byte{1})
							return err
						})
					}()
					<-locked
					if err := change(tx, device); err == nil {
						t.Error("the change was accepted in a transaction")
					}
					return nil
				})
			}()
			for range 2 {
				select {
				case err := <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("the change and other session work wait for each other")
				}
			}
			if found, err := device.ContainsSession(ctx, pn.SignalAddress()); err != nil || !found {
				t.Fatalf("session found = %v, %v", found, err)
			}
		})
	}
}
