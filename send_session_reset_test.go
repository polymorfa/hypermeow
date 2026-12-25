// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/proto/waMsgApplication"
	"github.com/polymorfa/hypermeow/proto/waMsgTransport"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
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

// A message to a single device leaves right after it was encrypted. Its session
// is stored first, also when the context of the caller holds a session cache.
func TestDirectSendStoresItsSession(t *testing.T) {
	retry := func(t *testing.T, st *sendSessionTest, ctx context.Context, wa *waE2E.Message, fb *waMsgApplication.MessageApplication) waBinary.Node {
		t.Helper()
		chat := st.warm.ToNonAD()
		if err := st.cli.addRecentMessage(ctx, chat, "3EB0R1", wa, fb); err != nil {
			t.Fatal(err)
		}
		sent := installIQResponder(t, st.cli, nil)
		receipt := &events.Receipt{MessageSource: types.MessageSource{Chat: chat, Sender: st.warm}, MessageIDs: []types.MessageID{"3EB0R1"}}
		if err := st.cli.handleRetryReceipt(ctx, receipt, &waBinary.Node{
			Tag: "receipt", Attrs: waBinary.Attrs{"from": st.warm, "id": "3EB0R1", "type": "retry"},
			Content: []waBinary.Node{{Tag: "retry", Attrs: waBinary.Attrs{"count": "1", "id": "3EB0R1", "t": "1700000100", "v": "1"}}},
		}); err != nil {
			t.Fatal(err)
		}
		return sent.nodes[len(sent.nodes)-1].GetChildByTag("enc")
	}
	text := &waE2E.Message{Conversation: new("text")}
	for name, send := range map[string]func(*testing.T, *sendSessionTest, context.Context) waBinary.Node{
		"peer message": func(t *testing.T, st *sendSessionTest, ctx context.Context) waBinary.Node {
			node, err := st.cli.preparePeerMessageNode(ctx, st.warm, "3EB0P1", text, &MessageDebugTimings{})
			if err != nil {
				t.Fatal(err)
			}
			return node.GetChildByTag("enc")
		},
		"retry": func(t *testing.T, st *sendSessionTest, ctx context.Context) waBinary.Node {
			return retry(t, st, ctx, text, nil)
		},
		"Messenger retry": func(t *testing.T, st *sendSessionTest, ctx context.Context) waBinary.Node {
			return retry(t, st, ctx, nil, &waMsgApplication.MessageApplication{})
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			st := newSendSessionTest(t, types.HiddenUserServer)
			_, cached, err := st.cli.Store.WithCachedSessions(ctx, []string{st.warm.SignalAddress().String()})
			if err != nil {
				t.Fatal(err)
			}
			for i, sendCtx := range []context.Context{cached, ctx, cached, ctx} {
				if _, err := st.open(send(t, st, sendCtx)); err != nil {
					t.Fatalf("peer could not read message %d: %v", i, err)
				}
			}
			if err = st.cli.Store.PutCachedSessions(cached); err != nil {
				t.Fatal(err)
			}
			if _, err := st.open(send(t, st, ctx)); err != nil {
				t.Fatalf("peer could not read a message after the cache was stored: %v", err)
			}
		})
	}
}

// After another use of the sessions the fanout reads them again. A PQ session
// that can not be read does not hide the classic one then either.
func TestFanoutReadsUnreadableSessionAgain(t *testing.T) {
	warm, cold := lidDevice("200000000000000", 2), lidDevice("300000000000000", 3)
	for name, classic := range map[string]bool{"with a classic session": true, "without a session": false} {
		t.Run(name, func(t *testing.T) {
			cli, mem, _ := newPQChatClient(t, true)
			peer := newPQPeer(t, warm, true)
			if classic {
				peer.startSession(t, cli, context.Background())
			}
			mem.sessions[store.PQSessionAddress(warm.SignalAddress().String())] = []byte{0xff, 0xff, 0xff}
			var requested []types.JID
			var once sync.Once
			installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
				requested = append(requested, requestedPreKeys(node)...)
				once.Do(func() { cli.migrateSessionStore(context.Background(), pnDevice("15550000002", 2), warm) })
				return answerBundles(t, node, peer)
			})
			nodes, err := fanouts["v2"](withPQFanout(context.Background()), cli, warm, cold)
			if err != nil {
				t.Fatal(err)
			}
			enc := encFor(t, nodes, warm)
			if got, err := decryptAs(peer.device, cli.getOwnLID(), enc); err != nil || got != "sent" {
				t.Fatalf("peer read %q, %v", got, err)
			}
			if isPQ := enc.Attrs["session_type"] == "pq"; isPQ == classic || slices.Contains(requested, warm) == classic {
				t.Fatalf("enc attrs = %v after requests for %v", enc.Attrs, requested)
			}
		})
	}
}

// The same for the only session of a device: it is replaced.
func TestFanoutReplacesSessionThatBecameUnreadable(t *testing.T) {
	for name, fanout := range fanouts {
		t.Run(name, func(t *testing.T) {
			warm, cold := lidDevice("200000000000000", 2), lidDevice("300000000000000", 3)
			cli, mem, _ := newPQChatClient(t, false)
			newPQPeer(t, warm, true).startSession(t, cli, context.Background())
			peer := newPQPeer(t, warm, true)
			runDuring(t, cli, false, cold, func() {
				mem.sessions[warm.SignalAddress().String()] = []byte{0xff, 0xff, 0xff}
				cli.migrateSessionStore(context.Background(), pnDevice("15550000002", 2), warm)
			}, peer)
			nodes, err := fanout(context.Background(), cli, warm, cold)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = decryptAs(peer.device, cli.getOwnLID(), encFor(t, nodes, warm)); err != nil {
				t.Fatalf("peer could not read the message: %v", err)
			}
		})
	}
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
