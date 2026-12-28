// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/polymorfa/libsignal-protocol-go/protocol"
	"github.com/polymorfa/libsignal-protocol-go/session"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waAdv"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waMsgTransport"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/store/sqlstore"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

// sessionScopes are the contexts of the pairwise session scopes, for a fanout
// and for the session itself.
var sessionScopes = map[string]struct{ fanout, session context.Context }{
	"classic": {context.Background(), context.Background()},
	"pq":      {withPQFanout(context.Background()), store.WithPQSession(context.Background())},
	"status":  {store.WithStatusSession(context.Background()), store.WithStatusSession(context.Background())},
}

// decryptAs decrypts an <enc> node of remote as the given device.
func decryptAs(device *store.Device, remote types.JID, enc waBinary.Node) (string, error) {
	ctx := context.Background()
	cipher := session.NewCipher(session.NewBuilderFromSignal(device, remote.SignalAddress(), pbSerializer), remote.SignalAddress())
	content := enc.Content.([]byte)
	var plaintext []byte
	if enc.Attrs["type"] == "pkmsg" {
		msg, err := protocol.NewPreKeySignalMessageFromBytes(content, pbSerializer.PreKeySignalMessage, pbSerializer.SignalMessage)
		if err != nil {
			return "", err
		}
		if plaintext, err = cipher.DecryptMessage(ctx, msg); err != nil {
			return "", err
		}
	} else {
		msg, err := protocol.NewSignalMessageFromBytes(content, pbSerializer.SignalMessage)
		if err != nil {
			return "", err
		}
		if plaintext, err = cipher.Decrypt(ctx, msg); err != nil {
			return "", err
		}
	}
	plaintext, err := unpadMessage(plaintext, 2)
	return string(plaintext), err
}

func (p *pqPeer) bundleNode(t *testing.T) waBinary.Node {
	t.Helper()
	return peerBundleNode(p.jid, p.device, p.preKey, mustKyberNode(t, "pqkey", p.key))
}

// startSession gives cli a session with the peer in the scope of ctx.
func (p *pqPeer) startSession(t *testing.T, cli *Client, ctx context.Context) {
	t.Helper()
	bundle, err := nodeToPreKeyBundle(uint32(p.jid.Device), p.bundleNode(t))
	if err != nil {
		t.Fatal(err)
	}
	if !store.IsPQSession(ctx) {
		bundle = classicBundle(bundle)
	}
	if err = cli.processBundleForScope(ctx, p.jid, bundle); err != nil {
		t.Fatal(err)
	}
}

// answerBundles answers prekey requests with the bundles of peers, and with an
// error when it has none of the requested ones.
func answerBundles(t *testing.T, node *waBinary.Node, peers ...*pqPeer) *waBinary.Node {
	t.Helper()
	var users []waBinary.Node
	for _, jid := range requestedPreKeys(node) {
		for _, peer := range peers {
			if peer.jid == jid {
				users = append(users, peer.bundleNode(t))
			}
		}
	}
	if len(users) == 0 {
		return iqError(node)
	}
	return iqResult(node, waBinary.Node{Tag: "list", Content: users})
}

// runDuring runs fn once: while a fanout waits for the prekeys of cold, or
// after it used the sessions that come before cold.
func runDuring(t *testing.T, cli *Client, used bool, cold types.JID, fn func(), peers ...*pqPeer) {
	t.Helper()
	var once sync.Once
	installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		if !used && slices.Contains(requestedPreKeys(node), cold) {
			once.Do(fn)
		}
		return answerBundles(t, node, peers...)
	})
	if used {
		cli.Log = &warnHook{Logger: waLog.Noop, prefix: "Failed to encrypt", fn: fn}
	}
}

// An identity change while a fanout is open: the deleted session and identity
// do not come back, and the device gets the message on a new session.
func TestFanoutAfterIdentityChange(t *testing.T) {
	warm, cold := lidDevice("200000000000000", 2), lidDevice("300000000000000", 3)
	for name, scope := range sessionScopes {
		for when, used := range map[string]bool{"before use": false, "after use": true} {
			t.Run(name+" "+when, func(t *testing.T) {
				cli, mem, _ := newPQChatClient(t, true)
				newPQPeer(t, warm, true).startSession(t, cli, scope.session)
				old := mem.identities[warm.SignalAddress().String()]
				reinstalled := newPQPeer(t, warm, true)
				ran := false
				runDuring(t, cli, used, cold, func() {
					ran = true
					cli.handleEncryptNotification(context.Background(), &waBinary.Node{
						Tag: "notification", Attrs: waBinary.Attrs{"from": warm.ToNonAD()}, Content: []waBinary.Node{{Tag: "identity"}},
					})
					if len(mem.sessions) != 0 || len(mem.identities) != 0 {
						t.Errorf("left after the identity change: %v", mem.sessionAddresses())
					}
				}, reinstalled)
				nodes, _, err := cli.encryptMessageForDevices(scope.fanout, []types.JID{warm, cold}, "3EB0S1", []byte("sent"), nil, waBinary.Attrs{})
				if err != nil || !ran {
					t.Fatalf("identity changed = %v, %v", ran, err)
				}
				if identity := mem.identities[warm.SignalAddress().String()]; identity == old || identity != *reinstalled.device.IdentityKey.Pub {
					t.Fatal("the old identity came back")
				}
				if got, err := decryptAs(reinstalled.device, cli.getOwnLID(), encFor(t, nodes, warm)); err != nil || got != "sent" {
					t.Fatalf("device read %q, %v", got, err)
				}
			})
		}
	}
}

// newSQLTestDevice returns a device with the identity of id in a new sqlite store.
func newSQLTestDevice(t *testing.T, pn, lid types.JID) *store.Device {
	t.Helper()
	ctx := context.Background()
	container, err := sqlstore.New(ctx, "sqlite3", "file:"+t.TempDir()+"/test.db?_foreign_keys=on", waLog.Noop)
	if err != nil && strings.Contains(err.Error(), "requires cgo") {
		t.Skip(err)
	} else if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = container.Close() })
	device := container.NewDevice()
	device.ID, device.LID = &pn, lid
	device.Account = &waAdv.ADVSignedDeviceIdentity{Details: []byte{1}, AccountSignature: make([]byte, 64), AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64)}
	if err = container.PutDevice(ctx, device); err != nil {
		t.Fatal(err)
	}
	return device
}

// The sessions of a phone number move to its LID while a fanout is open, and a
// retry uses them there: the peer can read every ciphertext, and nothing is
// stored under the phone number again.
func TestFanoutDuringMigrationToLID(t *testing.T) {
	ctx := context.Background()
	pn, lid, cold := pnDevice("15550000002", 2), lidDevice("200000000000002", 2), lidDevice("300000000000000", 3)
	for name, test := range map[string]struct {
		to          types.JID
		used, retry bool
	}{
		"phone number before use":           {pn, false, true},
		"phone number after use":            {pn, true, true},
		"phone number before use, no retry": {pn, false, false},
		"phone number after use, no retry":  {pn, true, false},
		"LID before use":                    {lid, false, true},
		"LID before use, no retry":          {lid, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			device := newSQLTestDevice(t, pnDevice("15550000001", 7), lidDevice("100000000000001", 7))
			cli := NewClient(device, waLog.Noop)
			peer := newPQPeer(t, pn, true)
			peer.startSession(t, cli, ctx)
			migrated := false
			var sent []waBinary.Node
			use := func(text string) {
				node, _, err := cli.encryptMessageForDevice(ctx, []byte(text), lid, nil, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				sent = append(sent, *node)
			}
			runDuring(t, cli, test.used, cold, func() {
				if err := device.LIDs.PutLIDMapping(ctx, lid.ToNonAD(), pn.ToNonAD()); err != nil {
					t.Error(err)
				}
				cli.migrateSessionStore(ctx, pn, lid)
				migrated = true
				if test.retry {
					use("retried")
				}
			})
			nodes, _, err := cli.encryptMessageForDevices(ctx, []types.JID{test.to, cold}, "3EB0S1", []byte("sent"), nil, waBinary.Attrs{})
			if err != nil || !migrated {
				t.Fatalf("migrated = %v, %v", migrated, err)
			}
			sent = append(sent, encFor(t, nodes, test.to))
			use("next")
			for i, enc := range sent {
				if _, err := decryptAs(peer.device, cli.getOwnLID(), enc); err != nil {
					t.Fatalf("peer could not read message %d: %v", i, err)
				}
			}
			if left, err := device.ContainsSession(ctx, pn.SignalAddress()); err != nil || left {
				t.Fatalf("session under the phone number = %v, %v", left, err)
			}
		})
	}
}

// Fanouts to a phone number while its sessions move to the LID: the peer can
// read every ciphertext.
func TestConcurrentFanoutsDuringMigrationToLID(t *testing.T) {
	const senders, rounds = 3, 15
	ctx := context.Background()
	pn, lid := pnDevice("15550000002", 2), lidDevice("200000000000002", 2)
	device := newSQLTestDevice(t, pnDevice("15550000001", 7), lidDevice("100000000000001", 7))
	cli := NewClient(device, waLog.Noop)
	peer := newPQPeer(t, pn, true)
	peer.startSession(t, cli, ctx)
	// A fanout that starts right before the migration asks the server for the LID.
	installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		return usyncResult(node, waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": pn.ToNonAD()}, Content: []waBinary.Node{
			{Tag: "lid", Attrs: waBinary.Attrs{"val": lid.ToNonAD()}},
		}})
	})
	sent := make(chan waBinary.Node, senders*rounds)
	var wg sync.WaitGroup
	for range senders {
		wg.Go(func() {
			for range rounds {
				nodes, _, err := cli.encryptMessageForDevices(ctx, []types.JID{pn}, "3EB0S1", []byte("sent"), nil, waBinary.Attrs{})
				if err != nil || len(nodes) != 1 {
					t.Errorf("%d nodes, %v", len(nodes), err)
					return
				}
				sent <- nodes[0].GetChildByTag("enc")
			}
		})
	}
	wg.Go(func() {
		for len(sent) < senders*rounds/3 && !t.Failed() {
			runtime.Gosched()
		}
		if err := device.LIDs.PutLIDMapping(ctx, lid.ToNonAD(), pn.ToNonAD()); err != nil {
			t.Error(err)
		}
		cli.migrateSessionStore(ctx, pn, lid)
	})
	wg.Wait()
	close(sent)
	unreadable := 0
	for enc := range sent {
		if _, err := decryptAs(peer.device, cli.getOwnLID(), enc); err != nil {
			unreadable++
		}
	}
	if unreadable != 0 {
		t.Fatalf("%d messages unreadable", unreadable)
	}
	if left, err := device.ContainsSession(ctx, pn.SignalAddress()); err != nil || left {
		t.Fatalf("session under the phone number = %v, %v", left, err)
	}
}

// A context with its own session scope: a session of that scope that changed
// after the fanout used it is used again, not twice in the same state.
func TestFanoutTracksSessionsOfInheritedScope(t *testing.T) {
	ctx := store.WithStatusSession(context.Background())
	warm, cold := lidDevice("200000000000000", 2), lidDevice("300000000000000", 3)
	payload := &waMsgTransport.MessageTransport_Payload{ApplicationPayload: &waCommon.SubProtocol{Payload: []byte("v3")}}
	for name, v3 := range map[string]bool{"v2": false, "v3": true} {
		t.Run(name, func(t *testing.T) {
			cli, _, _ := newPQChatClient(t, true)
			peer := newPQPeer(t, warm, true)
			peer.startSession(t, cli, ctx)
			var requested []types.JID
			installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
				requested = append(requested, requestedPreKeys(node)...)
				return iqError(node)
			})
			encrypt := func() (node *waBinary.Node) {
				var err error
				if v3 {
					node, err = cli.encryptMessageForDeviceV3(ctx, payload, nil, nil, warm, nil, waBinary.Attrs{})
				} else {
					node, _, err = cli.encryptMessageForDevice(ctx, []byte("sent"), warm, nil, nil, nil)
				}
				if err != nil {
					t.Error(err)
				}
				return
			}
			var other *waBinary.Node
			cli.Log = &warnHook{Logger: waLog.Noop, prefix: "Failed to encrypt", fn: func() { other = encrypt() }}
			var nodes []waBinary.Node
			var err error
			if v3 {
				nodes, err = cli.encryptMessageForDevicesV3(ctx, []types.JID{warm, cold}, cli.getOwnLID(), "3EB0S1", payload, nil, nil, waBinary.Attrs{})
			} else {
				nodes, _, err = cli.encryptMessageForDevices(ctx, []types.JID{warm, cold}, "3EB0S1", []byte("sent"), nil, waBinary.Attrs{})
			}
			if err != nil || other == nil {
				t.Fatalf("other use = %v, %v", other != nil, err)
			}
			if slices.Contains(requested, warm) {
				t.Fatal("prekeys were requested for a device with a session")
			}
			seen := make(map[uint32]bool)
			for _, enc := range []waBinary.Node{*other, encFor(t, nodes, warm), *encrypt()} {
				msg, err := protocol.NewPreKeySignalMessageFromBytes(enc.Content.([]byte), pbSerializer.PreKeySignalMessage, pbSerializer.SignalMessage)
				if err != nil {
					t.Fatal(err)
				}
				seen[msg.WhisperMessage().Counter()] = true
			}
			if len(seen) != 3 {
				t.Fatalf("message counters = %v, want 3 different ones", seen)
			}
		})
	}
}

// A stored session that can not be read is replaced, not selected.
func TestFanoutWithUnreadableSession(t *testing.T) {
	warm := lidDevice("200000000000000", 2)
	address := warm.SignalAddress().String()
	for name, classic := range map[string]bool{"with a classic session": true, "without a session": false} {
		t.Run(name, func(t *testing.T) {
			cli, mem, _ := newPQChatClient(t, true)
			peer := newPQPeer(t, warm, true)
			if classic {
				peer.startSession(t, cli, context.Background())
			}
			mem.sessions[store.PQSessionAddress(address)] = []byte{0xff, 0xff, 0xff}
			sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node { return answerBundles(t, node, peer) })
			nodes, _, err := cli.encryptMessageForDevices(withPQFanout(context.Background()), []types.JID{warm}, "3EB0S1", []byte("sent"), nil, waBinary.Attrs{})
			if err != nil {
				t.Fatal(err)
			}
			enc := encFor(t, nodes, warm)
			if got, err := decryptAs(peer.device, cli.getOwnLID(), enc); err != nil || got != "sent" {
				t.Fatalf("peer read %q, %v", got, err)
			}
			if isPQ := enc.Attrs["session_type"] == "pq"; isPQ == classic || classic != (len(sent.iqs()) == 0) {
				t.Fatalf("enc attrs = %v after %d requests", enc.Attrs, len(sent.iqs()))
			}
		})
	}
	t.Run("classic", func(t *testing.T) {
		cli, mem, _ := newPQChatClient(t, false)
		peer := newPQPeer(t, warm, true)
		mem.sessions[address] = []byte{0xff, 0xff, 0xff}
		installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node { return answerBundles(t, node, peer) })
		nodes, _, err := cli.encryptMessageForDevices(context.Background(), []types.JID{warm}, "3EB0S1", []byte("sent"), nil, waBinary.Attrs{})
		if err != nil {
			t.Fatal(err)
		}
		if got, err := decryptAs(peer.device, cli.getOwnLID(), encFor(t, nodes, warm)); err != nil || got != "sent" {
			t.Fatalf("peer read %q, %v", got, err)
		}
	})
}

// A V3 fanout keeps a session that exists by the time it has the prekeys.
func TestFanoutV3KeepsSessionStartedBeforeBundle(t *testing.T) {
	ctx := context.Background()
	payload := &waMsgTransport.MessageTransport_Payload{ApplicationPayload: &waCommon.SubProtocol{Payload: []byte("v3")}}
	fanout := func(t *testing.T, st *sendSessionTest, devices ...types.JID) []waBinary.Node {
		t.Helper()
		nodes, err := st.cli.encryptMessageForDevicesV3(ctx, devices, st.own, "3EB0S1", payload, nil, nil, waBinary.Attrs{})
		if err != nil {
			t.Fatal(err)
		}
		if len(nodes) != len(devices) {
			t.Fatalf("%d nodes for %d devices", len(nodes), len(devices))
		}
		return nodes
	}
	t.Run("started by the peer", func(t *testing.T) {
		st := newSendSessionTest(t, types.MessengerServer)
		peer := newSignalTestPeer(t, st.cli.Store, st.cold)
		_, content := peer.encrypt(t, "hello")
		st.duringPreKeyFetch(t, func() {
			cipher := session.NewCipher(session.NewBuilderFromSignal(st.cli.Store, st.cold.SignalAddress(), pbSerializer), st.cold.SignalAddress())
			msg, err := protocol.NewPreKeySignalMessageFromBytes(content, pbSerializer.PreKeySignalMessage, pbSerializer.SignalMessage)
			if err != nil {
				t.Error(err)
			} else if _, err = cipher.DecryptMessage(ctx, msg); err != nil {
				t.Error(err)
			}
		})
		if enc := fanout(t, st, st.cold)[0].GetChildByTag("enc"); enc.Attrs["type"] != "msg" {
			t.Fatalf("enc type = %v, want msg on the peer's session", enc.Attrs["type"])
		}
	})
	t.Run("same device twice", func(t *testing.T) {
		st := newSendSessionTest(t, types.MessengerServer)
		peer, _ := newSignalTestDevice(st.cold, &store.NoopStore{})
		preKey, _ := peer.PreKeys.GenOnePreKey(ctx)
		installIQResponder(t, st.cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{Tag: "list", Content: []waBinary.Node{peerBundleNode(st.cold, peer, preKey, nil)}})
		})
		st.peer = peer
		for i, node := range fanout(t, st, st.cold, st.cold) {
			if _, err := st.open(node.GetChildByTag("enc")); err != nil {
				t.Fatalf("peer could not read message %d: %v", i, err)
			}
		}
	})
}

// A store that fails while a fanout reads a session again fails the send; a
// device that can not be encrypted for is left out.
func TestFanoutReturnsStoreErrors(t *testing.T) {
	ctx := context.Background()
	broken := errors.New("database is closed")
	payload := &waMsgTransport.MessageTransport_Payload{ApplicationPayload: &waCommon.SubProtocol{Payload: []byte("v3")}}
	for name, v3 := range map[string]bool{"v2": false, "v3": true} {
		t.Run(name, func(t *testing.T) {
			st := newSendSessionTest(t, types.HiddenUserServer)
			mem := st.cli.Store.Sessions.(*memSignalStore)
			st.duringPreKeyFetch(t, func() {
				// Another use of the session: the fanout has to read it again.
				if _, _, err := st.cli.encryptMessageForDevice(ctx, []byte("retried"), st.warm, nil, nil, nil); err != nil {
					t.Error(err)
				}
				mem.lock.Lock()
				mem.loadErr = broken
				mem.lock.Unlock()
			})
			var nodes []waBinary.Node
			var err error
			if v3 {
				nodes, err = st.cli.encryptMessageForDevicesV3(ctx, []types.JID{st.warm, st.cold}, st.own, "3EB0S1", payload, nil, nil, waBinary.Attrs{})
			} else {
				nodes, _, err = st.cli.encryptMessageForDevices(ctx, []types.JID{st.warm, st.cold}, "3EB0S1", []byte("sent"), nil, waBinary.Attrs{})
			}
			if !errors.Is(err, broken) {
				t.Fatalf("%d nodes, %v; want the store error", len(nodes), err)
			}
		})
	}
}

// A fanout without devices leaves the session cache of its caller open.
func TestEmptyFanoutKeepsOuterSessionCache(t *testing.T) {
	ctx := context.Background()
	st := newSendSessionTest(t, types.HiddenUserServer)
	mem := st.cli.Store.Sessions.(*memSignalStore)
	address := st.warm.SignalAddress().String()
	stored := bytes.Clone(mem.sessions[address])
	_, cached, err := st.cli.Store.WithCachedSessions(ctx, []string{address})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = st.cli.encryptMessageForDevice(cached, []byte("sent"), st.warm, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err = st.cli.encryptMessageForDevices(cached, []types.JID{st.own}, "3EB0S1", []byte("sent"), nil, waBinary.Attrs{}); err != nil {
		t.Fatal(err)
	}
	if _, err = st.cli.encryptMessageForDevicesV3(cached, []types.JID{st.own}, st.own, "3EB0S1", nil, nil, nil, waBinary.Attrs{}); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(mem.sessions[address], stored) {
		t.Fatal("a fanout without devices stored the sessions of its caller")
	}
	if err = st.cli.Store.PutCachedSessions(cached); err != nil || bytes.Equal(mem.sessions[address], stored) {
		t.Fatalf("the caller could not store its sessions: %v", err)
	}
}
