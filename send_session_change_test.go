// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/polymorfa/libsignal-protocol-go/protocol"
	"github.com/polymorfa/libsignal-protocol-go/session"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waMsgTransport"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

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
