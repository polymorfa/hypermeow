// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/polymorfa/libsignal-protocol-go/protocol"
	"github.com/polymorfa/libsignal-protocol-go/session"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waMsgTransport"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

// sendSessionTest is a client with a session for one peer device. cold has no
// session, so a fanout to both waits for a prekey request before it encrypts.
type sendSessionTest struct {
	cli      *Client
	own      types.JID
	warm     types.JID
	cold     types.JID
	peer     *store.Device
	received []string
	failed   int
}

func newSendSessionTest(t *testing.T, server string) *sendSessionTest {
	t.Helper()
	st := &sendSessionTest{
		own:  types.JID{User: "100000000000000", Device: 7, Server: server},
		warm: types.JID{User: "200000000000000", Device: 2, Server: server},
		cold: types.JID{User: "300000000000000", Device: 3, Server: server},
	}
	device, _ := newSignalTestDevice(st.own, &store.NoopStore{})
	device.LID = st.own
	st.cli = NewClient(device, waLog.Noop)
	st.cli.SynchronousAck = true
	st.cli.AddEventHandler(func(evt any) {
		switch e := evt.(type) {
		case *events.Message:
			st.received = append(st.received, e.Message.GetConversation())
		case *events.UndecryptableMessage:
			st.failed++
		}
	})
	st.peer, _ = newSignalTestDevice(st.warm, &store.NoopStore{})
	builder := session.NewBuilderFromSignal(device, st.warm.SignalAddress(), pbSerializer)
	if err := builder.ProcessBundle(context.Background(), signalTestBundle(t, st.peer, uint32(st.warm.Device))); err != nil {
		t.Fatal(err)
	}
	return st
}

// duringPreKeyFetch runs fn while a fanout waits for the prekeys of st.cold.
func (st *sendSessionTest) duringPreKeyFetch(t *testing.T, fn func()) {
	t.Helper()
	coldDevice, _ := newSignalTestDevice(st.cold, &store.NoopStore{})
	installIQResponder(t, st.cli, func(node *waBinary.Node) *waBinary.Node {
		if _, ok := node.GetOptionalChildByTag("key"); !ok {
			return iqResult(node)
		}
		fn()
		preKey, _ := coldDevice.PreKeys.GenOnePreKey(context.Background())
		return iqResult(node, waBinary.Node{Tag: "list", Content: []waBinary.Node{peerBundleNode(st.cold, coldDevice, preKey, nil)}})
	})
}

// open decrypts an <enc> node as the warm peer.
func (st *sendSessionTest) open(enc waBinary.Node) (string, error) {
	ctx := context.Background()
	builder := session.NewBuilderFromSignal(st.peer, st.own.SignalAddress(), pbSerializer)
	cipher := session.NewCipher(builder, st.own.SignalAddress())
	content := enc.Content.([]byte)
	var plaintext []byte
	if enc.AttrGetter().String("type") == "pkmsg" {
		msg, err := protocol.NewPreKeySignalMessageFromBytes(content, pbSerializer.PreKeySignalMessage, pbSerializer.SignalMessage)
		if err != nil {
			return "", err
		}
		plaintext, err = cipher.DecryptMessage(ctx, msg)
		if err != nil {
			return "", err
		}
	} else {
		msg, err := protocol.NewSignalMessageFromBytes(content, pbSerializer.SignalMessage)
		if err != nil {
			return "", err
		}
		plaintext, err = cipher.Decrypt(ctx, msg)
		if err != nil {
			return "", err
		}
	}
	if enc.AttrGetter().String("v") == "3" {
		return "", nil
	}
	plaintext, err := unpadMessage(plaintext, 2)
	return string(plaintext), err
}

// deliver sends a message from the warm peer to the client.
func (st *sendSessionTest) deliver(t *testing.T, id, text string) {
	t.Helper()
	ctx := context.Background()
	builder := session.NewBuilderFromSignal(st.peer, st.own.SignalAddress(), pbSerializer)
	ciphertext, err := session.NewCipher(builder, st.own.SignalAddress()).Encrypt(ctx, padMessage(marshalText(t, text)))
	if err != nil {
		t.Fatal(err)
	}
	encType := "msg"
	if ciphertext.Type() == protocol.PREKEY_TYPE {
		encType = "pkmsg"
	}
	deliverSignalTestMessage(t, st.cli, st.warm, id, encType, ciphertext.Serialize())
}

func encFor(t *testing.T, nodes []waBinary.Node, jid types.JID) waBinary.Node {
	t.Helper()
	var found []waBinary.Node
	for _, node := range nodes {
		if node.AttrGetter().JID("jid") == jid {
			found = append(found, node.GetChildByTag("enc"))
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d nodes for %s, want 1", len(found), jid)
	}
	return found[0]
}

// A session the peer starts while a fanout waits for prekeys must survive it.
func TestFanoutKeepsSessionStartedDuringPreKeyFetch(t *testing.T) {
	ctx := context.Background()
	st := newSendSessionTest(t, types.HiddenUserServer)
	st.duringPreKeyFetch(t, func() {
		builder := session.NewBuilderFromSignal(st.peer, st.own.SignalAddress(), pbSerializer)
		if err := builder.ProcessBundle(ctx, signalTestBundle(t, st.cli.Store, uint32(st.own.Device))); err != nil {
			t.Error(err)
		}
		st.deliver(t, "3EB0A1", "first")
	})
	nodes, _, err := st.cli.encryptMessageForDevices(ctx, []types.JID{st.warm, st.cold}, "3EB0S1", []byte("sent"), nil, waBinary.Attrs{})
	if err != nil {
		t.Fatal(err)
	}
	encFor(t, nodes, st.cold)
	// The peer has not seen a reply yet, so this is another pkmsg of the same session.
	st.deliver(t, "3EB0A2", "second")
	if got, err := st.open(encFor(t, nodes, st.warm)); err != nil || got != "sent" {
		t.Fatalf("peer read %q, %v", got, err)
	}
	st.deliver(t, "3EB0A3", "third")
	if strings.Join(st.received, ",") != "first,second,third" || st.failed != 0 {
		t.Fatalf("received %v, %d undecryptable", st.received, st.failed)
	}
}

// The peer can read a retry encrypted while a fanout waits for prekeys, and the fanout after it.
func TestFanoutKeepsRetryDuringPreKeyFetch(t *testing.T) {
	ctx := context.Background()
	st := newSendSessionTest(t, types.HiddenUserServer)
	var retried *waBinary.Node
	st.duringPreKeyFetch(t, func() {
		var err error
		retried, _, err = st.cli.encryptMessageForDevice(ctx, []byte("retried"), st.warm, nil, nil, nil)
		if err != nil {
			t.Error(err)
		}
	})
	nodes, _, err := st.cli.encryptMessageForDevices(ctx, []types.JID{st.warm, st.cold}, "3EB0S1", []byte("sent"), nil, waBinary.Attrs{})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := st.open(*retried); err != nil || got != "retried" {
		t.Fatalf("peer read %q, %v from the retry", got, err)
	}
	if got, err := st.open(encFor(t, nodes, st.warm)); err != nil || got != "sent" {
		t.Fatalf("peer read %q, %v from the fanout", got, err)
	}
}

// warnHook calls fn at the first warning that starts with prefix.
type warnHook struct {
	waLog.Logger
	prefix string
	once   sync.Once
	fn     func()
}

func (l *warnHook) Warnf(msg string, _ ...any) {
	if strings.HasPrefix(msg, l.prefix) {
		l.once.Do(l.fn)
	}
}

// A session that changes after the fanout used it: the fanout encrypts again
// and never returns a ciphertext whose ratchet step was not saved.
func TestFanoutEncryptsAgainWhenUsedSessionChanged(t *testing.T) {
	ctx := context.Background()
	st := newSendSessionTest(t, types.HiddenUserServer)
	installIQResponder(t, st.cli, func(node *waBinary.Node) *waBinary.Node { return iqError(node) })
	var retried *waBinary.Node
	st.cli.Log = &warnHook{Logger: waLog.Noop, prefix: "Failed to encrypt", fn: func() {
		var err error
		if retried, _, err = st.cli.encryptMessageForDevice(ctx, []byte("retried"), st.warm, nil, nil, nil); err != nil {
			t.Error(err)
		}
	}}
	nodes, includeIdentity, err := st.cli.encryptMessageForDevices(ctx, []types.JID{st.warm, st.cold}, "3EB0S1", []byte("sent"), nil, waBinary.Attrs{})
	if err != nil {
		t.Fatal(err)
	}
	if retried == nil {
		t.Fatal("the retry did not run between encrypting and saving")
	}
	if len(nodes) != 1 || !includeIdentity {
		t.Fatalf("%d nodes, includeIdentity=%v", len(nodes), includeIdentity)
	}
	next, _, err := st.cli.encryptMessageForDevice(ctx, []byte("next"), st.warm, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, enc := range []struct {
		node waBinary.Node
		want string
	}{{*retried, "retried"}, {encFor(t, nodes, st.warm), "sent"}, {*next, "next"}} {
		if got, err := st.open(enc.node); err != nil || got != enc.want {
			t.Fatalf("peer read %q, %v; want %q", got, err, enc.want)
		}
	}
}

func TestFanoutV3KeepsConcurrentSessionChanges(t *testing.T) {
	ctx := context.Background()
	st := newSendSessionTest(t, types.MessengerServer)
	payload := &waMsgTransport.MessageTransport_Payload{ApplicationPayload: &waCommon.SubProtocol{Payload: []byte("v3")}}
	encrypt := func() *waBinary.Node {
		node, err := st.cli.encryptMessageForDeviceV3(ctx, payload, nil, nil, st.warm, nil, waBinary.Attrs{})
		if err != nil {
			t.Error(err)
		}
		return node
	}
	var waiting, encrypted *waBinary.Node
	coldFetch := func() { waiting = encrypt() }
	installIQResponder(t, st.cli, func(node *waBinary.Node) *waBinary.Node {
		coldFetch()
		coldFetch = func() {}
		return iqError(node)
	})
	st.cli.Log = &warnHook{Logger: waLog.Noop, prefix: "Failed to encrypt", fn: func() { encrypted = encrypt() }}
	nodes, err := st.cli.encryptMessageForDevicesV3(ctx, []types.JID{st.warm, st.cold}, st.own, "3EB0S1", payload, nil, nil, waBinary.Attrs{})
	if err != nil {
		t.Fatal(err)
	}
	if waiting == nil || encrypted == nil {
		t.Fatal("the other encryptions did not run")
	}
	for i, enc := range []waBinary.Node{*waiting, *encrypted, encFor(t, nodes, st.warm), *encrypt()} {
		if _, err := st.open(enc); err != nil {
			t.Fatalf("peer could not read message %d: %v", i, err)
		}
	}
}

// Fanouts, retries and received messages for one device at the same time: the
// peer can read every ciphertext once, and the client every message.
func TestConcurrentSessionUseLosesNothing(t *testing.T) {
	const rounds = 40
	ctx := context.Background()
	st := newSendSessionTest(t, types.HiddenUserServer)
	first, _, err := st.cli.encryptMessageForDevice(ctx, []byte("hello"), st.warm, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = st.open(*first); err != nil {
		t.Fatal(err)
	}
	var lock sync.Mutex
	var sent []waBinary.Node
	add := func(node waBinary.Node, err error) {
		if err != nil {
			t.Error(err)
			return
		}
		lock.Lock()
		sent = append(sent, node)
		lock.Unlock()
	}
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			for range rounds {
				nodes, _, err := st.cli.encryptMessageForDevices(ctx, []types.JID{st.warm}, "3EB0S1", []byte("sent"), nil, waBinary.Attrs{})
				if err != nil || len(nodes) != 1 {
					t.Errorf("fanout: %d nodes, %v", len(nodes), err)
					return
				}
				add(nodes[0].GetChildByTag("enc"), nil)
			}
		})
	}
	wg.Go(func() {
		for range rounds {
			node, _, err := st.cli.encryptMessageForDevice(ctx, []byte("sent"), st.warm, nil, nil, nil)
			if err != nil {
				t.Error(err)
				return
			}
			add(*node, nil)
		}
	})
	wg.Go(func() {
		for range rounds {
			st.deliver(t, "3EB0R", "received")
		}
	})
	wg.Wait()
	if len(st.received) != rounds || st.failed != 0 {
		t.Errorf("received %d of %d, %d undecryptable", len(st.received), rounds, st.failed)
	}
	unreadable := 0
	for _, enc := range sent {
		if _, err := st.open(enc); err != nil {
			unreadable++
		}
	}
	if len(sent) != 3*rounds || unreadable != 0 {
		t.Fatalf("%d of %d messages unreadable", unreadable, len(sent))
	}
}

// A device that starts a session while its prekey request fails still gets the message.
func TestFanoutUsesSessionStartedWhilePreKeyFetchFails(t *testing.T) {
	ctx := context.Background()
	st := newSendSessionTest(t, types.HiddenUserServer)
	peer := newSignalTestPeer(t, st.cli.Store, st.cold)
	encType, content := peer.encrypt(t, "hello")
	installIQResponder(t, st.cli, func(node *waBinary.Node) *waBinary.Node {
		if _, ok := node.GetOptionalChildByTag("key"); ok {
			deliverSignalTestMessage(t, st.cli, st.cold, "3EB0C1", encType, content)
		}
		return iqError(node)
	})
	nodes, _, err := st.cli.encryptMessageForDevices(ctx, []types.JID{st.cold}, "3EB0S1", []byte("sent"), nil, waBinary.Attrs{})
	if err != nil {
		t.Fatal(err)
	}
	if enc := encFor(t, nodes, st.cold); enc.AttrGetter().String("type") != "msg" {
		t.Fatalf("enc type = %v, want msg on the peer's session", enc.Attrs["type"])
	}
}

func TestPQFanoutKeepsConcurrentSessionChanges(t *testing.T) {
	ctx := withPQFanout(context.Background())
	pqCtx := store.WithPQSession(context.Background())
	cold := types.JID{User: "300000000000000", Device: 3, Server: types.HiddenUserServer}
	open := func(t *testing.T, cipher *session.Cipher, enc waBinary.Node, want string) {
		t.Helper()
		msg, err := protocol.NewPreKeySignalMessageFromBytes(enc.Content.([]byte), pbSerializer.PreKeySignalMessage, pbSerializer.SignalMessage)
		if err != nil {
			t.Fatal(err)
		}
		plaintext, err := cipher.DecryptMessage(context.Background(), msg)
		if err != nil {
			t.Fatalf("peer could not read %q: %v", want, err)
		}
		if plaintext, err = unpadMessage(plaintext, 2); err != nil || string(plaintext) != want {
			t.Fatalf("peer read %q, %v; want %q", plaintext, err, want)
		}
	}
	for _, dropped := range []bool{false, true} {
		t.Run(map[bool]string{false: "used", true: "dropped"}[dropped], func(t *testing.T) {
			cli, _, _ := newPQChatClient(t, true)
			peer := newPQPeer(t, types.JID{User: "200000000000000", Device: 2, Server: types.HiddenUserServer}, true)
			installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node { return iqError(node) })
			bundleNode := peerBundleNode(peer.jid, peer.device, peer.preKey, mustKyberNode(t, "pqkey", peer.key))
			bundle, err := nodeToPreKeyBundle(uint32(peer.jid.Device), bundleNode)
			if err != nil {
				t.Fatal(err)
			}
			if err = cli.processBundleForScope(pqCtx, peer.jid, bundle); err != nil {
				t.Fatal(err)
			}
			var retried *waBinary.Node
			cli.Log = &warnHook{Logger: waLog.Noop, prefix: "Failed to encrypt", fn: func() {
				retryCtx := pqCtx
				if dropped {
					// A retry receipt without a Kyber key replaces the PQ session with a classic one.
					retryCtx, _, err = cli.preparePQRetrySession(context.Background(), peer.jid, signalTestBundle(t, peer.device, uint32(peer.jid.Device)), true)
					if err != nil {
						t.Error(err)
					}
				}
				if retried, _, err = cli.encryptMessageForDevice(retryCtx, []byte("retried"), peer.jid, nil, nil, nil); err != nil {
					t.Error(err)
				}
			}}
			nodes, _, err := cli.encryptMessageForDevices(ctx, []types.JID{peer.jid, cold}, "3EB0S1", []byte("sent"), nil, waBinary.Attrs{})
			if err != nil {
				t.Fatal(err)
			}
			enc := encFor(t, nodes, peer.jid)
			if isPQ := enc.Attrs["session_type"] == "pq"; isPQ == dropped {
				t.Fatalf("enc attrs = %v", enc.Attrs)
			}
			cipher := peer.cipher(cli.getOwnLID())
			open(t, cipher, *retried, "retried")
			open(t, cipher, enc, "sent")
		})
	}
}
