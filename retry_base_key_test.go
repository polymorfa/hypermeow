// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/polymorfa/libsignal-protocol-go/ecc"
	"github.com/polymorfa/libsignal-protocol-go/session"
	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waAdv"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func testPreKeyUserNode(t *testing.T, dev *store.Device, jid types.JID) waBinary.Node {
	t.Helper()
	otk, err := dev.PreKeys.GenOnePreKey(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var reg [4]byte
	binary.BigEndian.PutUint32(reg[:], dev.RegistrationID)
	return waBinary.Node{
		Tag:   "user",
		Attrs: waBinary.Attrs{"jid": jid},
		Content: []waBinary.Node{
			{Tag: "registration", Content: reg[:]},
			{Tag: "type", Content: []byte{ecc.DjbType}},
			{Tag: "identity", Content: dev.IdentityKey.Pub[:]},
			preKeyToNode(otk),
			preKeyToNode(dev.SignedPreKey),
		},
	}
}

func newBaseKeyTestPair(t *testing.T) (*Client, *store.Device, types.JID) {
	t.Helper()
	ctx := context.Background()
	ownID := types.NewJID("15550001111", types.DefaultUserServer)
	ownLID := types.NewJID("100000000001", types.HiddenUserServer)
	peerJID := types.JID{User: "200000000002", Device: 0, Server: types.HiddenUserServer}

	ownDev, _ := newSignalTestDevice(ownID, &store.NoopStore{})
	ownDev.LID = ownLID
	ownDev.Account = &waAdv.ADVSignedDeviceIdentity{}
	peerDev, _ := newSignalTestDevice(peerJID, &store.NoopStore{})

	builder := session.NewBuilderFromSignal(ownDev, peerJID.SignalAddress(), pbSerializer)
	if err := builder.ProcessBundle(ctx, signalTestBundle(t, peerDev, 0)); err != nil {
		t.Fatal(err)
	}

	cli := &Client{
		Store: ownDev,
		Log:   waLog.Noop,
		GetMessageForRetry: func(_, _ types.JID, _ types.MessageID) *waE2E.Message {
			return &waE2E.Message{Conversation: proto.String("hello")}
		},
	}
	return cli, peerDev, peerJID
}

func TestHandleRetryReceiptBaseKeyCheckRecreatesSession(t *testing.T) {
	ctx := context.Background()
	cli, peerDev, peerJID := newBaseKeyTestPair(t)

	// Pre-populate sessionRecreateHistory within the 1-hour window so only the
	// base-key check can force session recreation on retry #3.
	cli.sessionRecreateHistory = map[types.JID]time.Time{peerJID: time.Now()}

	preKeyFetches := 0
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		if node.AttrGetter().OptionalString("xmlns") == "encrypt" {
			preKeyFetches++
			return iqResult(node, waBinary.Node{
				Tag:     "list",
				Content: []waBinary.Node{testPreKeyUserNode(t, peerDev, peerJID)},
			})
		}
		return nil
	})

	sessBefore, err := cli.Store.LoadSession(ctx, peerJID.SignalAddress())
	if err != nil {
		t.Fatal(err)
	}
	baseKeyBefore := bytes.Clone(sessBefore.SessionState().SenderBaseKey())
	if len(baseKeyBefore) == 0 {
		t.Fatal("initial session has empty base key")
	}

	receipt := &events.Receipt{
		MessageSource: types.MessageSource{Chat: peerJID.ToNonAD(), Sender: peerJID},
		MessageIDs:    []types.MessageID{"MSG-BK-1"},
		Type:          types.ReceiptTypeRetry,
	}
	retryNode := func(count string) *waBinary.Node {
		return &waBinary.Node{
			Tag:   "receipt",
			Attrs: waBinary.Attrs{"id": "MSG-BK-1", "from": peerJID, "type": "retry"},
			Content: []waBinary.Node{
				{Tag: "retry", Attrs: waBinary.Attrs{"id": "MSG-BK-1", "t": "1700000000", "count": count}},
			},
		}
	}

	// Retry #2 records the current session's base key without recreating.
	if err := cli.handleRetryReceipt(ctx, receipt, retryNode("2")); err != nil {
		t.Fatalf("retry #2 error = %v", err)
	}
	if preKeyFetches != 0 {
		t.Fatalf("retry #2 fetched prekeys %d times, want 0", preKeyFetches)
	}

	// Retry #3 sees the same base key and must delete the session and fetch prekeys.
	if err := cli.handleRetryReceipt(ctx, receipt, retryNode("3")); err != nil {
		t.Fatalf("retry #3 error = %v", err)
	}
	if preKeyFetches != 1 {
		t.Fatalf("retry #3 fetched prekeys %d times, want 1", preKeyFetches)
	}
	sessAfter, err := cli.Store.LoadSession(ctx, peerJID.SignalAddress())
	if err != nil {
		t.Fatal(err)
	}
	baseKeyAfter := sessAfter.SessionState().SenderBaseKey()
	if bytes.Equal(baseKeyBefore, baseKeyAfter) {
		t.Fatal("session base key did not change after retry #3 base-key mismatch recovery")
	}
	// Verify the second sent message used a fresh pkmsg.
	var msgs []*waBinary.Node
	for _, n := range sent.nodes {
		if n.Tag == "message" {
			msgs = append(msgs, n)
		}
	}
	if len(msgs) != 2 {
		t.Fatalf("sent %d retry messages, want 2", len(msgs))
	}
	enc := msgs[1].GetChildByTag("enc")
	if got := enc.AttrGetter().OptionalString("type"); got != "pkmsg" {
		t.Fatalf("retry #3 enc type = %q, want pkmsg", got)
	}
}

func TestHandleRetryReceiptBaseKeyCheckKeepsChangedSession(t *testing.T) {
	ctx := context.Background()
	cli, peerDev, peerJID := newBaseKeyTestPair(t)
	cli.sessionRecreateHistory = map[types.JID]time.Time{peerJID: time.Now()}

	preKeyFetches := 0
	installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		if node.AttrGetter().OptionalString("xmlns") == "encrypt" {
			preKeyFetches++
			return iqResult(node, waBinary.Node{
				Tag:     "list",
				Content: []waBinary.Node{testPreKeyUserNode(t, peerDev, peerJID)},
			})
		}
		return nil
	})

	receipt := &events.Receipt{
		MessageSource: types.MessageSource{Chat: peerJID.ToNonAD(), Sender: peerJID},
		MessageIDs:    []types.MessageID{"MSG-BK-2"},
		Type:          types.ReceiptTypeRetry,
	}
	retryNode := func(count string) *waBinary.Node {
		return &waBinary.Node{
			Tag:   "receipt",
			Attrs: waBinary.Attrs{"id": "MSG-BK-2", "from": peerJID, "type": "retry"},
			Content: []waBinary.Node{
				{Tag: "retry", Attrs: waBinary.Attrs{"id": "MSG-BK-2", "t": "1700000000", "count": count}},
			},
		}
	}

	if err := cli.handleRetryReceipt(ctx, receipt, retryNode("2")); err != nil {
		t.Fatalf("retry #2 error = %v", err)
	}
	// Replace the session with a new base key before retry #3 arrives.
	builder := session.NewBuilderFromSignal(cli.Store, peerJID.SignalAddress(), pbSerializer)
	if err := builder.ProcessBundle(ctx, signalTestBundle(t, peerDev, 0)); err != nil {
		t.Fatal(err)
	}
	if err := cli.handleRetryReceipt(ctx, receipt, retryNode("3")); err != nil {
		t.Fatalf("retry #3 error = %v", err)
	}
	if preKeyFetches != 0 {
		t.Fatalf("retry #3 fetched prekeys %d times despite changed base key, want 0", preKeyFetches)
	}
}
