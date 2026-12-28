// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"testing"

	"github.com/polymorfa/libsignal-protocol-go/protocol"
	"github.com/polymorfa/libsignal-protocol-go/session"
	"github.com/polymorfa/libsignal-protocol-go/signalerror"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waAdv"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func TestSendRetryReceiptIncludesErrorAttribute(t *testing.T) {
	ctx := context.Background()
	ownID := types.NewJID("15550001111", types.DefaultUserServer)
	ownLID := types.NewJID("100000000001", types.HiddenUserServer)
	peerJID := types.JID{User: "200000000002", Device: 0, Server: types.HiddenUserServer}

	ownDev, _ := newSignalTestDevice(ownID, &store.NoopStore{})
	ownDev.LID = ownLID
	ownDev.Account = &waAdv.ADVSignedDeviceIdentity{}

	cli := &Client{
		Store:          ownDev,
		Log:            waLog.Noop,
		SynchronousAck: true,
	}
	sent := installIQResponder(t, cli, nil)

	// Decrypting a normal Signal message with no session fails with ErrNoSessionForUser,
	// which must emit <retry ... error="1"> (WAWebSendRetryReceiptJob.RetryReason.SignalErrorNoSession).
	peerDev, _ := newSignalTestDevice(peerJID, &store.NoopStore{})
	peerBuilder := session.NewBuilderFromSignal(peerDev, ownLID.SignalAddress(), pbSerializer)
	if err := peerBuilder.ProcessBundle(ctx, signalTestBundle(t, ownDev, 0)); err != nil {
		t.Fatal(err)
	}
	// Establish a session on peerDev so it can emit a regular SignalMessage (type="msg")
	// that ownDev cannot decrypt because ownDev has no session for peerJID.
	peerCipher := session.NewCipher(peerBuilder, ownLID.SignalAddress())
	pkMsg, err := peerCipher.Encrypt(ctx, padMessage([]byte("hi")))
	if err != nil {
		t.Fatal(err)
	}
	// Extract the inner SignalMessage from the PreKeySignalMessage.
	innerCiphertext := pkMsg.(*protocol.PreKeySignalMessage).WhisperMessage().Serialize()

	node := &waBinary.Node{
		Tag: "message",
		Attrs: waBinary.Attrs{
			"id":   "MSG-ERR-1",
			"from": peerJID,
			"t":    "1700000000",
			"type": "text",
		},
		Content: []waBinary.Node{
			{Tag: "enc", Attrs: waBinary.Attrs{"v": "2", "type": "msg"}, Content: innerCiphertext},
		},
	}
	info, err := cli.parseMessageInfo(node)
	if err != nil {
		t.Fatal(err)
	}
	cli.decryptMessages(ctx, info, node)

	var retryReceipt *waBinary.Node
	for _, n := range sent.nodes {
		if n.Tag == "receipt" && n.AttrGetter().OptionalString("type") == "retry" {
			retryReceipt = n
			break
		}
	}
	if retryReceipt == nil {
		t.Fatalf("no retry receipt sent; sent tags: %v", sent.nodes)
	}
	retryChild := retryReceipt.GetChildByTag("retry")
	gotErr, ok := retryChild.AttrGetter().GetInt64("error", false)
	if !ok || gotErr != 1 {
		t.Fatalf("<retry> error attr = (%d, %t), want (1, true)", gotErr, ok)
	}

	// Unmapped errors omit the error attribute (DROP_ATTR).
	sent.nodes = nil
	cli.sendRetryReceiptWithReason(ctx, node, info, false, retryReasonNone)
	if len(sent.nodes) != 1 {
		t.Fatalf("sent %d nodes, want 1", len(sent.nodes))
	}
	if _, hasErr := sent.nodes[0].GetChildByTag("retry").Attrs["error"]; hasErr {
		t.Fatalf("<retry> unexpectedly included error attr: %+v", sent.nodes[0].GetChildByTag("retry").Attrs)
	}

	// Verify signalerror -> RetryReason mapping covers WA Web's codes and omits unknown errors.
	cases := []struct {
		err      error
		wantCode int
		wantOK   bool
	}{
		{signalerror.ErrNoSessionForUser, 1, true},
		{signalerror.ErrNoSenderKeyForUser, 1, true},
		{signalerror.ErrNoSenderKeyStateForID, 1, true},
		{signalerror.ErrBaseKeyNotCanonical, 2, true},
		{signalerror.ErrSenderKeyStateVerificationFailed, 2, true},
		{signalerror.ErrIncompleteMessage, 4, true},
		{signalerror.ErrTooFarIntoFuture, 6, true},
		{signalerror.ErrBadMAC, 7, true},
		{signalerror.ErrUntrustedIdentity, -1, false},
		{&RemoteDecryptError{Failure: RemoteDecryptNoSenderKey}, 1, true},
		{&RemoteDecryptError{Failure: RemoteDecryptOther}, -1, false},
	}
	for _, tc := range cases {
		got := retryReasonFromError(tc.err)
		if tc.wantOK {
			if int(got) != tc.wantCode {
				t.Errorf("retryReasonFromError(%v) = %d, want %d", tc.err, got, tc.wantCode)
			}
		} else if got != retryReasonNone {
			t.Errorf("retryReasonFromError(%v) = %d, want retryReasonNone", tc.err, got)
		}
	}
}
