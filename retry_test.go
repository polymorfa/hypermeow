// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"testing"

	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func TestHandleRetryReceiptDropsAtMaxRetryCount(t *testing.T) {
	ctx := context.Background()
	ownID := types.NewJID("15550001111", types.DefaultUserServer)
	ownLID := types.NewJID("100000000001", types.HiddenUserServer)
	peer := types.JID{User: "200000000002", Device: 1, Server: types.HiddenUserServer}

	cli := &Client{
		Store: &store.Device{
			ID:   &ownID,
			LID:  ownLID,
			LIDs: &store.NoopStore{},
		},
		Log: waLog.Noop,
	}
	sent := installIQResponder(t, cli, nil)

	preRetryCalled := false
	cli.PreRetryCallback = func(_ *events.Receipt, _ types.MessageID, _ int, _ *waE2E.Message) bool {
		preRetryCalled = true
		return true
	}
	getMsgCalled := false
	cli.GetMessageForRetry = func(_, _ types.JID, _ types.MessageID) *waE2E.Message {
		getMsgCalled = true
		return &waE2E.Message{Conversation: proto.String("hello")}
	}

	receipt := &events.Receipt{
		MessageSource: types.MessageSource{
			Chat:   peer.ToNonAD(),
			Sender: peer,
		},
		MessageIDs: []types.MessageID{"MSG-CAP"},
		Type:       types.ReceiptTypeRetry,
	}
	for _, count := range []string{"5", "6", "99"} {
		node := &waBinary.Node{
			Tag: "receipt",
			Attrs: waBinary.Attrs{
				"id":   "MSG-CAP",
				"from": peer,
				"type": "retry",
			},
			Content: []waBinary.Node{
				{Tag: "retry", Attrs: waBinary.Attrs{
					"id":    "MSG-CAP",
					"t":     "1700000000",
					"count": count,
				}},
			},
		}
		if err := cli.handleRetryReceipt(ctx, receipt, node); err != nil {
			t.Fatalf("handleRetryReceipt(count=%s) error = %v, want nil", count, err)
		}
	}
	if getMsgCalled {
		t.Fatal("GetMessageForRetry was called for retry count >= 5")
	}
	if preRetryCalled {
		t.Fatal("PreRetryCallback was called for retry count >= 5")
	}
	if len(sent.nodes) != 0 {
		t.Fatalf("sent %d nodes for retry count >= 5, want 0", len(sent.nodes))
	}

	// Count 4 is still below MAX_RETRY and should reach PreRetryCallback.
	cli.PreRetryCallback = func(_ *events.Receipt, _ types.MessageID, count int, _ *waE2E.Message) bool {
		preRetryCalled = count == 4
		return false
	}
	belowCap := &waBinary.Node{
		Tag:   "receipt",
		Attrs: waBinary.Attrs{"id": "MSG-CAP", "from": peer, "type": "retry"},
		Content: []waBinary.Node{
			{Tag: "retry", Attrs: waBinary.Attrs{"id": "MSG-CAP", "t": "1700000000", "count": "4"}},
		},
	}
	if err := cli.handleRetryReceipt(ctx, receipt, belowCap); err != nil {
		t.Fatalf("handleRetryReceipt(count=4) error = %v", err)
	}
	if !preRetryCalled {
		t.Fatal("PreRetryCallback was not called for retry count 4")
	}
}

func TestHandleRetryReceiptRemoteDropsAtMaxRetryCount(t *testing.T) {
	cli, remote, sent := newTestRemote(t)
	requester := types.JID{User: "200000000002", Device: 2, Server: types.HiddenUserServer}
	remote.resendWith = marshalStanza(t, waBinary.Node{
		Tag:   "message",
		Attrs: waBinary.Attrs{"id": "REMOTE-CAP", "to": requester, "type": "text"},
	})
	receipt := &events.Receipt{
		MessageSource: types.MessageSource{Chat: requester.ToNonAD(), Sender: requester},
		MessageIDs:    []types.MessageID{"REMOTE-CAP"},
		Type:          types.ReceiptTypeRetry,
	}
	node := &waBinary.Node{
		Tag:   "receipt",
		Attrs: waBinary.Attrs{"id": "REMOTE-CAP", "from": requester, "type": "retry"},
		Content: []waBinary.Node{
			{Tag: "retry", Attrs: waBinary.Attrs{"id": "REMOTE-CAP", "t": "1700000000", "count": "5"}},
		},
	}
	if err := cli.handleRetryReceipt(context.Background(), receipt, node); err != nil {
		t.Fatalf("handleRetryReceipt error = %v, want nil", err)
	}
	if len(remote.resends) != 0 {
		t.Fatalf("remote.Resend called %d times, want 0", len(remote.resends))
	}
	if len(sent.tags()) != 0 {
		t.Fatalf("sent %v, want none", sent.tags())
	}
}
