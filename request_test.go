// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func TestCancelReplacedWaiter(t *testing.T) {
	cli := &Client{}
	old := cli.waitResponse("same")
	current := cli.waitResponse("same")
	cli.cancelResponse("same", old)
	ack := &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"id": "same"}}
	if !cli.receiveResponse(t.Context(), ack) || <-current != ack {
		t.Fatal("replacement did not get its response")
	}
	select {
	case _, ok := <-old:
		if ok {
			t.Fatal("superseded request received a response")
		}
	default:
		t.Fatal("superseded request still waiting")
	}
}

func TestCancelDuringResponse(t *testing.T) {
	cli := &Client{}
	ack := &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"id": "1"}}
	for range 1000 {
		ch := cli.waitResponse("1")
		received := make(chan bool, 1)
		go func() { received <- cli.receiveResponse(t.Context(), ack) }()
		cli.cancelResponse("1", ch)
		delivered := <-received
		node, ok := <-ch
		if delivered != ok || delivered && node != ack {
			t.Fatalf("delivered=%v, got %v", delivered, node)
		}
	}
}

func TestCancelAfterDisconnect(t *testing.T) {
	cli := &Client{}
	ch := cli.waitResponse("1")
	cli.clearResponseWaiters(xmlStreamEndNode)
	cli.cancelResponse("1", ch)
	cli.cancelResponse("1", ch)
	if <-ch != xmlStreamEndNode {
		t.Fatal("lost disconnect")
	}
}

func TestRequestTimeoutCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cli := &Client{Log: waLog.Noop, testSendHook: func([]byte) error { return nil }}
		if _, err := cli.sendIQ(t.Context(), infoQuery{Type: iqGet, Namespace: "test", Timeout: time.Second}); !errors.Is(err, ErrIQTimedOut) {
			t.Fatal(err)
		}
		if len(cli.responseWaiters) != 0 {
			t.Error("IQ waiter still registered")
		}
		if success, again := cli.sendKeepAlive(t.Context()); success || !again {
			t.Errorf("unexpected keepalive outcome %v %v", success, again)
		}
		if len(cli.responseWaiters) != 0 {
			t.Error("keepalive waiter still registered")
		}
	})
}

func BenchmarkResponseDelivery(b *testing.B) {
	cli := &Client{}
	ack := &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"id": "1"}}
	ctx := context.Background()
	for b.Loop() {
		ch := cli.waitResponse("1")
		cli.receiveResponse(ctx, ack)
		<-ch
	}
}

func TestReplacedIQ(t *testing.T) {
	cli := &Client{}
	var replacement chan *waBinary.Node
	cli.testSendHook = func([]byte) error {
		replacement = cli.waitResponse("same")
		return nil
	}
	if _, err := cli.sendIQ(t.Context(), infoQuery{Type: iqGet, Namespace: "test", ID: "same"}); !errors.Is(err, errResponseReplaced) {
		t.Fatal(err)
	}
	cli.cancelResponse("same", replacement)
}

func TestResponseWithCancelledSocketContext(t *testing.T) {
	cli := &Client{}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	ack := &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"id": "1"}}
	ch := cli.waitResponse("1")
	if !cli.receiveResponse(ctx, ack) {
		t.Fatal("response not matched")
	}
	select {
	case node := <-ch:
		if node != ack {
			t.Fatalf("got %v", node)
		}
	default:
		t.Fatal("response dropped")
	}
}
