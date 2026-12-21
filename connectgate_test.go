// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type gateFixture struct {
	t       *testing.T
	cli     *Client
	queue   chan *waBinary.Node
	receive func(context.Context, []byte)
	ctx     context.Context
	end     context.CancelFunc
	answer  chan bool
	entered chan context.Context

	mu   sync.Mutex
	seen []string
}

func newGateFixture(t *testing.T) *gateFixture {
	f := &gateFixture{t: t, cli: NewClient(&store.Device{}, waLog.Noop), queue: make(chan *waBinary.Node, handlerQueueSize),
		answer: make(chan bool, 1), entered: make(chan context.Context, 1)}
	f.ctx, f.end = context.WithCancel(context.Background())
	t.Cleanup(f.end)
	f.cli.RawNodeHandler = func(_ context.Context, node *waBinary.Node) (*waBinary.Node, bool) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.seen = append(f.seen, node.Tag+node.AttrGetter().OptionalString("id"))
		return nil, false
	}
	f.cli.ConnectGate = func(ctx context.Context, node *waBinary.Node) bool {
		if node.Tag != "success" {
			t.Errorf("gate ran for %s", node.Tag)
		}
		f.entered <- ctx
		return <-f.answer
	}
	f.receive = f.cli.makeFrameHandler(f.queue)
	return f
}

func (f *gateFixture) send(tag, id string) {
	f.t.Helper()
	node := waBinary.Node{Tag: tag}
	if id != "" {
		node.Attrs = waBinary.Attrs{"id": id}
	}
	data, err := waBinary.Marshal(node)
	if err != nil {
		f.t.Fatal(err)
	}
	f.receive(f.ctx, data)
}

func (f *gateFixture) order() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.seen)
}

func eventually(t *testing.T, what string, check func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if check() {
			return
		}
	}
	t.Fatal(what)
}

func TestConnectGateKeepsOrderAndDeliversResponses(t *testing.T) {
	f := newGateFixture(t)
	f.send("iq", "before")
	f.send("success", "")
	<-f.entered
	response := f.cli.waitResponse("ping")
	f.send("notification", "1")
	f.send("message", "2")
	f.send("iq", "ping")
	select {
	case <-response:
	case <-time.After(time.Second):
		t.Fatal("the hold kept a keepalive response")
	}
	if got := f.order(); !slices.Equal(got, []string{"iqbefore"}) {
		t.Fatalf("nodes were observed before the gate allowed them: %v", got)
	}
	f.answer <- true
	for i := 3; i < 100; i++ {
		f.send("message", fmt.Sprint(i))
	}
	want := []string{"iqbefore", "success", "notification1"}
	for i := 2; i < 100; i++ {
		want = append(want, fmt.Sprintf("message%d", i))
	}
	eventually(t, "the kept nodes were not processed", func() bool { return len(f.order()) == len(want) })
	if got := f.order(); !slices.Equal(got, want) {
		t.Fatalf("order changed: %v", got)
	}
	if f.cli.isExpectedDisconnect() {
		t.Fatal("an allowed connection was closed")
	}
}

func TestConnectGateClosesCleanly(t *testing.T) {
	for name, act := range map[string]func(f *gateFixture){
		"refused": func(f *gateFixture) { f.answer <- false },
		"full": func(f *gateFixture) {
			for i := range maxConnectGateNodes {
				f.send("message", fmt.Sprint(i))
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newGateFixture(t)
			f.send("success", "")
			gateCtx := <-f.entered
			f.send("message", "kept")
			act(f)
			eventually(t, "the connection was not closed", f.cli.isExpectedDisconnect)
			if f.cli.forceAutoReconnect.Load() {
				t.Fatal("the close asked for a reconnect")
			}
			eventually(t, "the gate context stayed open", func() bool { return gateCtx.Err() != nil })
			if name == "full" {
				f.answer <- true // too late
			}
			f.send("message", "after")
			time.Sleep(20 * time.Millisecond)
			if got := f.order(); len(got) != 0 {
				t.Fatalf("a refused connection was served: %v", got)
			}
		})
	}
}

func TestConnectGateHoldsAFullQueue(t *testing.T) {
	f := newGateFixture(t)
	f.send("success", "")
	<-f.entered
	for i := range maxConnectGateNodes - 1 {
		f.send("message", fmt.Sprint(i))
	}
	f.answer <- true
	eventually(t, "a full hold was not processed", func() bool { return len(f.queue) == handlerQueueSize })
	if f.cli.forceAutoReconnect.Load() || f.cli.isExpectedDisconnect() {
		t.Fatal("a full hold closed the connection")
	}
}

func TestConnectGateTimeout(t *testing.T) {
	for name, test := range map[string]struct{ set, want time.Duration }{
		"default": {0, DefaultConnectGateTimeout},
		"set":     {20 * time.Minute, 20 * time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newGateFixture(t)
				f.cli.ConnectGateTimeout = test.set
				f.send("success", "")
				<-f.entered
				time.Sleep(test.want - time.Second)
				synctest.Wait()
				if f.cli.isExpectedDisconnect() {
					t.Fatal("the connection closed before the timeout")
				}
				time.Sleep(2 * time.Second)
				synctest.Wait()
				if !f.cli.isExpectedDisconnect() {
					t.Fatal("the connection outlived the timeout")
				}
				f.answer <- true
				synctest.Wait()
				if got := f.order(); len(got) != 0 {
					t.Fatalf("a late answer was served: %v", got)
				}
			})
		})
	}
}

func TestConnectGateHandlesStreamErrorsImmediately(t *testing.T) {
	f := newGateFixture(t)
	f.send("success", "")
	gateCtx := <-f.entered
	f.send("message", "kept")
	f.send("stream:error", "")
	if got := f.order(); !slices.Equal(got, []string{"stream:error"}) {
		t.Fatalf("observed %v", got)
	}
	if gateCtx.Err() == nil {
		t.Fatal("the gate still ran after the stream error")
	}
}

func TestConnectGateLeavesARemoteCloseToTheSocket(t *testing.T) {
	f := newGateFixture(t)
	f.send("success", "")
	gateCtx := <-f.entered
	f.end()
	<-gateCtx.Done()
	f.answer <- false
	time.Sleep(20 * time.Millisecond)
	if f.cli.isExpectedDisconnect() {
		t.Fatal("a remote close was recorded as expected, which hides the Disconnected event")
	}
}
