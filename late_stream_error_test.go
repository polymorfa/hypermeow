package whatsmeow

import (
	"context"
	"testing"
	"testing/synctest"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

// The server closes the socket right after its 515. The frame can be decoded
// after the close and after the queue loop has ended.
func TestStreamErrorDecodedAfterSocketCloseIsHandledOnce(t *testing.T) {
	for range 200 {
		var got int
		cli := &Client{Log: waLog.Noop, DisableLoginAutoReconnect: true}
		cli.eventHandlers = []wrappedEventHandler{{fn: func(evt any) bool {
			if _, ok := evt.(*events.ManualLoginReconnect); ok {
				got++
			}
			return true
		}}}
		socketCtx, closeSocket := context.WithCancel(t.Context())
		closeSocket()
		queue, ended := make(chan *waBinary.Node, 4), make(chan struct{})
		cli.connection.Store(&connection{ctx: t.Context(), queue: queue})
		cli.handlerQueueLoop(t.Context(), socketCtx, queue, ended)
		cli.enqueueNode(socketCtx, queue, &waBinary.Node{Tag: "stream:error", Attrs: waBinary.Attrs{"code": "515"}})
		if got != 1 {
			t.Fatalf("515 handled %d times, want 1", got)
		}
	}
}

// A stream error can also be decoded when the client has moved on: a newer
// connection is open, or the app called Disconnect.
func TestStreamErrorOfEarlierConnectionIsIgnored(t *testing.T) {
	replaced := []waBinary.Node{{Tag: "conflict", Attrs: waBinary.Attrs{"type": "replaced"}}}
	for name, moveOn := range map[string]func(*Client){
		"newer connection": func(cli *Client) {
			cli.connection.Store(&connection{ctx: t.Context(), queue: make(chan *waBinary.Node, 4)})
			cli.resetExpectedDisconnect()
		},
		"disconnected": func(cli *Client) {
			cli.Disconnect()
			cli.resetExpectedDisconnect()
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				// The deleted store ends a reconnect before it dials.
				cli := NewClient(&store.Device{Deleted: true}, waLog.Noop)
				untouched := func(step string) {
					t.Helper()
					synctest.Wait()
					if !cli.isLoggedIn.Load() || cli.isExpectedDisconnect() {
						t.Fatalf("%s changed the client's state", step)
					}
				}
				old := &connection{ctx: t.Context(), queue: make(chan *waBinary.Node, 4)}
				cli.connection.Store(old)
				moveOn(cli)
				cli.isLoggedIn.Store(true)
				closed, closeSocket := context.WithCancel(t.Context())
				closeSocket()
				cli.enqueueNode(closed, old.queue, &waBinary.Node{Tag: "stream:error", Attrs: waBinary.Attrs{"code": "515"}})
				untouched("a late 515")
				cli.enqueueNode(closed, old.queue, &waBinary.Node{Tag: "stream:error", Content: replaced})
				untouched("a late conflict")
				// The 515 was accepted in time, but its reconnect starts late.
				cli.reconnectAfterLogin(t.Context(), old)
				untouched("a late reconnect")
				cli.connection.Store(old)
				cli.reconnectAfterLogin(t.Context(), old)
				if !cli.isExpectedDisconnect() {
					t.Fatal("the current connection was not replaced")
				}
			})
		})
	}
}
