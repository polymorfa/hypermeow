// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type spyDeviceContainer struct {
	deleteCalls atomic.Int32
}

func (s *spyDeviceContainer) PutDevice(context.Context, *store.Device) error {
	return nil
}

func (s *spyDeviceContainer) DeleteDevice(context.Context, *store.Device) error {
	s.deleteCalls.Add(1)
	return nil
}

func newStreamErrorTestClient(t *testing.T) (*Client, *spyDeviceContainer, chan any) {
	t.Helper()
	container := &spyDeviceContainer{}
	id := types.NewJID("15550001111", types.DefaultUserServer)
	dev := &store.Device{
		ID:        &id,
		Container: container,
	}
	cli := NewClient(dev, waLog.Noop)
	cli.DisableLoginAutoReconnect = true
	evts := make(chan any, 8)
	cli.AddEventHandler(func(evt any) {
		evts <- evt
	})
	return cli, container, evts
}

func TestHandleStreamErrorLogouts(t *testing.T) {
	cases := []struct {
		name string
		node *waBinary.Node
	}{
		{
			name: "code_401_conflict_device_removed",
			node: &waBinary.Node{
				Tag:     "stream:error",
				Attrs:   waBinary.Attrs{"code": "401"},
				Content: []waBinary.Node{{Tag: "conflict", Attrs: waBinary.Attrs{"type": "device_removed"}}},
			},
		},
		{
			name: "conflict_device_removed_without_code",
			node: &waBinary.Node{
				Tag:     "stream:error",
				Content: []waBinary.Node{{Tag: "conflict", Attrs: waBinary.Attrs{"type": "device_removed"}}},
			},
		},
		{
			name: "conflict_other_subtype_without_code",
			node: &waBinary.Node{
				Tag:     "stream:error",
				Content: []waBinary.Node{{Tag: "conflict", Attrs: waBinary.Attrs{"type": "other_conflict"}}},
			},
		},
		{
			name: "conflict_device_removed_with_non_401_code",
			node: &waBinary.Node{
				Tag:     "stream:error",
				Attrs:   waBinary.Attrs{"code": "500"},
				Content: []waBinary.Node{{Tag: "conflict", Attrs: waBinary.Attrs{"type": "device_removed"}}},
			},
		},
		{
			name: "code_516",
			node: &waBinary.Node{
				Tag:   "stream:error",
				Attrs: waBinary.Attrs{"code": "516"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cli, container, evts := newStreamErrorTestClient(t)
			cli.handleStreamError(context.Background(), tc.node)

			if got := container.deleteCalls.Load(); got != 1 {
				t.Fatalf("DeleteDevice calls = %d, want 1", got)
			}
			if !cli.Store.Deleted {
				t.Fatal("device store was not marked deleted")
			}
			if !cli.isExpectedDisconnect() {
				t.Fatal("expected disconnect was not set")
			}
			select {
			case evt := <-evts:
				lo, ok := evt.(*events.LoggedOut)
				if !ok {
					t.Fatalf("emitted %T, want *events.LoggedOut", evt)
				}
				if lo.OnConnect || lo.Reason != events.ConnectFailureLoggedOut {
					t.Fatalf("LoggedOut = %+v, want OnConnect=false Reason=%d", lo, events.ConnectFailureLoggedOut)
				}
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for LoggedOut event")
			}
		})
	}
}

func TestHandleStreamErrorMustNotLogout(t *testing.T) {
	cases := []struct {
		name              string
		node              *waBinary.Node
		wantEvent         string
		wantCode          string
		wantExpectDisconn bool
	}{
		{
			name: "conflict_replaced",
			node: &waBinary.Node{
				Tag:     "stream:error",
				Content: []waBinary.Node{{Tag: "conflict", Attrs: waBinary.Attrs{"type": "replaced"}}},
			},
			wantEvent:         "StreamReplaced",
			wantExpectDisconn: true,
		},
		{
			name: "conflict_replaced_with_code_516",
			node: &waBinary.Node{
				Tag:     "stream:error",
				Attrs:   waBinary.Attrs{"code": "516"},
				Content: []waBinary.Node{{Tag: "conflict", Attrs: waBinary.Attrs{"type": "replaced"}}},
			},
			wantEvent:         "StreamReplaced",
			wantExpectDisconn: true,
		},
		{
			name: "conflict_replaced_with_code_401",
			node: &waBinary.Node{
				Tag:     "stream:error",
				Attrs:   waBinary.Attrs{"code": "401"},
				Content: []waBinary.Node{{Tag: "conflict", Attrs: waBinary.Attrs{"type": "replaced"}}},
			},
			wantEvent:         "StreamReplaced",
			wantExpectDisconn: true,
		},
		{
			name: "code_515",
			node: &waBinary.Node{
				Tag:   "stream:error",
				Attrs: waBinary.Attrs{"code": "515"},
			},
			wantEvent:         "ManualLoginReconnect",
			wantExpectDisconn: false,
		},
		{
			name: "code_503",
			node: &waBinary.Node{
				Tag:   "stream:error",
				Attrs: waBinary.Attrs{"code": "503"},
			},
			wantEvent:         "none",
			wantExpectDisconn: false,
		},
		{
			name: "unknown_code_500",
			node: &waBinary.Node{
				Tag:   "stream:error",
				Attrs: waBinary.Attrs{"code": "500"},
			},
			wantEvent:         "StreamError",
			wantCode:          "500",
			wantExpectDisconn: false,
		},
		{
			name: "unknown_code_401_without_conflict",
			node: &waBinary.Node{
				Tag:   "stream:error",
				Attrs: waBinary.Attrs{"code": "401"},
			},
			wantEvent:         "StreamError",
			wantCode:          "401",
			wantExpectDisconn: false,
		},
		{
			name: "unknown_code_999",
			node: &waBinary.Node{
				Tag:   "stream:error",
				Attrs: waBinary.Attrs{"code": "999"},
			},
			wantEvent:         "StreamError",
			wantCode:          "999",
			wantExpectDisconn: false,
		},
		{
			name:              "empty_stream_error",
			node:              &waBinary.Node{Tag: "stream:error"},
			wantEvent:         "StreamError",
			wantCode:          "",
			wantExpectDisconn: false,
		},
		{
			name: "conflict_without_type",
			node: &waBinary.Node{
				Tag:     "stream:error",
				Content: []waBinary.Node{{Tag: "conflict"}},
			},
			wantEvent:         "StreamError",
			wantCode:          "",
			wantExpectDisconn: false,
		},
		{
			name: "conflict_empty_type",
			node: &waBinary.Node{
				Tag:     "stream:error",
				Content: []waBinary.Node{{Tag: "conflict", Attrs: waBinary.Attrs{"type": ""}}},
			},
			wantEvent:         "StreamError",
			wantCode:          "",
			wantExpectDisconn: false,
		},
		{
			name: "conflict_without_type_and_code_401",
			node: &waBinary.Node{
				Tag:     "stream:error",
				Attrs:   waBinary.Attrs{"code": "401"},
				Content: []waBinary.Node{{Tag: "conflict"}},
			},
			wantEvent:         "StreamError",
			wantCode:          "401",
			wantExpectDisconn: false,
		},
		{
			name: "conflict_without_type_and_code_516",
			node: &waBinary.Node{
				Tag:     "stream:error",
				Attrs:   waBinary.Attrs{"code": "516"},
				Content: []waBinary.Node{{Tag: "conflict"}},
			},
			wantEvent:         "StreamError",
			wantCode:          "516",
			wantExpectDisconn: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cli, container, evts := newStreamErrorTestClient(t)
			cli.handleStreamError(context.Background(), tc.node)

			if got := container.deleteCalls.Load(); got != 0 {
				t.Fatalf("DeleteDevice calls = %d, want 0", got)
			}
			if cli.Store.Deleted {
				t.Fatal("device store must not be deleted")
			}
			if cli.isExpectedDisconnect() != tc.wantExpectDisconn {
				t.Fatalf("expectedDisconnect = %v, want %v", cli.isExpectedDisconnect(), tc.wantExpectDisconn)
			}

			switch tc.wantEvent {
			case "none":
				select {
				case evt := <-evts:
					t.Fatalf("unexpected event %T", evt)
				case <-time.After(50 * time.Millisecond):
				}
			case "StreamReplaced":
				select {
				case evt := <-evts:
					if _, ok := evt.(*events.StreamReplaced); !ok {
						t.Fatalf("emitted %T, want *events.StreamReplaced", evt)
					}
				case <-time.After(time.Second):
					t.Fatal("timed out waiting for StreamReplaced event")
				}
			case "ManualLoginReconnect":
				select {
				case evt := <-evts:
					if _, ok := evt.(*events.ManualLoginReconnect); !ok {
						t.Fatalf("emitted %T, want *events.ManualLoginReconnect", evt)
					}
				case <-time.After(time.Second):
					t.Fatal("timed out waiting for ManualLoginReconnect event")
				}
			case "StreamError":
				select {
				case evt := <-evts:
					se, ok := evt.(*events.StreamError)
					if !ok {
						t.Fatalf("emitted %T, want *events.StreamError", evt)
					}
					if se.Code != tc.wantCode {
						t.Fatalf("StreamError.Code = %q, want %q", se.Code, tc.wantCode)
					}
				case <-time.After(time.Second):
					t.Fatal("timed out waiting for StreamError event")
				}
			}
		})
	}
}
