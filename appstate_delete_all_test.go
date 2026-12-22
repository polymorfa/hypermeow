// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"testing"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func TestHandleAppStateNotificationDeleteAllData(t *testing.T) {
	cli := &Client{Log: waLog.Noop}
	var got []*events.AppStateDeleteAllData
	cli.AddEventHandler(func(evt any) {
		if del, ok := evt.(*events.AppStateDeleteAllData); ok {
			got = append(got, del)
		}
	})

	node := &waBinary.Node{
		Tag: "notification",
		Attrs: waBinary.Attrs{
			"from": types.ServerJID,
			"type": "server_sync",
			"id":   "notif-1",
			"t":    "1700000000",
		},
		Content: []waBinary.Node{{Tag: "delete_all_data"}},
	}
	if !cli.handleAppStateNotification(context.Background(), node) {
		t.Fatal("handleAppStateNotification returned false, want true")
	}
	if len(got) != 1 {
		t.Fatalf("event count = %d, want 1", len(got))
	}
	if want := time.Unix(1700000000, 0); !got[0].Timestamp.Equal(want) {
		t.Fatalf("timestamp = %v, want %v", got[0].Timestamp, want)
	}

	// Missing optional timestamp should not fail and should yield zero timestamp.
	noTS := &waBinary.Node{
		Tag:     "notification",
		Attrs:   waBinary.Attrs{"from": types.ServerJID, "type": "server_sync", "id": "notif-2"},
		Content: []waBinary.Node{{Tag: "delete_all_data"}},
	}
	if !cli.handleAppStateNotification(context.Background(), noTS) {
		t.Fatal("handleAppStateNotification returned false without timestamp")
	}
	if len(got) != 2 || !got[1].Timestamp.IsZero() {
		t.Fatalf("second event = %#v, want zero timestamp", got)
	}

	// Notification without delete_all_data must not emit AppStateDeleteAllData.
	plain := &waBinary.Node{
		Tag:   "notification",
		Attrs: waBinary.Attrs{"from": types.ServerJID, "type": "server_sync", "id": "notif-3", "t": "1700000001"},
	}
	if !cli.handleAppStateNotification(context.Background(), plain) {
		t.Fatal("handleAppStateNotification returned false for empty notification")
	}
	if len(got) != 2 {
		t.Fatalf("unexpected event emitted for plain notification: %d", len(got))
	}
}

func TestHandleAppStateNotificationDeleteAllDataCancelAck(t *testing.T) {
	cli := &Client{Log: waLog.Noop}
	cli.AddEventHandlerWithSuccessStatus(func(evt any) bool {
		_, ok := evt.(*events.AppStateDeleteAllData)
		return !ok
	})

	node := &waBinary.Node{
		Tag:     "notification",
		Attrs:   waBinary.Attrs{"from": types.ServerJID, "type": "server_sync", "id": "notif-cancel", "t": "1700000000"},
		Content: []waBinary.Node{{Tag: "delete_all_data"}},
	}
	if cli.handleAppStateNotification(context.Background(), node) {
		t.Fatal("handleAppStateNotification returned true when handler requested ack cancellation")
	}
}
