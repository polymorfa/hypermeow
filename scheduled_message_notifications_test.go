// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"encoding/base64"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func TestHandleMexScheduledMessagePostNotificationIsNotDeliveredMessage(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status string
		wantOK bool
	}{
		{"success", "SUCCESS", true},
		{"failed", "FAILED", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := NewClient(&store.Device{}, waLog.Noop)
			var dispatched []any
			cli.AddEventHandler(func(evt any) { dispatched = append(dispatched, evt) })

			cli.handleMexNotification(context.Background(), &waBinary.Node{
				Tag:   "notification",
				Attrs: waBinary.Attrs{"type": "mex", "t": "1700000000"},
				Content: []waBinary.Node{{
					Tag:     "update",
					Attrs:   waBinary.Attrs{"op_name": "NotificationScheduledMessagePost"},
					Content: []byte(`{"data":{"xwa2_notify_scheduled_message_post":{"rkid":"rk-post-1","status":"` + tc.status + `"}}}`),
				}},
			})

			if len(dispatched) != 1 {
				t.Fatalf("expected 1 dispatched event, got %d", len(dispatched))
			}
			if _, isMsg := dispatched[0].(*events.Message); isMsg {
				t.Fatal("scheduled message post notification must not dispatch *events.Message")
			}
			got, ok := dispatched[0].(*events.ScheduledMessagePost)
			if !ok {
				t.Fatalf("expected *events.ScheduledMessagePost, got %T", dispatched[0])
			}
			if got.RevealKeyID != "rk-post-1" || got.Status != events.ScheduledMessagePostStatus(tc.status) || got.IsSuccess() != tc.wantOK {
				t.Fatalf("unexpected ScheduledMessagePost: %+v", got)
			}
			if got.Mex.OpName != "NotificationScheduledMessagePost" || got.Mex.Timestamp.Unix() != 1700000000 {
				t.Fatalf("unexpected Mex metadata: %+v", got.Mex)
			}
		})
	}
}

func TestHandleMexScheduledMessageRevealNotification(t *testing.T) {
	rawKey := make([]byte, 32)
	for i := range rawKey {
		rawKey[i] = byte(i + 1)
	}
	encodedKey := base64.RawURLEncoding.EncodeToString(rawKey)

	cli := NewClient(&store.Device{}, waLog.Noop)
	var dispatched []any
	cli.AddEventHandler(func(evt any) { dispatched = append(dispatched, evt) })

	cli.handleMexNotification(context.Background(), &waBinary.Node{
		Tag:   "notification",
		Attrs: waBinary.Attrs{"type": "mex", "t": "1700000100"},
		Content: []waBinary.Node{{
			Tag:   "update",
			Attrs: waBinary.Attrs{"op_name": "NotificationScheduledMessageReveal"},
			Content: []byte(`{"data":{"xwa2_notify_scheduled_message_reveal":{"chat_jid":"100000000000002@lid","rk":"` +
				encodedKey + `","rkid":"rk-reveal-1","st":"1900000000"}}}`),
		}},
	})

	if len(dispatched) != 1 {
		t.Fatalf("expected 1 dispatched event, got %d", len(dispatched))
	}
	got, ok := dispatched[0].(*events.ScheduledMessageReveal)
	if !ok {
		t.Fatalf("expected *events.ScheduledMessageReveal, got %T", dispatched[0])
	}
	if got.RevealKeyID != "rk-reveal-1" || !bytes.Equal(got.RevealKey, rawKey) ||
		got.ChatJID.String() != "100000000000002@lid" || got.ScheduledAt.Unix() != 1900000000 {
		t.Fatalf("unexpected ScheduledMessageReveal: %+v", got)
	}
	if got.Mex.OpName != "NotificationScheduledMessageReveal" || got.Mex.Timestamp.Unix() != 1700000100 {
		t.Fatalf("unexpected Mex metadata: %+v", got.Mex)
	}
}

func TestHandleMexScheduledMessageNotificationsDropMalformed(t *testing.T) {
	shortKey := base64.RawURLEncoding.EncodeToString(make([]byte, 16))
	badPayloads := []struct {
		opName string
		body   string
	}{
		{"NotificationScheduledMessagePost", `{"data":{"xwa2_notify_scheduled_message_post":{"rkid":"rk-1"}}}`},
		{"NotificationScheduledMessagePost", `{"data":{"xwa2_notify_scheduled_message_post":{"status":"SUCCESS"}}}`},
		{"NotificationScheduledMessageReveal", `{"data":{"xwa2_notify_scheduled_message_reveal":{"rkid":"rk-1","rk":"` + shortKey + `"}}}`},
		{"NotificationScheduledMessageReveal", `{"data":{"xwa2_notify_scheduled_message_reveal":{"rkid":"rk-1"}}}`},
	}

	for _, tc := range badPayloads {
		cli := NewClient(&store.Device{}, waLog.Noop)
		var dispatched int
		cli.AddEventHandler(func(any) { dispatched++ })
		cli.handleMexNotification(context.Background(), &waBinary.Node{
			Tag:   "notification",
			Attrs: waBinary.Attrs{"type": "mex", "t": "1700000000"},
			Content: []waBinary.Node{{
				Tag:     "update",
				Attrs:   waBinary.Attrs{"op_name": tc.opName},
				Content: []byte(tc.body),
			}},
		})
		if dispatched != 0 {
			t.Fatalf("malformed %s payload %s dispatched %d event(s)", tc.opName, tc.body, dispatched)
		}
	}
}
