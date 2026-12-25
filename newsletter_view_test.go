// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
)

func TestNewsletterMarkViewed(t *testing.T) {
	jid := types.NewJID("123", types.NewsletterServer)
	for _, tc := range []struct {
		name string
		want error
	}{
		{"ack", nil},
		{"reject", ErrServerReturnedError},
		{"invalid", ErrServerReturnedError},
		{"bad error code", ErrServerReturnedError},
		{"cancel", context.Canceled},
		{"timeout", ErrMessageTimedOut},
		{"disconnect", &DisconnectedError{Action: "newsletter view receipt"}},
		{"send error", ErrNotConnected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				cli := &Client{uniqueID: "view-"}
				var sent sentNodes
				cli.testSendHook = func(data []byte) error {
					if err := sent.hook(data); err != nil {
						return err
					}
					ack := &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"id": "view-1", "from": jid, "class": "receipt", "type": "view"}}
					switch tc.name {
					case "cancel":
						cancel()
						return nil
					case "timeout":
						return nil
					case "disconnect":
						cli.clearResponseWaiters(xmlStreamEndNode)
						return nil
					case "send error":
						return ErrNotConnected
					case "reject":
						ack.Attrs["error"] = "500"
					case "bad error code":
						ack.Attrs["error"] = "invalid"
					case "invalid":
						delete(ack.Attrs, "class")
					}
					if !cli.receiveResponse(ctx, ack) {
						t.Fatal("missing waiter")
					}
					return nil
				}
				start := time.Now()
				err := cli.NewsletterMarkViewed(ctx, jid, []types.MessageServerID{7, 9})
				if !errors.Is(err, tc.want) {
					t.Errorf("got %v, want %v", err, tc.want)
				}
				if tc.name == "timeout" && time.Since(start) != defaultRequestTimeout {
					t.Error("wrong receipt deadline")
				}
				if len(cli.responseWaiters) != 0 {
					t.Error("waiter left behind")
				}
				want := &waBinary.Node{
					Tag:   "receipt",
					Attrs: waBinary.Attrs{"id": "view-1", "type": "view", "to": jid},
					Content: []waBinary.Node{{
						Tag: "list",
						Content: []waBinary.Node{
							{Tag: "item", Attrs: waBinary.Attrs{"server_id": "7"}},
							{Tag: "item", Attrs: waBinary.Attrs{"server_id": "9"}},
						},
					}},
				}
				if len(sent.nodes) != 1 || !reflect.DeepEqual(sent.nodes[0], want) {
					t.Errorf("sent %v, want %v", sent.nodes, want)
				}
			})
		})
	}
}
