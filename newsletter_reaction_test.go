// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func newNewsletterReactionTestClient() *Client {
	ownJID := types.NewJID("15550001111", types.DefaultUserServer)
	dev := &store.Device{ID: &ownJID}
	return NewClient(dev, waLog.Noop)
}

func decodeSentNode(raw []byte) (*waBinary.Node, error) {
	unpacked, err := waBinary.Unpack(raw)
	if err != nil {
		return nil, err
	}
	return waBinary.Unmarshal(unpacked)
}

func TestNewsletterSendReactionWaitsForAckAndChecksStanza(t *testing.T) {
	newsletterJID := types.NewJID("120363000000000000", types.NewsletterServer)

	t.Run("add reaction", func(t *testing.T) {
		cli := newNewsletterReactionTestClient()
		sent := make(chan *waBinary.Node, 1)
		cli.testSendHook = func(raw []byte) error {
			node, err := decodeSentNode(raw)
			if err != nil {
				return err
			}
			sent <- node
			return nil
		}

		done := make(chan error, 1)
		go func() {
			done <- cli.NewsletterSendReaction(context.Background(), newsletterJID, 42, "👍", "react-1")
		}()

		var node *waBinary.Node
		select {
		case node = <-sent:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for outbound reaction node")
		}

		if node.Tag != "message" {
			t.Fatalf("tag = %q, want message", node.Tag)
		}
		ag := node.AttrGetter()
		if got := ag.JID("to"); got != newsletterJID {
			t.Fatalf("to = %v, want %v", got, newsletterJID)
		}
		if got := ag.String("id"); got != "react-1" {
			t.Fatalf("id = %q, want react-1", got)
		}
		if got := ag.Int("server_id"); got != 42 {
			t.Fatalf("server_id = %d, want 42", got)
		}
		if got := ag.String("type"); got != "reaction" {
			t.Fatalf("type = %q, want reaction", got)
		}
		if got := ag.OptionalString("edit"); got != "" {
			t.Fatalf("edit = %q, want empty for add reaction", got)
		}
		children := node.GetChildren()
		if len(children) != 1 || children[0].Tag != "reaction" {
			t.Fatalf("children = %+v, want single <reaction>", children)
		}
		if got := children[0].AttrGetter().String("code"); got != "👍" {
			t.Fatalf("reaction code = %q, want 👍", got)
		}

		select {
		case err := <-done:
			t.Fatalf("NewsletterSendReaction returned before server ack (err=%v)", err)
		case <-time.After(25 * time.Millisecond):
		}

		ack := &waBinary.Node{
			Tag: "ack",
			Attrs: waBinary.Attrs{
				"id":    "react-1",
				"from":  newsletterJID,
				"class": "message",
				"t":     "1700000000",
			},
		}
		if !cli.receiveResponse(context.Background(), ack) {
			t.Fatal("no response waiter registered for reaction ack")
		}

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("NewsletterSendReaction() = %v, want nil", err)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for NewsletterSendReaction to return after ack")
		}
	})

	t.Run("remove reaction with generated id", func(t *testing.T) {
		cli := newNewsletterReactionTestClient()
		var gotNode *waBinary.Node
		cli.testSendHook = func(raw []byte) error {
			node, err := decodeSentNode(raw)
			if err != nil {
				return err
			}
			gotNode = node
			id := node.AttrGetter().String("id")
			ack := &waBinary.Node{
				Tag: "ack",
				Attrs: waBinary.Attrs{
					"id":    id,
					"from":  newsletterJID,
					"class": "message",
					"t":     "1700000001",
				},
			}
			if !cli.receiveResponse(context.Background(), ack) {
				t.Error("no response waiter registered for reaction revoke ack")
			}
			return nil
		}

		if err := cli.NewsletterSendReaction(context.Background(), newsletterJID, 99, "", ""); err != nil {
			t.Fatalf("NewsletterSendReaction(remove) = %v, want nil", err)
		}
		if gotNode == nil {
			t.Fatal("no outbound node captured")
		}
		ag := gotNode.AttrGetter()
		if ag.String("id") == "" {
			t.Fatal("expected generated message id")
		}
		if got := ag.String("edit"); got != string(types.EditAttributeSenderRevoke) {
			t.Fatalf("edit = %q, want %q", got, types.EditAttributeSenderRevoke)
		}
		if got := ag.Int("server_id"); got != 99 {
			t.Fatalf("server_id = %d, want 99", got)
		}
		children := gotNode.GetChildren()
		if len(children) != 1 || children[0].Tag != "reaction" {
			t.Fatalf("children = %+v, want single <reaction>", children)
		}
		if _, hasCode := children[0].Attrs["code"]; hasCode {
			t.Fatalf("unexpected code attr on reaction revoke: %+v", children[0].Attrs)
		}
	})
}

func TestNewsletterSendReactionSurfacesServerErrors(t *testing.T) {
	newsletterJID := types.NewJID("120363000000000000", types.NewsletterServer)
	cases := []struct {
		name      string
		errorAttr string
	}{
		{name: "404", errorAttr: "404"},
		{name: "405", errorAttr: "405"},
		{name: "406", errorAttr: "406"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cli := newNewsletterReactionTestClient()
			cli.testSendHook = func(raw []byte) error {
				node, err := decodeSentNode(raw)
				if err != nil {
					return err
				}
				ack := &waBinary.Node{
					Tag: "ack",
					Attrs: waBinary.Attrs{
						"id":    node.AttrGetter().String("id"),
						"from":  newsletterJID,
						"class": "message",
						"error": tc.errorAttr,
						"t":     "1700000000",
					},
				}
				if !cli.receiveResponse(context.Background(), ack) {
					t.Error("no response waiter registered for negative ack")
				}
				return nil
			}

			err := cli.NewsletterSendReaction(context.Background(), newsletterJID, 42, "🔥", "react-err-"+tc.name)
			if !errors.Is(err, ErrServerReturnedError) {
				t.Fatalf("error = %v, want ErrServerReturnedError", err)
			}
			if !strings.Contains(err.Error(), tc.errorAttr) {
				t.Fatalf("error = %q, want it to contain %q", err.Error(), tc.errorAttr)
			}
		})
	}
}

func TestNewsletterSendReactionContextCancelCleansUpWaiter(t *testing.T) {
	cli := newNewsletterReactionTestClient()
	newsletterJID := types.NewJID("120363000000000000", types.NewsletterServer)
	sent := make(chan struct{}, 1)
	cli.testSendHook = func(raw []byte) error {
		sent <- struct{}{}
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- cli.NewsletterSendReaction(ctx, newsletterJID, 42, "❤️", "react-cancel")
	}()

	select {
	case <-sent:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for outbound node")
	}
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for canceled call to return")
	}

	cli.responseWaitersLock.Lock()
	_, exists := cli.responseWaiters["react-cancel"]
	cli.responseWaitersLock.Unlock()
	if exists {
		t.Fatal("response waiter was not cleaned up after context cancellation")
	}
}

func TestNewsletterSendReactionAuthDisconnectReturnsError(t *testing.T) {
	cli := newNewsletterReactionTestClient()
	newsletterJID := types.NewJID("120363000000000000", types.NewsletterServer)
	cli.testSendHook = func(raw []byte) error {
		cli.clearResponseWaiters(&waBinary.Node{
			Tag:   "stream:error",
			Attrs: waBinary.Attrs{"code": "401"},
		})
		return nil
	}

	err := cli.NewsletterSendReaction(context.Background(), newsletterJID, 42, "🎉", "react-disc")
	var discErr *DisconnectedError
	if !errors.As(err, &discErr) {
		t.Fatalf("error = %v, want *DisconnectedError", err)
	}
}

func TestNewsletterSendReactionNilClient(t *testing.T) {
	var cli *Client
	err := cli.NewsletterSendReaction(context.Background(), types.NewJID("1", types.NewsletterServer), 1, "👍", "id")
	if !errors.Is(err, ErrClientIsNil) {
		t.Fatalf("error = %v, want ErrClientIsNil", err)
	}
}
