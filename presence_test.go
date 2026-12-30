// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type presenceTestStore struct {
	*store.NoopStore
	lids       map[string]types.JID
	lidErr     error
	lidLookups int
	tokens     map[string]*store.PrivacyToken
}

func (s *presenceTestStore) GetLIDForPN(_ context.Context, pn types.JID) (types.JID, error) {
	s.lidLookups++
	if s.lidErr != nil {
		return types.EmptyJID, s.lidErr
	}
	return s.lids[pn.User], nil
}

func (s *presenceTestStore) GetPrivacyToken(_ context.Context, user types.JID) (*store.PrivacyToken, error) {
	if s.tokens == nil {
		return nil, nil
	}
	return s.tokens[user.ToNonAD().String()], nil
}

func newPresenceTestClient(ps *presenceTestStore) (*Client, *sentNodes) {
	ownJID := types.NewJID("15550000000", types.DefaultUserServer)
	device := &store.Device{
		ID:            &ownJID,
		LIDs:          ps,
		PrivacyTokens: ps,
	}
	cli := NewClient(device, waLog.Noop)
	sent := &sentNodes{}
	cli.testSendHook = sent.hook
	return cli, sent
}

func TestSubscribePresenceResolvesPhoneNumberToLID(t *testing.T) {
	pn := types.NewJID("15551234567", types.DefaultUserServer)
	lid := types.NewJID("100000011111111", types.HiddenUserServer)
	wantToken := []byte{0x01, 0x02, 0x03}
	ps := &presenceTestStore{
		NoopStore: &store.NoopStore{},
		lids:      map[string]types.JID{pn.User: lid},
		tokens: map[string]*store.PrivacyToken{
			lid.String(): {
				User:      lid,
				Token:     wantToken,
				Timestamp: time.Now(),
			},
		},
	}
	cli, sent := newPresenceTestClient(ps)

	if err := cli.SubscribePresence(context.Background(), pn); err != nil {
		t.Fatalf("SubscribePresence returned error: %v", err)
	}
	if len(sent.nodes) != 1 {
		t.Fatalf("sent %d nodes, want 1", len(sent.nodes))
	}
	node := sent.nodes[0]
	if node.Tag != "presence" || node.Attrs["type"] != "subscribe" {
		t.Fatalf("unexpected node: tag=%q attrs=%v", node.Tag, node.Attrs)
	}
	if got := node.Attrs["to"]; got != lid {
		t.Fatalf("presence to = %v, want %v", got, lid)
	}
	tcNode, ok := node.GetOptionalChildByTag("tctoken")
	if !ok {
		t.Fatal("expected tctoken child node")
	}
	gotToken, _ := tcNode.Content.([]byte)
	if !bytes.Equal(gotToken, wantToken) {
		t.Fatalf("tctoken = %x, want %x", gotToken, wantToken)
	}
}

func TestSubscribePresenceFallsBackToPhoneWithoutKnownLID(t *testing.T) {
	pn := types.NewJID("15551234567", types.DefaultUserServer)
	for _, tc := range []struct {
		name   string
		lidErr error
	}{
		{name: "empty mapping"},
		{name: "lookup error", lidErr: errors.New("store unavailable")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ps := &presenceTestStore{
				NoopStore: &store.NoopStore{},
				lidErr:    tc.lidErr,
			}
			cli, sent := newPresenceTestClient(ps)

			if err := cli.SubscribePresence(context.Background(), pn); err != nil {
				t.Fatalf("SubscribePresence returned error: %v", err)
			}
			if len(sent.nodes) != 1 {
				t.Fatalf("sent %d nodes, want 1", len(sent.nodes))
			}
			if got := sent.nodes[0].Attrs["to"]; got != pn {
				t.Fatalf("presence to = %v, want %v", got, pn)
			}
		})
	}
}

func TestSubscribePresenceLeavesLIDGroupAndMessengerUnchanged(t *testing.T) {
	pn := types.NewJID("15551234567", types.DefaultUserServer)
	lid := types.NewJID("100000011111111", types.HiddenUserServer)
	group := types.NewJID("120363000000000000", types.GroupServer)

	t.Run("lid", func(t *testing.T) {
		ps := &presenceTestStore{
			NoopStore: &store.NoopStore{},
			lids:      map[string]types.JID{pn.User: lid},
		}
		cli, sent := newPresenceTestClient(ps)
		if err := cli.SubscribePresence(context.Background(), lid); err != nil {
			t.Fatalf("SubscribePresence returned error: %v", err)
		}
		if ps.lidLookups != 0 {
			t.Fatalf("lidLookups = %d, want 0", ps.lidLookups)
		}
		if got := sent.nodes[0].Attrs["to"]; got != lid {
			t.Fatalf("presence to = %v, want %v", got, lid)
		}
	})

	t.Run("group", func(t *testing.T) {
		ps := &presenceTestStore{
			NoopStore: &store.NoopStore{},
			lids:      map[string]types.JID{pn.User: lid},
		}
		cli, sent := newPresenceTestClient(ps)
		if err := cli.SubscribePresence(context.Background(), group); err != nil {
			t.Fatalf("SubscribePresence returned error: %v", err)
		}
		if ps.lidLookups != 0 {
			t.Fatalf("lidLookups = %d, want 0", ps.lidLookups)
		}
		if got := sent.nodes[0].Attrs["to"]; got != group {
			t.Fatalf("presence to = %v, want %v", got, group)
		}
	})

	t.Run("messenger", func(t *testing.T) {
		ps := &presenceTestStore{
			NoopStore: &store.NoopStore{},
			lids:      map[string]types.JID{pn.User: lid},
		}
		cli, sent := newPresenceTestClient(ps)
		cli.MessengerConfig = &MessengerConfig{}
		if err := cli.SubscribePresence(context.Background(), pn); err != nil {
			t.Fatalf("SubscribePresence returned error: %v", err)
		}
		if got := sent.nodes[0].Attrs["to"]; got != pn {
			t.Fatalf("presence to = %v, want %v", got, pn)
		}
	})
}
