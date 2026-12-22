// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"testing"
	"time"

	"golang.org/x/crypto/pbkdf2"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/util/keys"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func newPairCodeTestClient(t *testing.T) (*Client, *sentNodes, *phoneLinkingCache, chan *waBinary.Node) {
	t.Helper()
	dev := &store.Device{
		IdentityKey: keys.NewKeyPair(),
		NoiseKey:    keys.NewKeyPair(),
	}
	cli := NewClient(dev, waLog.Noop)
	cli.SynchronousAck = true
	cli.paired.Store(true)

	cache := &phoneLinkingCache{
		jid:         types.NewJID("15551234567", types.DefaultUserServer),
		keyPair:     keys.NewKeyPair(),
		linkingCode: "ABCDEFGH",
		pairingRef:  "ref-1234",
	}
	cli.phoneLinkingCache.Store(cache)

	iqs := make(chan *waBinary.Node, 4)
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		iqs <- node
		return iqResult(node)
	})
	return cli, sent, cache, iqs
}

func makePrimaryHelloNode(t *testing.T, cache *phoneLinkingCache) *waBinary.Node {
	t.Helper()
	primaryEphemeral := keys.NewKeyPair()
	primaryIdentity := keys.NewKeyPair()

	salt := bytes.Repeat([]byte{0x11}, 32)
	iv := bytes.Repeat([]byte{0x22}, 16)
	linkCodeKey := pbkdf2.Key([]byte(cache.linkingCode), salt, 2<<16, 32, sha256.New)
	block, err := aes.NewCipher(linkCodeKey)
	if err != nil {
		t.Fatal(err)
	}
	encryptedPub := make([]byte, 32)
	cipher.NewCTR(block, iv).XORKeyStream(encryptedPub, primaryEphemeral.Pub[:])
	wrapped := concatBytes(salt, iv, encryptedPub)

	return &waBinary.Node{
		Tag: "notification",
		Attrs: waBinary.Attrs{
			"id":   "NOTIF-PRIMARY-HELLO",
			"from": types.ServerJID,
			"type": "link_code_companion_reg",
		},
		Content: []waBinary.Node{{
			Tag:   "link_code_companion_reg",
			Attrs: waBinary.Attrs{"stage": "primary_hello"},
			Content: []waBinary.Node{
				{Tag: "link_code_pairing_ref", Content: []byte(cache.pairingRef)},
				{Tag: "link_code_pairing_wrapped_primary_ephemeral_pub", Content: wrapped},
				{Tag: "primary_identity_pub", Content: primaryIdentity.Pub[:]},
			},
		}},
	}
}

func TestHandleCodePairNotificationStage(t *testing.T) {
	t.Run("refresh_code_ignored_cleanly", func(t *testing.T) {
		cli, sent, cache, _ := newPairCodeTestClient(t)
		node := &waBinary.Node{
			Tag: "notification",
			Attrs: waBinary.Attrs{
				"id":   "NOTIF-REFRESH",
				"from": types.ServerJID,
				"type": "link_code_companion_reg",
			},
			Content: []waBinary.Node{{
				Tag: "link_code_companion_reg",
				Attrs: waBinary.Attrs{
					"stage":                "refresh_code",
					"force_manual_refresh": "false",
				},
				Content: []waBinary.Node{
					{Tag: "link_code_pairing_ref", Content: []byte(cache.pairingRef)},
				},
			}},
		}
		if err := cli.handleCodePairNotification(context.Background(), node); err != nil {
			t.Fatalf("handleCodePairNotification(refresh_code) error = %v, want nil", err)
		}
		if !cli.paired.Load() {
			t.Fatal("refresh_code should not clear cli.paired")
		}
		if len(sent.iqs()) != 0 {
			t.Fatalf("refresh_code sent %d IQs, want 0", len(sent.iqs()))
		}
	})

	for _, stage := range []string{"", "unknown_stage"} {
		name := "missing_stage"
		if stage != "" {
			name = "unknown_stage"
		}
		t.Run(name, func(t *testing.T) {
			cli, sent, _, _ := newPairCodeTestClient(t)
			attrs := waBinary.Attrs{}
			if stage != "" {
				attrs["stage"] = stage
			}
			node := &waBinary.Node{
				Tag: "notification",
				Attrs: waBinary.Attrs{
					"id":   "NOTIF-BAD-STAGE",
					"from": types.ServerJID,
					"type": "link_code_companion_reg",
				},
				Content: []waBinary.Node{{
					Tag:   "link_code_companion_reg",
					Attrs: attrs,
				}},
			}
			if err := cli.handleCodePairNotification(context.Background(), node); err == nil {
				t.Fatalf("handleCodePairNotification(stage=%q) = nil, want error", stage)
			}
			if !cli.paired.Load() {
				t.Fatalf("stage=%q should not clear cli.paired", stage)
			}
			if len(sent.iqs()) != 0 {
				t.Fatalf("stage=%q sent %d IQs, want 0", stage, len(sent.iqs()))
			}
		})
	}

	t.Run("primary_hello_sends_companion_finish", func(t *testing.T) {
		cli, sent, cache, _ := newPairCodeTestClient(t)
		node := makePrimaryHelloNode(t, cache)
		if err := cli.handleCodePairNotification(context.Background(), node); err != nil {
			t.Fatalf("handleCodePairNotification(primary_hello) error = %v", err)
		}
		if cli.paired.Load() {
			t.Fatal("primary_hello should reset cli.paired before companion_finish")
		}
		if len(cli.Store.AdvSecretKey) != 32 {
			t.Fatalf("AdvSecretKey len = %d, want 32", len(cli.Store.AdvSecretKey))
		}
		iqs := sent.iqs()
		if len(iqs) != 1 {
			t.Fatalf("sent %d IQs, want 1", len(iqs))
		}
		reg, ok := iqs[0].GetOptionalChildByTag("link_code_companion_reg")
		if !ok || reg.AttrGetter().OptionalString("stage") != "companion_finish" {
			t.Fatalf("unexpected companion_finish IQ: %s", iqs[0])
		}
	})
}

func TestHandleNotificationCodePairStageAck(t *testing.T) {
	t.Run("refresh_code_acks_zero", func(t *testing.T) {
		cli, sent, cache, _ := newPairCodeTestClient(t)
		node := &waBinary.Node{
			Tag: "notification",
			Attrs: waBinary.Attrs{
				"id":   "NOTIF-REFRESH",
				"from": types.ServerJID,
				"type": "link_code_companion_reg",
			},
			Content: []waBinary.Node{{
				Tag:   "link_code_companion_reg",
				Attrs: waBinary.Attrs{"stage": "refresh_code"},
				Content: []waBinary.Node{
					{Tag: "link_code_pairing_ref", Content: []byte(cache.pairingRef)},
				},
			}},
		}
		cli.handleNotification(context.Background(), node)
		sent.mu.Lock()
		nodes := append([]*waBinary.Node(nil), sent.nodes...)
		sent.mu.Unlock()
		if len(nodes) != 1 || nodes[0].Tag != "ack" {
			t.Fatalf("sent nodes = %v, want single ack", sent.tags())
		}
		if code := nodes[0].AttrGetter().OptionalInt("error"); code != 0 {
			t.Fatalf("ack error = %d, want 0", code)
		}
		if !cli.paired.Load() {
			t.Fatal("refresh_code should not clear cli.paired")
		}
	})

	for _, tc := range []struct {
		name    string
		content []waBinary.Node
	}{
		{
			name:    "missing_child_nacks_487",
			content: nil,
		},
		{
			name:    "missing_stage_nacks_487",
			content: []waBinary.Node{{Tag: "link_code_companion_reg"}},
		},
		{
			name: "unknown_stage_nacks_487",
			content: []waBinary.Node{{
				Tag:   "link_code_companion_reg",
				Attrs: waBinary.Attrs{"stage": "unexpected"},
			}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli, sent, _, _ := newPairCodeTestClient(t)
			node := &waBinary.Node{
				Tag: "notification",
				Attrs: waBinary.Attrs{
					"id":   "NOTIF-BAD",
					"from": types.ServerJID,
					"type": "link_code_companion_reg",
				},
				Content: tc.content,
			}
			cli.handleNotification(context.Background(), node)
			sent.mu.Lock()
			nodes := append([]*waBinary.Node(nil), sent.nodes...)
			sent.mu.Unlock()
			if len(nodes) != 1 || nodes[0].Tag != "ack" {
				t.Fatalf("sent nodes = %v, want single ack", sent.tags())
			}
			if code := nodes[0].AttrGetter().OptionalInt("error"); code != NackParsingError {
				t.Fatalf("ack error = %d, want %d", code, NackParsingError)
			}
			if !cli.paired.Load() {
				t.Fatal("invalid stage should not clear cli.paired")
			}
		})
	}

	t.Run("primary_hello_acks_zero_and_dispatches", func(t *testing.T) {
		cli, sent, cache, iqs := newPairCodeTestClient(t)
		node := makePrimaryHelloNode(t, cache)
		cli.handleNotification(context.Background(), node)

		select {
		case iq := <-iqs:
			reg, ok := iq.GetOptionalChildByTag("link_code_companion_reg")
			if !ok || reg.AttrGetter().OptionalString("stage") != "companion_finish" {
				t.Fatalf("unexpected IQ: %s", iq)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for companion_finish IQ")
		}

		sent.mu.Lock()
		var acks []*waBinary.Node
		for _, n := range sent.nodes {
			if n.Tag == "ack" {
				acks = append(acks, n)
			}
		}
		sent.mu.Unlock()
		if len(acks) != 1 {
			t.Fatalf("acks = %d, want 1", len(acks))
		}
		if code := acks[0].AttrGetter().OptionalInt("error"); code != 0 {
			t.Fatalf("ack error = %d, want 0", code)
		}
	})
}
