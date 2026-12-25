// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

// A message under the LID starts a session while a send to the phone number
// looks up that LID. The send uses it instead of the older one it moves there.
func TestFanoutKeepsLIDSessionStartedDuringLookup(t *testing.T) {
	ctx := context.Background()
	pn, lid := pnDevice("15550000002", 0), lidDevice("200000000000002", 0)
	companionPN, companionLID := pnDevice(pn.User, 3), lidDevice(lid.User, 3)
	for name, reinstalled := range map[string]bool{"same identity": false, "reinstalled": true} {
		t.Run(name, func(t *testing.T) {
			cli := NewClient(newSQLTestDevice(t, pnDevice("15550000001", 7), lidDevice("100000000000001", 7)), waLog.Noop)
			old := newPQPeer(t, pn, true)
			old.startSession(t, cli, ctx)
			current := old
			if reinstalled {
				current = newPQPeer(t, lid, true)
			}
			companion := newPQPeer(t, companionLID, true)
			started := false
			installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
				if node.AttrGetter().String("xmlns") != "usync" {
					return answerBundles(t, node, companion)
				}
				onLID := *current
				onLID.jid = lid
				onLID.startSession(t, cli, ctx)
				started = true
				return usyncResult(node, waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": pn}, Content: []waBinary.Node{
					{Tag: "lid", Attrs: waBinary.Attrs{"val": lid}},
				}})
			})
			nodes, _, err := cli.encryptMessageForDevices(ctx, []types.JID{pn, companionPN}, "3EB0S1", []byte("sent"), nil, waBinary.Attrs{})
			if err != nil || len(nodes) != 2 || !started {
				t.Fatalf("%d nodes, %v", len(nodes), err)
			}
			if got, err := decryptAs(current.device, cli.getOwnLID(), encFor(t, nodes, pn)); err != nil || got != "sent" {
				t.Fatalf("peer read %q, %v", got, err)
			}
		})
	}
}

// A contact saved by phone number has a session there. Its status goes to the
// LID with that session, without a prekey request.
func TestStatusUsesSessionOfPhoneNumber(t *testing.T) {
	for name, list := range map[string][]types.JID{
		"contact":                {},
		"listed by phone number": {alicePN},
		"listed by LID first":    {aliceLID, alicePN},
	} {
		t.Run(name, func(t *testing.T) { testStatusUsesSessionOfPhoneNumber(t, list) })
	}
}

func testStatusUsesSessionOfPhoneNumber(t *testing.T, list []types.JID) {
	t.Helper()
	ctx := context.Background()
	cli := NewClient(newSQLTestDevice(t, pnDevice("15550000001", 7), lidDevice("100000000000001", 7)), waLog.Noop)
	peer := newPQPeer(t, alicePN, true)
	peer.startSession(t, cli, ctx)
	if err := cli.Store.LIDs.PutLIDMapping(ctx, aliceLID, alicePN); err != nil {
		t.Fatal(err)
	}
	if err := cli.Store.Contacts.PutContactName(ctx, alicePN, "Alice", "Alice"); err != nil {
		t.Fatal(err)
	}
	for _, jid := range []types.JID{aliceLID, cli.getOwnLID().ToNonAD()} {
		putBoundedCache(ensureMap(&cli.userDevicesCache), jid, deviceCache{devices: []types.JID{jid}}, maxUserDeviceCacheEntries)
	}
	privacy := waBinary.Node{Tag: "list", Attrs: waBinary.Attrs{"type": "contacts", "default": "true"}}
	if len(list) > 0 {
		var users []waBinary.Node
		for _, jid := range list {
			users = append(users, waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": jid}})
		}
		privacy.Attrs["type"], privacy.Content = "whitelist", users
	}
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		if node.AttrGetter().String("xmlns") == "status" {
			return iqResult(node, waBinary.Node{Tag: "privacy", Content: []waBinary.Node{privacy}})
		}
		return iqError(node)
	})
	ctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond) // no ack arrives
	defer cancel()
	_, _ = cli.SendMessage(ctx, types.StatusBroadcastJID, &waE2E.Message{Conversation: new("hi")})
	var recipients []types.JID
	for _, node := range sent.nodes {
		if node.Tag == "message" {
			participants := node.GetChildByTag("participants")
			for _, to := range participants.GetChildrenByTag("to") {
				recipients = append(recipients, to.AttrGetter().JID("jid"))
			}
		}
	}
	if !slices.Contains(recipients, aliceLID) {
		t.Fatalf("status went to %v", recipients)
	}
}

type agentLIDs struct{ *lidMapStub }

func (a agentLIDs) GetManyLIDsForPNs(ctx context.Context, pns []types.JID) (map[types.JID]types.JID, error) {
	lids, err := a.lidMapStub.GetManyLIDsForPNs(ctx, pns)
	for pn, lid := range lids {
		lid.RawAgent = 1
		lids[pn] = lid
	}
	return lids, err
}

// The bundle for the LID is found also if the store returns it with an agent.
func TestFanoutWithAgentInStoredLID(t *testing.T) {
	pn, lid := pnDevice("15550000002", 0), lidDevice("200000000000002", 0)
	cli, _ := newPreKeyFetchClient(t, map[string]string{})
	cli.Store.LIDs = agentLIDs{newLIDMapStub(map[string]string{pn.User: lid.User})}
	installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node { return answerPreKeys(t, node) })
	nodes, err := fanouts["v2"](context.Background(), cli, pn)
	if err != nil || len(nodes) != 1 {
		t.Fatalf("%d nodes, %v", len(nodes), err)
	}
}

// A store that can not move sessions does not stop a send.
func TestFanoutWithoutMigrationSupport(t *testing.T) {
	pn, lid := pnDevice("15550000002", 0), lidDevice("200000000000002", 0)
	cli, mem := newPreKeyFetchClient(t, map[string]string{pn.User: lid.User})
	cli.Store.Sessions = failingMigrationStore{mem, fmt.Errorf("custom store: %w", store.ErrUnsupportedSignalStoreOperation)}
	installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node { return answerPreKeys(t, node) })
	nodes, err := fanouts["v2"](context.Background(), cli, pn)
	if err != nil || len(nodes) != 1 {
		t.Fatalf("%d nodes, %v", len(nodes), err)
	}
}

// Sessions with the same device exist under its phone number and its LID. After
// the move the client reads the peer's newest session and then sends with it,
// whichever address that was, also if the peer was reinstalled in between.
func TestMigrationKeepsNewestSession(t *testing.T) {
	ctx := context.Background()
	pn, lid := pnDevice("15550000002", 2), lidDevice("200000000000002", 2)
	for name, test := range map[string]struct {
		older, newer types.JID
		reinstalled  bool
	}{
		"phone number is newer": {lid, pn, false},
		"LID is newer":          {pn, lid, false},
		"phone number is newer, after a reinstallation": {lid, pn, true},
		"LID is newer, after a reinstallation":          {pn, lid, true},
	} {
		t.Run(name, func(t *testing.T) {
			cli := NewClient(newSQLTestDevice(t, pnDevice("15550000001", 7), lidDevice("100000000000001", 7)), waLog.Noop)
			peer := newPQPeer(t, test.older, true)
			start := func(jid types.JID) {
				t.Helper()
				peer.jid = jid
				peer.startSession(t, cli, ctx)
				node, _, err := cli.encryptMessageForDevice(ctx, []byte("start"), jid, nil, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = decryptAs(peer.device, cli.getOwnLID(), *node); err != nil {
					t.Fatal(err)
				}
			}
			start(test.older)
			if test.reinstalled {
				peer = newPQPeer(t, test.newer, true)
			} else {
				var err error
				if peer.preKey, err = peer.device.PreKeys.GenOnePreKey(ctx); err != nil {
					t.Fatal(err)
				}
			}
			start(test.newer)
			ciphertext, err := peer.cipher(cli.getOwnLID()).Encrypt(ctx, padMessage([]byte("hello")))
			if err != nil {
				t.Fatal(err)
			}
			if err = cli.Store.MigratePNToLID(ctx, pn, lid); err != nil {
				t.Fatal(err)
			}
			enc := waBinary.Node{Tag: "enc", Attrs: waBinary.Attrs{"type": "msg"}, Content: ciphertext.Serialize()}
			if got, err := decryptAs(cli.Store, lid, enc); err != nil || got != "hello" {
				t.Fatalf("client read %q, %v", got, err)
			}
			node, _, err := cli.encryptMessageForDevice(ctx, []byte("answer"), lid, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := decryptAs(peer.device, cli.getOwnLID(), *node); err != nil {
				t.Fatalf("peer read %q, %v", got, err)
			}
		})
	}
}
