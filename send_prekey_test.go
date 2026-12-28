// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/polymorfa/libsignal-protocol-go/session"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

// lidMapStub is an in-memory LID map of user parts.
type lidMapStub struct {
	store.NoopStore
	mu  sync.Mutex
	lid map[string]string
	err error
}

func newLIDMapStub(pnToLID map[string]string) *lidMapStub {
	return &lidMapStub{lid: pnToLID}
}

func (l *lidMapStub) PutManyLIDMappings(_ context.Context, mappings []store.LIDMapping) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, mapping := range mappings {
		l.lid[mapping.PN.User] = mapping.LID.User
	}
	return l.err
}

func (l *lidMapStub) GetLIDForPN(ctx context.Context, pn types.JID) (types.JID, error) {
	found, err := l.GetManyLIDsForPNs(ctx, []types.JID{pn})
	return found[pn], err
}

func (l *lidMapStub) GetPNForLID(ctx context.Context, lid types.JID) (types.JID, error) {
	found, err := l.GetManyPNsForLIDs(ctx, []types.JID{lid})
	return found[lid], err
}

func (l *lidMapStub) GetManyLIDsForPNs(_ context.Context, pns []types.JID) (map[types.JID]types.JID, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	found := make(map[types.JID]types.JID)
	for _, pn := range pns {
		if lid, ok := l.lid[pn.User]; ok {
			found[pn] = types.JID{User: lid, Device: pn.Device, Server: types.HiddenUserServer}
		}
	}
	return found, l.err
}

func (l *lidMapStub) GetManyPNsForLIDs(_ context.Context, lids []types.JID) (map[types.JID]types.JID, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	found := make(map[types.JID]types.JID)
	for _, lid := range lids {
		for pn, user := range l.lid {
			if user == lid.User {
				found[lid] = types.JID{User: pn, Device: lid.Device, Server: types.DefaultUserServer}
			}
		}
	}
	return found, l.err
}

func newPreKeyFetchClient(t *testing.T, pnToLID map[string]string) (*Client, *memSignalStore) {
	t.Helper()
	device, mem := newSignalTestDevice(types.JID{User: "15550000001", Device: 7, Server: types.DefaultUserServer}, newLIDMapStub(pnToLID))
	device.LID = types.JID{User: "100000000000001", Device: 7, Server: types.HiddenUserServer}
	return NewClient(device, waLog.Noop), mem
}

// answerPreKeys returns a bundle for every requested device, and an error for
// the whole request when it names a phone number, as the server does.
func answerPreKeys(t *testing.T, node *waBinary.Node) *waBinary.Node {
	t.Helper()
	var users []waBinary.Node
	for _, jid := range requestedPreKeys(node) {
		if jid.Server == types.DefaultUserServer || jid.Server == types.HostedServer {
			return iqError(node)
		}
		peer, _ := newSignalTestDevice(jid, &store.NoopStore{})
		preKey, err := peer.PreKeys.GenOnePreKey(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		users = append(users, peerBundleNode(jid, peer, preKey, nil))
	}
	return iqResult(node, waBinary.Node{Tag: "list", Content: users})
}

func requestedPreKeys(node *waBinary.Node) (jids []types.JID) {
	key := node.GetChildByTag("key")
	for _, user := range key.GetChildrenByTag("user") {
		jids = append(jids, user.AttrGetter().JID("jid"))
	}
	return
}

func requestedUSync(node *waBinary.Node) (jids []types.JID) {
	list := node.GetChildByTag("usync", "list")
	for _, user := range list.GetChildren() {
		jids = append(jids, user.AttrGetter().JID("jid"))
	}
	return
}

func usyncResult(node *waBinary.Node, users ...waBinary.Node) *waBinary.Node {
	return iqResult(node, waBinary.Node{Tag: "usync", Content: []waBinary.Node{{Tag: "list", Content: users}}})
}

func lidErrorNode() waBinary.Node {
	return waBinary.Node{Tag: "lid", Content: []waBinary.Node{{Tag: "error", Attrs: waBinary.Attrs{"code": "500", "text": "internal-server-error"}}}}
}

// usyncLIDError answers a usync query with an error for the lid protocol.
func usyncLIDError(node *waBinary.Node) *waBinary.Node {
	return iqResult(node, waBinary.Node{Tag: "usync", Content: []waBinary.Node{
		{Tag: "result", Content: []waBinary.Node{lidErrorNode()}}, {Tag: "list"},
	}})
}

func recipientJIDs(nodes []waBinary.Node) (jids []types.JID) {
	for _, node := range nodes {
		jids = append(jids, node.Attrs["jid"].(types.JID))
	}
	return
}

func pnDevice(user string, device uint16) types.JID {
	return types.JID{User: user, Device: device, Server: types.DefaultUserServer}
}

func lidDevice(user string, device uint16) types.JID {
	return types.JID{User: user, Device: device, Server: types.HiddenUserServer}
}

func TestFanoutRequestsPreKeysUnderLID(t *testing.T) {
	cli, mem := newPreKeyFetchClient(t, map[string]string{"15550000002": "200000000000002"})
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		if node.AttrGetter().String("xmlns") == "usync" {
			return usyncResult(node, waBinary.Node{
				Tag:     "user",
				Attrs:   waBinary.Attrs{"jid": pnDevice("15550000003", 0)},
				Content: []waBinary.Node{{Tag: "lid", Attrs: waBinary.Attrs{"val": lidDevice("200000000000003", 0)}}},
			})
		}
		return answerPreKeys(t, node)
	})

	devices := []types.JID{
		pnDevice("15550000002", 0),
		pnDevice("15550000002", 5),
		lidDevice("200000000000002", 5),
		{User: "15550000002", Device: HostedDeviceID, Server: types.HostedServer},
		pnDevice("15550000003", 0),
		pnDevice("15550000003", 4),
		lidDevice("200000000000004", 0),
	}
	nodes, includeIdentity, err := cli.encryptMessageForDevices(context.Background(), devices, "PK1", marshalText(t, "hi"), nil, waBinary.Attrs{})
	if err != nil || !includeIdentity {
		t.Fatalf("includeIdentity=%v err=%v", includeIdentity, err)
	}
	if got := recipientJIDs(nodes); !slices.Equal(got, devices) {
		t.Fatalf("recipients = %v", got)
	}
	iqs := sent.iqs()
	if len(iqs) != 2 {
		t.Fatalf("sent %d requests, want one LID lookup and one prekey request", len(iqs))
	}
	if got := requestedUSync(iqs[0]); !slices.Equal(got, []types.JID{pnDevice("15550000003", 0)}) {
		t.Fatalf("looked up %v", got)
	}
	want := []types.JID{
		lidDevice("200000000000002", 0),
		lidDevice("200000000000002", 5),
		{User: "200000000000002", Device: HostedDeviceID, Server: types.HostedLIDServer},
		lidDevice("200000000000003", 0),
		lidDevice("200000000000003", 4),
		lidDevice("200000000000004", 0),
	}
	if got := requestedPreKeys(iqs[1]); !slices.Equal(got, want) {
		t.Fatalf("requested prekeys of %v, want %v", got, want)
	}
	var addresses []string
	for _, jid := range want {
		addresses = append(addresses, jid.SignalAddress().String())
	}
	slices.Sort(addresses)
	if got := mem.sessionAddresses(); !slices.Equal(got, addresses) {
		t.Fatalf("sessions = %v, want %v", got, addresses)
	}
}

func TestFanoutLeavesOutPhoneNumberWithoutLID(t *testing.T) {
	unknown := pnDevice("15550000009", 0)
	user := func(content ...waBinary.Node) waBinary.Node {
		return waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": unknown}, Content: content}
	}
	for name, answer := range map[string]func(node *waBinary.Node) *waBinary.Node{
		"no lid":       func(node *waBinary.Node) *waBinary.Node { return usyncResult(node, user()) },
		"empty lid":    func(node *waBinary.Node) *waBinary.Node { return usyncResult(node, user(waBinary.Node{Tag: "lid"})) },
		"no user":      func(node *waBinary.Node) *waBinary.Node { return usyncResult(node) },
		"no list":      func(node *waBinary.Node) *waBinary.Node { return iqResult(node) },
		"server error": iqError,
		"lid error":    func(node *waBinary.Node) *waBinary.Node { return usyncResult(node, user(lidErrorNode())) },
		"query error":  usyncLIDError,
		"text lid": func(node *waBinary.Node) *waBinary.Node {
			return usyncResult(node, user(waBinary.Node{Tag: "lid", Attrs: waBinary.Attrs{"val": "200000000000009"}}))
		},
		"phone number as lid": func(node *waBinary.Node) *waBinary.Node {
			return usyncResult(node, user(waBinary.Node{Tag: "lid", Attrs: waBinary.Attrs{"val": pnDevice("15550000008", 0)}}))
		},
		"no jid": func(node *waBinary.Node) *waBinary.Node {
			return usyncResult(node, waBinary.Node{Tag: "user", Content: []waBinary.Node{
				{Tag: "lid", Attrs: waBinary.Attrs{"val": lidDevice("200000000000009", 0)}},
			}})
		},
	} {
		t.Run(name, func(t *testing.T) {
			cli, _ := newPreKeyFetchClient(t, map[string]string{"15550000002": "200000000000002"})
			sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
				if node.AttrGetter().String("xmlns") == "usync" {
					return answer(node)
				}
				return answerPreKeys(t, node)
			})
			known := pnDevice("15550000002", 0)
			hosted := types.JID{User: unknown.User, Device: HostedDeviceID, Server: types.HostedServer}
			nodes, _, err := cli.encryptMessageForDevices(
				context.Background(), []types.JID{unknown, known, hosted}, "PK2", marshalText(t, "hi"), nil, waBinary.Attrs{},
			)
			if err != nil {
				t.Fatal(err)
			}
			if got := recipientJIDs(nodes); !slices.Equal(got, []types.JID{known}) {
				t.Fatalf("recipients = %v", got)
			}
			iqs := sent.iqs()
			if len(iqs) != 2 {
				t.Fatalf("sent %d requests, want one LID lookup and one prekey request", len(iqs))
			}
			if got := requestedUSync(iqs[0]); !slices.Equal(got, []types.JID{unknown}) {
				t.Fatalf("looked up %v", got)
			}
			if got := requestedPreKeys(iqs[1]); !slices.Equal(got, []types.JID{lidDevice("200000000000002", 0)}) {
				t.Fatalf("requested prekeys of %v", got)
			}
		})
	}
}

// An error for one phone number is logged, and the LIDs of the others are used.
func TestFanoutUsesLIDsOfPartialAnswer(t *testing.T) {
	known, failed := pnDevice("15550000003", 0), pnDevice("15550000009", 0)
	cli, _ := newPreKeyFetchClient(t, map[string]string{})
	log := &warnRecorder{Logger: waLog.Noop}
	cli.Log = log
	installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		if node.AttrGetter().String("xmlns") != "usync" {
			return answerPreKeys(t, node)
		}
		return usyncResult(node,
			waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": failed}, Content: []waBinary.Node{lidErrorNode()}},
			waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": known}, Content: []waBinary.Node{
				{Tag: "lid", Attrs: waBinary.Attrs{"val": lidDevice("200000000000003", 0)}},
			}},
		)
	})
	nodes, _, err := cli.encryptMessageForDevices(context.Background(), []types.JID{failed, known}, "PK4", marshalText(t, "hi"), nil, waBinary.Attrs{})
	if err != nil || !slices.Equal(recipientJIDs(nodes), []types.JID{known}) {
		t.Fatalf("recipients = %v, %v", recipientJIDs(nodes), err)
	}
	if len(log.lines) == 0 || !strings.Contains(log.lines[0], "500") {
		t.Fatalf("warnings = %q, want the error of the server first", log.lines)
	}
}

// A device that already has a session costs no request, with or without a LID.
func TestFanoutWithSessionsSendsNoRequest(t *testing.T) {
	ctx := context.Background()
	cli, _ := newPreKeyFetchClient(t, map[string]string{})
	sent := installIQResponder(t, cli, nil)
	unknown := pnDevice("15550000009", 0)
	peer, _ := newSignalTestDevice(unknown, &store.NoopStore{})
	if err := session.NewBuilderFromSignal(cli.Store, unknown.SignalAddress(), pbSerializer).ProcessBundle(ctx, signalTestBundle(t, peer, 0)); err != nil {
		t.Fatal(err)
	}
	nodes, _, err := cli.encryptMessageForDevices(ctx, []types.JID{unknown}, "PK3", marshalText(t, "hi"), nil, waBinary.Attrs{})
	if err != nil || len(nodes) != 1 || len(sent.iqs()) != 0 {
		t.Fatalf("nodes=%d requests=%d err=%v", len(nodes), len(sent.iqs()), err)
	}
}
