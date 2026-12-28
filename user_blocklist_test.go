// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"maps"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

var (
	peopleTestOwnPN  = types.JID{User: "15550000000", Device: 7, Server: types.DefaultUserServer}
	peopleTestOwnLID = types.JID{User: "100000000001", Device: 7, Server: types.HiddenUserServer}
	peopleTestPN     = types.JID{User: "15550000002", Server: types.DefaultUserServer}
	peopleTestLID    = types.JID{User: "200000000002", Server: types.HiddenUserServer}
)

// peopleTestLIDs maps LIDs to phone numbers.
type peopleTestLIDs struct {
	store.NoopStore
	pns map[types.JID]types.JID
}

func (s *peopleTestLIDs) GetPNForLID(_ context.Context, lid types.JID) (types.JID, error) {
	return s.pns[lid], nil
}

func (s *peopleTestLIDs) GetLIDForPN(_ context.Context, pn types.JID) (types.JID, error) {
	for lid, mapped := range s.pns {
		if mapped == pn {
			return lid, nil
		}
	}
	return types.EmptyJID, nil
}

type peopleTestContacts struct {
	store.NoopStore
	contacts map[types.JID]types.ContactInfo
	err      error
}

func (s *peopleTestContacts) GetContact(_ context.Context, user types.JID) (types.ContactInfo, error) {
	return s.contacts[user], s.err
}

func newPeopleTestClient(t *testing.T, pns map[types.JID]types.JID, respond iqResponder) (*Client, *sentNodes) {
	t.Helper()
	device, _ := newSignalTestDevice(peopleTestOwnPN, &peopleTestLIDs{pns: pns})
	device.LID = peopleTestOwnLID
	cli := NewClient(device, waLog.Noop)
	return cli, installIQResponder(t, cli, respond)
}

func peopleIQResult(content ...waBinary.Node) iqResponder {
	return func(node *waBinary.Node) *waBinary.Node {
		return &waBinary.Node{
			Tag:     "iq",
			Attrs:   waBinary.Attrs{"id": node.AttrGetter().String("id"), "type": "result"},
			Content: content,
		}
	}
}

func requireAttrs(t *testing.T, node waBinary.Node, want waBinary.Attrs) {
	t.Helper()
	if !maps.Equal(node.Attrs, want) {
		t.Fatalf("<%s> attrs = %v, want %v", node.Tag, node.Attrs, want)
	}
}

func TestUpdateBlocklistIdentifiers(t *testing.T) {
	known := map[types.JID]types.JID{peopleTestLID: peopleTestPN}
	tests := []struct {
		name    string
		jid     types.JID
		action  events.BlocklistChangeAction
		pns     map[types.JID]types.JID
		contact types.ContactInfo
		err     error
		want    waBinary.Attrs
	}{
		{"known number", peopleTestLID, events.BlocklistChangeActionBlock, known, types.ContactInfo{Username: "someone"}, nil, waBinary.Attrs{"pn_jid": peopleTestPN}},
		{"by number", peopleTestPN, events.BlocklistChangeActionBlock, known, types.ContactInfo{}, nil, waBinary.Attrs{"pn_jid": peopleTestPN}},
		{"username", peopleTestLID, events.BlocklistChangeActionBlock, nil, types.ContactInfo{Username: "someone", RedactedPhone: "+1∙∙∙80"}, nil, waBinary.Attrs{"username": "someone"}},
		{"display name", peopleTestLID, events.BlocklistChangeActionBlock, nil, types.ContactInfo{PushName: "Someone", RedactedPhone: "+1∙∙∙80"}, nil, waBinary.Attrs{"display_name": "+1∙∙∙80"}},
		{"unknown", peopleTestLID, events.BlocklistChangeActionBlock, nil, types.ContactInfo{PushName: "Someone"}, nil, waBinary.Attrs{"unknown_identifier": "true"}},
		{"contact store error", peopleTestLID, events.BlocklistChangeActionBlock, nil, types.ContactInfo{Username: "someone"}, errors.New("closed"), waBinary.Attrs{"unknown_identifier": "true"}},
		{"unblock", peopleTestLID, events.BlocklistChangeActionUnblock, nil, types.ContactInfo{Username: "someone"}, nil, waBinary.Attrs{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cli, sent := newPeopleTestClient(t, test.pns, peopleIQResult(waBinary.Node{
				Tag: "list", Attrs: waBinary.Attrs{"matched": "true", "dhash": "new"},
			}))
			cli.Store.Contacts = &peopleTestContacts{contacts: map[types.JID]types.ContactInfo{peopleTestLID: test.contact}, err: test.err}
			if _, err := cli.UpdateBlocklist(context.Background(), test.jid, test.action, "old"); err != nil {
				t.Fatal(err)
			}
			iqs := sent.iqs()
			if len(iqs) != 1 || iqs[0].Attrs["xmlns"] != "blocklist" || iqs[0].Attrs["type"] != "set" {
				t.Fatalf("unexpected requests: %v", iqs)
			}
			want := waBinary.Attrs{"jid": peopleTestLID, "action": string(test.action), "dhash": "old"}
			maps.Copy(want, test.want)
			requireAttrs(t, iqs[0].GetChildByTag("item"), want)
		})
	}
}
