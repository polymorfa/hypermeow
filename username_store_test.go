//go:build cgo

// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"slices"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waAdv"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/store/sqlstore"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

// newSQLUsernameTestClient returns a client whose contacts and LID mappings are in a real SQL store.
func newSQLUsernameTestClient(t *testing.T) (*Client, *sentNodes) {
	t.Helper()
	ctx := context.Background()
	container, err := sqlstore.New(ctx, "sqlite3", "file:"+t.Name()+"?mode=memory&cache=shared&_foreign_keys=on", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = container.Close() })
	device := container.NewDevice()
	ownPN := testUsernameOwnPN
	ownPN.Device = 3
	device.ID = &ownPN
	device.LID = testUsernameOwnLID
	device.LID.Device = 3
	device.Account = &waAdv.ADVSignedDeviceIdentity{Details: []byte{1}, AccountSignature: make([]byte, 64), AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64)}
	if err = container.PutDevice(ctx, device); err != nil {
		t.Fatal(err)
	}
	cli := NewClient(device, waLog.Noop)
	cli.SynchronousAck = true
	sent := installIQResponder(t, cli, iqError)
	recordNode := cli.testSendHook
	cli.testSendHook = func(raw []byte) error {
		if err := recordNode(raw); err != nil {
			return err
		}
		sent.mu.Lock()
		node := sent.nodes[len(sent.nodes)-1]
		sent.mu.Unlock()
		if node.Tag == "message" {
			cli.receiveResponse(context.Background(), &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"id": node.Attrs["id"], "t": "1700000000"}})
		}
		return nil
	}
	return cli, sent
}

func (s *sentNodes) lastMessage(t *testing.T) *waBinary.Node {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, node := range slices.Backward(s.nodes) {
		if node.Tag == "message" {
			return node
		}
	}
	t.Fatal("no message was sent")
	return nil
}

func putTestUsername(t *testing.T, cli *Client, lid types.JID, username string) {
	t.Helper()
	if err := cli.Store.Contacts.(store.ContactUsernameStore).PutContactUsername(context.Background(), lid, username); err != nil {
		t.Fatal(err)
	}
}

func requireTestUsername(t *testing.T, cli *Client, lid types.JID, username, deleted string) {
	t.Helper()
	contact, err := cli.Store.Contacts.GetContact(context.Background(), lid)
	if err != nil {
		t.Fatal(err)
	}
	if contact.Username != username || contact.DeletedUsername != deleted {
		t.Fatalf("stored username = %q (deleted %q), want %q (deleted %q)", contact.Username, contact.DeletedUsername, username, deleted)
	}
}

func TestSendMessagePeerRecipientUsername(t *testing.T) {
	ctx := context.Background()
	aiHub := types.NewJID("165332417282214", types.HiddenUserServer)
	for name, test := range map[string]struct {
		to      types.JID
		prepare func(cli *Client)
		want    string
	}{
		"lid":      {to: testUsernameLID, want: "someone"},
		"pn":       {to: testUsernamePN, want: "someone"},
		"ai hub":   {to: aiHub, prepare: func(cli *Client) { putTestUsername(t, cli, aiHub, "hub") }},
		"disabled": {to: testUsernameLID, prepare: func(cli *Client) { cli.GetUsernameDisplayEnabled = func() bool { return false } }},
		"none":     {to: testUsernameLID, prepare: func(cli *Client) { cli.setContactUsername(ctx, testUsernameLID, "") }},
		"deleted": {to: testUsernameLID, prepare: func(cli *Client) {
			if _, err := cli.Store.Contacts.(store.ContactUsernameRemovalStore).RemoveContactUsername(ctx, testUsernameLID, true); err != nil {
				t.Fatal(err)
			}
			requireTestUsername(t, cli, testUsernameLID, "", "someone")
		}},
		"group": {to: types.NewJID("120363000000001", types.GroupServer), prepare: func(cli *Client) {
			cli.groupCache = map[types.JID]*groupMetaCache{types.NewJID("120363000000001", types.GroupServer): {
				AddressingMode: types.AddressingModeLID, Members: []types.JID{testUsernameLID, testUsernameOwnLID},
			}}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			cli, sent := newSQLUsernameTestClient(t)
			cli.StoreLIDPNMapping(ctx, testUsernameLID, testUsernamePN)
			putTestUsername(t, cli, testUsernameLID, "someone")
			if test.prepare != nil {
				test.prepare(cli)
			}
			cli.userDevicesCache = make(map[types.JID]deviceCache)
			for _, jid := range []types.JID{testUsernameLID, aiHub, testUsernameOwnLID, testUsernameOwnPN} {
				cli.userDevicesCache[jid] = deviceCache{devices: []types.JID{jid}}
			}
			if _, err := cli.SendMessage(ctx, test.to, &waE2E.Message{Conversation: proto.String("hi")}, SendRequestExtra{Timeout: 5 * time.Second}); err != nil {
				t.Fatal(err)
			}
			node := sent.lastMessage(t)
			if got := node.AttrGetter().OptionalString("peer_recipient_username"); got != test.want {
				t.Fatalf("peer_recipient_username = %q, want %q", got, test.want)
			} else if _, ok := node.Attrs["peer_recipient_username"]; ok != (test.want != "") {
				t.Fatalf("message attrs = %v", node.Attrs)
			}
		})
	}
}

func TestRetryPeerRecipientUsername(t *testing.T) {
	ctx := context.Background()
	ownDevice := testUsernameOwnLID
	ownDevice.Device = 5
	for name, test := range map[string]struct {
		attrs waBinary.Attrs
		want  string
	}{
		"own device":                    {attrs: waBinary.Attrs{"from": ownDevice, "recipient": testUsernameLID}, want: "someone"},
		"recipient device":              {attrs: waBinary.Attrs{"from": testUsernameLID}},
		"other user naming a recipient": {attrs: waBinary.Attrs{"from": types.NewJID("100000022222222", types.HiddenUserServer), "recipient": testUsernameLID}},
	} {
		t.Run(name, func(t *testing.T) {
			cli, sent := newSQLUsernameTestClient(t)
			putTestUsername(t, cli, testUsernameLID, "someone")
			newSignalTestPeer(t, cli.Store, test.attrs["from"].(types.JID))
			node := &waBinary.Node{Tag: "receipt", Attrs: waBinary.Attrs{"id": "3EB0OUT", "t": "1700000200", "type": "retry"}}
			for key, value := range test.attrs {
				node.Attrs[key] = value
			}
			remote, _ := newSignalTestDevice(test.attrs["from"].(types.JID), &store.NoopStore{})
			remote.Account = cli.Store.Account
			preKey, err := remote.PreKeys.GenOnePreKey(ctx)
			if err != nil {
				t.Fatal(err)
			}
			bundle := peerBundleNode(test.attrs["from"].(types.JID), remote, preKey, nil)
			keys := []waBinary.Node{{Tag: "identity", Content: remote.IdentityKey.Pub[:]}}
			for _, child := range bundle.GetChildren() {
				if child.Tag == "key" || child.Tag == "skey" {
					keys = append(keys, child)
				}
			}
			registration := bundle.GetChildByTag("registration")
			node.Content = []waBinary.Node{
				{Tag: "retry", Attrs: waBinary.Attrs{"count": "1", "id": "3EB0OUT", "t": "1700000100", "v": "1"}},
				{Tag: "registration", Content: registration.Content},
				{Tag: "keys", Content: keys},
			}
			receipt, _, err := cli.parseReceipt(node)
			if err != nil {
				t.Fatal(err)
			}
			if err = cli.addRecentMessage(ctx, receipt.Chat, "3EB0OUT", &waE2E.Message{Conversation: proto.String("hi")}, nil); err != nil {
				t.Fatal(err)
			}
			if err = cli.handleRetryReceipt(ctx, receipt, node); err != nil {
				t.Fatal(err)
			}
			resent := sent.lastMessage(t)
			if got := resent.AttrGetter().OptionalString("peer_recipient_username"); got != test.want {
				t.Fatalf("peer_recipient_username = %q, want %q", got, test.want)
			}
		})
	}
}

func TestMessageWithoutUsernameRemovesStoredOne(t *testing.T) {
	ctx := context.Background()
	group := types.NewJID("120363000000001", types.GroupServer)
	list := types.NewJID("1234", types.BroadcastServer)
	for name, test := range map[string]struct {
		attrs    waBinary.Attrs
		disabled bool
		removed  bool
	}{
		"dm":                   {attrs: waBinary.Attrs{"from": testUsernameLID, "sender_pn": testUsernamePN}, removed: true},
		"dm from device":       {attrs: waBinary.Attrs{"from": types.JID{User: testUsernameLID.User, Device: 4, Server: types.HiddenUserServer}, "sender_pn": testUsernamePN}, removed: true},
		"status":               {attrs: waBinary.Attrs{"from": types.StatusBroadcastJID, "participant": testUsernameLID, "sender_pn": testUsernamePN}, removed: true},
		"dm without sender_pn": {attrs: waBinary.Attrs{"from": testUsernameLID}},
		"dm from pn":           {attrs: waBinary.Attrs{"from": testUsernamePN, "sender_lid": testUsernameLID, "sender_pn": testUsernamePN}},
		"dm with username":     {attrs: waBinary.Attrs{"from": testUsernameLID, "sender_pn": testUsernamePN, "username": "someone"}},
		"status with username": {attrs: waBinary.Attrs{"from": types.StatusBroadcastJID, "participant": testUsernameLID, "sender_pn": testUsernamePN, "participant_username": "someone"}},
		"group":                {attrs: waBinary.Attrs{"from": group, "participant": testUsernameLID, "participant_pn": testUsernamePN, "sender_pn": testUsernamePN}},
		"broadcast list":       {attrs: waBinary.Attrs{"from": list, "participant": testUsernameLID, "sender_pn": testUsernamePN}},
		"display disabled":     {attrs: waBinary.Attrs{"from": testUsernameLID, "sender_pn": testUsernamePN}, disabled: true},
	} {
		t.Run(name, func(t *testing.T) {
			cli, _ := newSQLUsernameTestClient(t)
			cli.GetUsernameDisplayEnabled = func() bool { return !test.disabled }
			putTestUsername(t, cli, testUsernameLID, "someone")
			var removals []*events.UsernameDelete
			cli.AddEventHandler(func(evt any) {
				if removal, ok := evt.(*events.UsernameDelete); ok {
					removals = append(removals, removal)
				}
			})
			for _, id := range []string{"3EB01", "3EB02"} {
				node := &waBinary.Node{Tag: "message", Attrs: waBinary.Attrs{"id": id, "t": "1700000000", "type": "text"}}
				for key, value := range test.attrs {
					node.Attrs[key] = value
				}
				cli.handleEncryptedMessage(ctx, node)
			}
			if !test.removed {
				requireTestUsername(t, cli, testUsernameLID, "someone", "")
				if len(removals) != 0 {
					t.Fatalf("events = %+v", removals)
				}
				return
			}
			requireTestUsername(t, cli, testUsernameLID, "", "")
			if len(removals) != 1 || removals[0].LID != testUsernameLID {
				t.Fatalf("events = %+v, want one for %s", removals, testUsernameLID)
			}
		})
	}
}

func TestDeletedUsernameIsKeptUntilPhoneNumberIsKnown(t *testing.T) {
	ctx := context.Background()
	deleted := usernameMexNotification("UsernameDeleteNotification",
		`{"xwa2_notify_username_delete":{"lid":"100000011111111@lid","display_name":"Some One"}}`)
	for name, learn := range map[string]func(cli *Client){
		"single mapping": func(cli *Client) { cli.StoreLIDPNMapping(ctx, testUsernamePN, testUsernameLID) },
		"many mappings": func(cli *Client) {
			if err := cli.putManyLIDMappings(ctx, []store.LIDMapping{{LID: testUsernameLID, PN: testUsernamePN}}); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			cli, _ := newSQLUsernameTestClient(t)
			putTestUsername(t, cli, testUsernameLID, "someone")
			cli.handleMexNotification(ctx, deleted)
			requireTestUsername(t, cli, testUsernameLID, "", "someone")
			learn(cli)
			requireTestUsername(t, cli, testUsernameLID, "", "")
		})
	}
	t.Run("already known", func(t *testing.T) {
		cli, _ := newSQLUsernameTestClient(t)
		cli.StoreLIDPNMapping(ctx, testUsernameLID, testUsernamePN)
		putTestUsername(t, cli, testUsernameLID, "someone")
		cli.handleMexNotification(ctx, deleted)
		requireTestUsername(t, cli, testUsernameLID, "", "")
	})
}

func TestGroupUsernamesAreParsedAndStored(t *testing.T) {
	ctx := context.Background()
	group := types.NewJID("120363000000001", types.GroupServer)
	jids := make([]types.JID, 5)
	for i := range jids {
		jids[i] = types.NewJID("20000000000000"+string(rune('1'+i)), types.HiddenUserServer)
	}
	groupNode := waBinary.Node{
		Tag: "group",
		Attrs: waBinary.Attrs{"id": group.User, "creation": "1700000000", "s_t": "1700000000", "addressing_mode": "lid",
			"creator": jids[0], "creator_username": "creator", "subject": "Group", "s_o": jids[1], "s_o_username": "namer"},
		Content: []waBinary.Node{
			{Tag: "description", Attrs: waBinary.Attrs{"id": "D1", "t": "1700000000", "participant": jids[2], "participant_username": "describer"},
				Content: []waBinary.Node{{Tag: "body", Content: []byte("About")}}},
			{Tag: "participant", Attrs: waBinary.Attrs{"jid": jids[3], "username": "member"}},
		},
	}
	notification := func(content ...waBinary.Node) *waBinary.Node {
		return &waBinary.Node{Tag: "notification", Content: content, Attrs: waBinary.Attrs{"type": "w:gp2", "id": "1", "from": group, "t": "1700000001",
			"participant": jids[4], "participant_username": "actor"}}
	}
	check := func(t *testing.T, cli *Client, usernames ...string) {
		t.Helper()
		for i, username := range usernames {
			requireTestUsername(t, cli, jids[i], username, "")
		}
	}
	newClient := func(t *testing.T) (*Client, *[]any) {
		cli, _ := newSQLUsernameTestClient(t)
		var got []any
		cli.AddEventHandler(func(evt any) { got = append(got, evt) })
		return cli, &got
	}

	t.Run("group info", func(t *testing.T) {
		cli, _ := newClient(t)
		installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node { return iqResult(node, groupNode) })
		info, err := cli.GetGroupInfo(ctx, group)
		if err != nil {
			t.Fatal(err)
		}
		if info.OwnerUsername != "creator" || info.NameSetByUsername != "namer" || info.TopicSetByUsername != "describer" {
			t.Fatalf("usernames = %q %q %q", info.OwnerUsername, info.NameSetByUsername, info.TopicSetByUsername)
		}
		check(t, cli, "creator", "namer", "describer", "member")
	})
	t.Run("create", func(t *testing.T) {
		cli, got := newClient(t)
		cli.handleNotification(ctx, notification(waBinary.Node{Tag: "create", Content: []waBinary.Node{groupNode}}))
		if len(*got) != 1 {
			t.Fatalf("events = %+v", *got)
		}
		if evt, ok := (*got)[0].(*events.JoinedGroup); !ok || evt.SenderUsername != "actor" || evt.OwnerUsername != "creator" {
			t.Fatalf("event = %+v", (*got)[0])
		}
		check(t, cli, "creator", "namer", "describer", "member", "actor")
	})
	t.Run("changes", func(t *testing.T) {
		cli, got := newClient(t)
		cli.handleNotification(ctx, notification(
			waBinary.Node{Tag: "subject", Attrs: waBinary.Attrs{"subject": "New", "s_t": "1700000001", "s_o": jids[1], "s_o_username": "namer"}},
			waBinary.Node{Tag: "description", Attrs: waBinary.Attrs{"id": "D2"}, Content: []waBinary.Node{{Tag: "body", Content: []byte("New")}}},
			waBinary.Node{Tag: "created_membership_requests", Content: []waBinary.Node{{Tag: "requested_user", Attrs: waBinary.Attrs{"jid": jids[0], "username": "requester"}}}},
		))
		if len(*got) != 1 {
			t.Fatalf("events = %+v", *got)
		}
		evt, ok := (*got)[0].(*events.GroupInfo)
		if !ok || evt.SenderUsername != "actor" || evt.Name.NameSetByUsername != "namer" || evt.Topic.TopicSetByUsername != "actor" {
			t.Fatalf("event = %+v", (*got)[0])
		}
		check(t, cli, "requester", "namer")
		requireTestUsername(t, cli, jids[4], "actor", "")
	})
}
