// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

var (
	testUsernameOwnPN  = types.NewJID("15550000000", types.DefaultUserServer)
	testUsernameOwnLID = types.NewJID("100000000000001", types.HiddenUserServer)
	testUsernameLID    = types.NewJID("100000011111111", types.HiddenUserServer)
	testUsernamePN     = types.NewJID("15551111111", types.DefaultUserServer)
)

func newUsernameTestClient(t *testing.T, respond iqResponder) (*Client, *singleUsernameStore, *sentNodes) {
	t.Helper()
	contacts := &singleUsernameStore{}
	ownPN := testUsernameOwnPN
	ownPN.Device = 3
	cli := NewClient(&store.Device{ID: &ownPN, LID: testUsernameOwnLID, Contacts: contacts}, waLog.Noop)
	cli.SynchronousAck = true
	sent := installIQResponder(t, cli, respond)
	return cli, contacts, sent
}

func mexQueryID(node *waBinary.Node) string {
	query := node.GetChildByTag("query")
	return query.AttrGetter().String("query_id")
}

func mexResult(node *waBinary.Node, body string) *waBinary.Node {
	return iqResult(node, waBinary.Node{Tag: "result", Content: []byte(body)})
}

type sentMexQuery struct {
	QueryID   string
	Variables map[string]any
}

func readMexQueries(t *testing.T, sent *sentNodes) []sentMexQuery {
	t.Helper()
	var out []sentMexQuery
	for _, iq := range sent.iqs() {
		query := iq.GetChildByTag("query")
		var payload struct {
			Variables map[string]any `json:"variables"`
		}
		if err := json.Unmarshal(query.Content.([]byte), &payload); err != nil {
			t.Fatal(err)
		}
		out = append(out, sentMexQuery{QueryID: query.AttrGetter().String("query_id"), Variables: payload.Variables})
	}
	return out
}

func TestUsernameKeyFormatMatchesWeb(t *testing.T) {
	for key, valid := range map[string]bool{
		"1234": true, "AB12CD": true, "ABCDEF": true, "123456": true,
		"123": false, "12345": false, "ab12cd": false, "ABC-12": false, "1234567": false,
	} {
		if usernameKeyRegex.MatchString(key) != valid {
			t.Errorf("key %q valid = %t, want %t", key, !valid, valid)
		}
	}
	cli, _, sent := newUsernameTestClient(t, nil)
	if _, err := cli.ResolveUsername(context.Background(), "someone", "ab12cd"); err == nil {
		t.Fatal("lowercase key was accepted")
	}
	if len(sent.iqs()) != 0 {
		t.Fatal("invalid key was sent to the server")
	}
}

func TestResolveUsernameSendsSixCharacterKey(t *testing.T) {
	cli, contacts, sent := newUsernameTestClient(t, func(node *waBinary.Node) *waBinary.Node {
		return iqResult(node, waBinary.Node{Tag: "usync", Content: []waBinary.Node{{Tag: "list", Content: []waBinary.Node{{
			Tag: "user", Attrs: waBinary.Attrs{"jid": testUsernameLID},
			Content: []waBinary.Node{{Tag: "contact", Attrs: waBinary.Attrs{"type": "in", "username": "Someone"}}},
		}}}}})
	})
	result, err := cli.ResolveUsername(context.Background(), "@someone", "AB12CD")
	if err != nil {
		t.Fatal(err)
	}
	if result.LID != testUsernameLID || result.Username != "Someone" {
		t.Fatalf("resolution = %+v", result)
	}
	contact, _ := sent.iqs()[0].GetOptionalChildByTag("usync", "list", "user", "contact")
	if ag := contact.AttrGetter(); ag.String("username") != "someone" || ag.String("pin") != "AB12CD" {
		t.Fatalf("contact query attrs = %v", contact.Attrs)
	}
	if len(contacts.entries) != 1 || contacts.entries[0].JID != testUsernameLID || contacts.entries[0].Username != "Someone" {
		t.Fatalf("stored usernames = %+v", contacts.entries)
	}
}

func TestResolveUsernameKeyRateLimits(t *testing.T) {
	for code, want := range map[string]error{"42901": ErrUsernameKeyRequestorRateLimited, "42902": ErrUsernameKeyRequesteeRateLimited} {
		cli, _, _ := newUsernameTestClient(t, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{Tag: "usync", Content: []waBinary.Node{
				{Tag: "result", Content: []waBinary.Node{{Tag: "contact", Content: []waBinary.Node{
					{Tag: "error", Attrs: waBinary.Attrs{"code": code, "text": "rate-overlimit"}},
				}}}},
				{Tag: "list"},
			}})
		})
		_, err := cli.ResolveUsername(context.Background(), "someone", "1234")
		var iqErr *IQError
		if !errors.Is(err, want) || !errors.As(err, &iqErr) || iqErr.Text != "rate-overlimit" {
			t.Errorf("code %s: err = %v, want %v", code, err, want)
		}
	}
}

func TestGetOwnUsername(t *testing.T) {
	cli, _, sent := newUsernameTestClient(t, func(node *waBinary.Node) *waBinary.Node {
		return mexResult(node, `{"data":{"xwa2_username_get":{"username_info":{"username":"me","state":"RESERVED","pin":"1234"}}}}`)
	})
	info, err := cli.GetOwnUsername(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if *info != (types.OwnUsernameInfo{Username: "me", State: types.UsernameStateReserved, PIN: "1234"}) {
		t.Fatalf("info = %+v", info)
	}
	queries := readMexQueries(t, sent)
	if len(queries) != 1 || queries[0].QueryID != "25347099718279209" || len(queries[0].Variables) != 0 {
		t.Fatalf("queries = %+v", queries)
	}
}

func TestGetOwnUsernameNotFoundMeansNoUsername(t *testing.T) {
	for name, respond := range map[string]iqResponder{
		"iq error": func(node *waBinary.Node) *waBinary.Node {
			return &waBinary.Node{Tag: "iq", Attrs: waBinary.Attrs{"id": node.AttrGetter().String("id"), "type": "error"},
				Content: []waBinary.Node{{Tag: "error", Attrs: waBinary.Attrs{"code": "404", "text": "item-not-found"}}}}
		},
		"graphql error": func(node *waBinary.Node) *waBinary.Node {
			return mexResult(node, `{"data":{"xwa2_username_get":null},"errors":[{"message":"not found","extensions":{"error_code":404}}]}`)
		},
	} {
		cli, _, _ := newUsernameTestClient(t, respond)
		info, err := cli.GetOwnUsername(context.Background())
		if err != nil || *info != (types.OwnUsernameInfo{}) {
			t.Errorf("%s: info = %+v, err = %v", name, info, err)
		}
	}
}

func TestCheckAndSetUsernameShareSession(t *testing.T) {
	cli, contacts, sent := newUsernameTestClient(t, func(node *waBinary.Node) *waBinary.Node {
		switch mexQueryID(node) {
		case "26122779627399568":
			return mexResult(node, `{"data":{"xwa2_username_check":{"result":"USERNAME_NOT_AVAILABLE","suggestions":["me_1","me_2"]}}}`)
		case "25347099718279209":
			return mexResult(node, `{"data":{"xwa2_username_get":{"username_info":{"username":"me","state":"RESERVED"}}}}`)
		default:
			return mexResult(node, `{"data":{"xwa2_username_set":{"result":"SUCCESS"}}}`)
		}
	})
	ctx := context.Background()
	sessionID := NewUsernameSessionID()
	availability, err := cli.CheckUsernameAvailability(ctx, "me", sessionID)
	if err != nil {
		t.Fatal(err)
	}
	if availability.Available || len(availability.Suggestions) != 2 {
		t.Fatalf("availability = %+v", availability)
	}
	if err = cli.SetUsername(ctx, "me", sessionID); err != nil {
		t.Fatal(err)
	}
	queries := readMexQueries(t, sent)
	if len(queries) != 3 {
		t.Fatalf("queries = %+v", queries)
	}
	check, set := queries[0], queries[2]
	if check.Variables["input"] != "me" || check.Variables["session_id"] != sessionID || check.Variables["source"] != "USER_INPUT" {
		t.Fatalf("check variables = %v", check.Variables)
	}
	if set.QueryID != "25757341163897635" || set.Variables["input"] != "me" || set.Variables["reserved"] != true ||
		set.Variables["session_id"] != sessionID || set.Variables["source"] != "USER_INPUT" {
		t.Fatalf("set query = %+v", set)
	}
	if len(contacts.entries) != 1 || contacts.entries[0] != (store.ContactUsernameEntry{JID: testUsernameOwnLID, Username: "me"}) {
		t.Fatalf("stored usernames = %+v", contacts.entries)
	}
}

func TestSetUsernameRemoveSendsEmptyVariables(t *testing.T) {
	cli, contacts, sent := newUsernameTestClient(t, func(node *waBinary.Node) *waBinary.Node {
		return mexResult(node, `{"data":{"xwa2_username_set":{"result":"SUCCESS"}}}`)
	})
	if err := cli.SetUsername(context.Background(), "", ""); err != nil {
		t.Fatal(err)
	}
	queries := readMexQueries(t, sent)
	if len(queries) != 1 || len(queries[0].Variables) != 0 {
		t.Fatalf("queries = %+v", queries)
	}
	if len(contacts.entries) != 1 || contacts.entries[0] != (store.ContactUsernameEntry{JID: testUsernameOwnLID}) {
		t.Fatalf("stored usernames = %+v", contacts.entries)
	}
}

func TestSetUsernameErrorCodes(t *testing.T) {
	for code, want := range map[string]error{"40601": ErrUsernameNotAvailable, "40602": ErrUsernameSetOverLimit, "40603": ErrUsernameChangeBlocked} {
		cli, contacts, _ := newUsernameTestClient(t, func(node *waBinary.Node) *waBinary.Node {
			if mexQueryID(node) == "25347099718279209" {
				return mexResult(node, `{"data":{"xwa2_username_get":null},"errors":[{"message":"not found","extensions":{"error_code":404}}]}`)
			}
			return mexResult(node, `{"data":{"xwa2_username_set":null},"errors":[{"message":"failed","extensions":{"error_code":`+code+`}}]}`)
		})
		err := cli.SetUsername(context.Background(), "taken", "")
		var gqlErr types.GraphQLError
		if !errors.Is(err, want) || !errors.As(err, &gqlErr) {
			t.Errorf("code %s: err = %v, want %v", code, err, want)
		}
		if len(contacts.entries) != 0 {
			t.Errorf("code %s: failed set stored %+v", code, contacts.entries)
		}
	}
}

func TestSetUsernamePIN(t *testing.T) {
	cli, _, sent := newUsernameTestClient(t, func(node *waBinary.Node) *waBinary.Node {
		return mexResult(node, `{"data":{"xwa2_username_pin_set":{"result":"SUCCESS"}}}`)
	})
	ctx := context.Background()
	if err := cli.SetUsernamePIN(ctx, "AB12CD"); err != nil {
		t.Fatal(err)
	}
	if err := cli.SetUsernamePIN(ctx, ""); err != nil {
		t.Fatal(err)
	}
	if err := cli.SetUsernamePIN(ctx, "12"); err == nil {
		t.Fatal("short PIN was accepted")
	}
	queries := readMexQueries(t, sent)
	if len(queries) != 2 || queries[0].QueryID != "9749436995157074" || queries[0].Variables["pin"] != "AB12CD" || len(queries[1].Variables) != 0 {
		t.Fatalf("queries = %+v", queries)
	}
}

func usernameMexNotification(opName, data string) *waBinary.Node {
	return &waBinary.Node{
		Tag: "notification", Attrs: waBinary.Attrs{"type": "mex", "t": "1700000000"},
		Content: []waBinary.Node{{Tag: "update", Attrs: waBinary.Attrs{"op_name": opName}, Content: []byte(`{"data":` + data + `}`)}},
	}
}

func TestUsernameMexNotifications(t *testing.T) {
	ctx := context.Background()
	cli, contacts, _ := newUsernameTestClient(t, nil)
	var got []any
	cli.AddEventHandler(func(evt any) { got = append(got, evt) })

	cli.handleMexNotification(ctx, usernameMexNotification("UsernameSetNotification",
		`{"xwa2_notify_username_on_change":{"lid":"100000011111111@lid","username":"someone"}}`))
	cli.handleMexNotification(ctx, usernameMexNotification("UsernameDeleteNotification",
		`{"xwa2_notify_username_delete":{"lid":"100000011111111@lid","display_name":"Some One"}}`))
	cli.handleMexNotification(ctx, usernameMexNotification("UsernameUpdateNotification",
		`{"xwa2_notify_username_on_update_side_sub":{"hash":"abc"}}`))

	if len(got) != 2 {
		t.Fatalf("events = %#v", got)
	}
	set, ok := got[0].(*events.UsernameSet)
	if !ok || set.LID != testUsernameLID || set.Username != "someone" || set.Mex.OpName != "UsernameSetNotification" {
		t.Fatalf("set event = %#v", got[0])
	}
	del, ok := got[1].(*events.UsernameDelete)
	if !ok || del.LID != testUsernameLID || del.DisplayName != "Some One" {
		t.Fatalf("delete event = %#v", got[1])
	}
	want := []store.ContactUsernameEntry{{JID: testUsernameLID, Username: "someone"}, {JID: testUsernameLID}}
	if len(contacts.entries) != 2 || contacts.entries[0] != want[0] || contacts.entries[1] != want[1] {
		t.Fatalf("stored usernames = %+v", contacts.entries)
	}
}

func TestOwnUsernameNotification(t *testing.T) {
	ctx := context.Background()
	cli, contacts, _ := newUsernameTestClient(t, nil)
	var got []*events.OwnUsernameUpdate
	cli.AddEventHandler(func(evt any) {
		if update, ok := evt.(*events.OwnUsernameUpdate); ok {
			got = append(got, update)
		}
	})

	cli.handleMexNotification(ctx, usernameMexNotification("AccountSyncUsernameNotification",
		`{"xwa2_notify_wa_user":{"lid_jid":"100000011111111@lid","username_info":{"username":"stolen","state":"ACTIVE"}}}`))
	if len(got) != 0 || len(contacts.entries) != 0 {
		t.Fatalf("notification for another LID was applied: %+v %+v", got, contacts.entries)
	}

	cli.handleMexNotification(ctx, usernameMexNotification("AccountSyncUsernameNotification",
		`{"xwa2_notify_wa_user":{"lid_jid":"100000000000001@lid","username_info":{"username":null,"state":null,"pin":null,"context":"REVOKED"}}}`))
	cli.handleMexNotification(ctx, usernameMexNotification("AccountSyncUsernameNotification",
		`{"xwa2_notify_wa_user":{"lid_jid":"100000000000001@lid","username_info":{"username":"me","state":"ACTIVE","pin":"1234"}}}`))
	cli.handleMexNotification(ctx, usernameMexNotification("AccountSyncUsernameNotification",
		`{"xwa2_notify_wa_user":{"lid_jid":"100000000000001@lid","username_info":null}}`))

	if len(got) != 3 {
		t.Fatalf("events = %+v", got)
	}
	if !got[0].Revoked || got[0].Info == nil || got[0].Info.Username != "" {
		t.Fatalf("revoked event = %+v", got[0])
	}
	if got[1].Revoked || got[1].LID != testUsernameOwnLID || *got[1].Info != (types.OwnUsernameInfo{Username: "me", State: types.UsernameStateActive, PIN: "1234"}) {
		t.Fatalf("update event = %+v", got[1])
	}
	if got[2].Info != nil {
		t.Fatalf("event without info = %+v", got[2])
	}
	want := []store.ContactUsernameEntry{{JID: testUsernameOwnLID}, {JID: testUsernameOwnLID, Username: "me"}}
	if len(contacts.entries) != 2 || contacts.entries[0] != want[0] || contacts.entries[1] != want[1] {
		t.Fatalf("stored usernames = %+v", contacts.entries)
	}
}

func TestMessageSourceUsernames(t *testing.T) {
	cli, _, _ := newUsernameTestClient(t, nil)
	otherLID := types.NewJID("100000022222222", types.HiddenUserServer)
	for name, test := range map[string]struct {
		attrs   waBinary.Attrs
		content []waBinary.Node
		want    []store.ContactUsernameEntry
	}{
		"dm from pn": {
			attrs: waBinary.Attrs{"from": testUsernamePN, "sender_lid": testUsernameLID, "username": "someone"},
			want:  []store.ContactUsernameEntry{{JID: testUsernameLID, Username: "someone"}},
		},
		"group": {
			attrs: waBinary.Attrs{"from": types.NewJID("120363000000001", types.GroupServer), "participant": testUsernameLID, "participant_username": "someone"},
			want:  []store.ContactUsernameEntry{{JID: testUsernameLID, Username: "someone"}},
		},
		"own dm": {
			attrs: waBinary.Attrs{"from": testUsernameOwnPN, "recipient": testUsernamePN, "peer_recipient_lid": testUsernameLID, "peer_recipient_username": "someone"},
			want:  []store.ContactUsernameEntry{{JID: testUsernameLID, Username: "someone"}},
		},
		"own broadcast": {
			attrs: waBinary.Attrs{"from": types.NewJID("1234", types.BroadcastServer), "participant": testUsernameOwnLID},
			content: []waBinary.Node{{Tag: "participants", Content: []waBinary.Node{
				{Tag: "to", Attrs: waBinary.Attrs{"jid": testUsernameLID, "peer_recipient_username": "someone"}},
				{Tag: "to", Attrs: waBinary.Attrs{"jid": testUsernamePN, "peer_recipient_lid": otherLID, "peer_recipient_username": "other"}},
			}}},
			want: []store.ContactUsernameEntry{{JID: testUsernameLID, Username: "someone"}, {JID: otherLID, Username: "other"}},
		},
		"pn only": {
			attrs: waBinary.Attrs{"from": testUsernamePN, "username": "someone"},
		},
	} {
		source, err := cli.parseMessageSource(&waBinary.Node{Tag: "message", Attrs: test.attrs, Content: test.content}, false)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got := messageSourceUsernames(&source)
		if len(got) != len(test.want) {
			t.Fatalf("%s: usernames = %+v, want %+v", name, got, test.want)
		}
		for i := range got {
			if got[i] != test.want[i] {
				t.Fatalf("%s: usernames = %+v, want %+v", name, got, test.want)
			}
		}
	}
}

func TestGroupedReceiptStoresParticipantUsernames(t *testing.T) {
	cli, contacts, _ := newUsernameTestClient(t, nil)
	var receipts []*events.Receipt
	cli.AddEventHandler(func(evt any) {
		if receipt, ok := evt.(*events.Receipt); ok {
			receipts = append(receipts, receipt)
		}
	})
	cli.handleReceipt(context.Background(), &waBinary.Node{
		Tag:   "receipt",
		Attrs: waBinary.Attrs{"from": types.NewJID("120363000000001", types.GroupServer), "id": "1", "t": "1700000000", "type": "read"},
		Content: []waBinary.Node{{Tag: "participants", Attrs: waBinary.Attrs{"key": "MSG"}, Content: []waBinary.Node{
			{Tag: "user", Attrs: waBinary.Attrs{"jid": testUsernameLID, "t": "1700000000", "participant_username": "someone"}},
		}}},
	})
	if len(receipts) != 1 || receipts[0].SenderUsername != "someone" {
		t.Fatalf("receipts = %+v", receipts)
	}
	if len(contacts.entries) != 1 || contacts.entries[0] != (store.ContactUsernameEntry{JID: testUsernameLID, Username: "someone"}) {
		t.Fatalf("stored usernames = %+v", contacts.entries)
	}
}

func TestBlocklistUsernames(t *testing.T) {
	cli, contacts, _ := newUsernameTestClient(t, nil)
	blocklist, _ := cli.parseBlocklist(&waBinary.Node{Tag: "list", Attrs: waBinary.Attrs{"dhash": "1"}, Content: []waBinary.Node{
		{Tag: "item", Attrs: waBinary.Attrs{"jid": testUsernameLID, "username": "someone"}},
	}})
	if len(blocklist.Items) != 1 || blocklist.Items[0].Username != "someone" {
		t.Fatalf("blocklist = %+v", blocklist)
	}
	var change *events.Blocklist
	cli.AddEventHandler(func(evt any) { change, _ = evt.(*events.Blocklist) })
	cli.handleBlocklist(context.Background(), &waBinary.Node{Tag: "blocklist", Attrs: waBinary.Attrs{"dhash": "2"}, Content: []waBinary.Node{
		{Tag: "item", Attrs: waBinary.Attrs{"jid": testUsernameLID, "action": "block", "username": "someone"}},
		{Tag: "item", Attrs: waBinary.Attrs{"jid": testUsernamePN, "action": "block", "username": "pn-only"}},
	}})
	if change == nil || len(change.Changes) != 2 || change.Changes[0].Username != "someone" {
		t.Fatalf("blocklist event = %+v", change)
	}
	if len(contacts.entries) != 1 || contacts.entries[0] != (store.ContactUsernameEntry{JID: testUsernameLID, Username: "someone"}) {
		t.Fatalf("stored usernames = %+v", contacts.entries)
	}
}

func TestOwnMessageDoesNotRemoveUsername(t *testing.T) {
	source := &types.MessageSource{Chat: testUsernameLID, Sender: testUsernameOwnLID, IsFromMe: true}
	node := &waBinary.Node{Tag: "message", Attrs: waBinary.Attrs{"from": testUsernameOwnLID, "sender_pn": testUsernameOwnPN}}
	if lid := messageUsernameRemoval(node, source); !lid.IsEmpty() {
		t.Fatalf("own message removes the username of %s", lid)
	}
}

func TestUsernameKeyIsNotPrinted(t *testing.T) {
	info := types.OwnUsernameInfo{Username: "someone", State: types.UsernameStateActive, PIN: "9Z8Y7X"}
	evt := events.OwnUsernameUpdate{Info: &info}
	for _, value := range []any{info, &info, evt.Info, struct{ Info types.OwnUsernameInfo }{info}} {
		for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
			if printed := fmt.Sprintf(format, value); strings.Contains(printed, info.PIN) {
				t.Fatalf("%s prints the username key: %s", format, printed)
			}
		}
	}
	if printed := info.String(); !strings.Contains(printed, "someone") {
		t.Fatalf("username isn't printed: %s", printed)
	}
}

func TestSetUsernamePINErrorDoesNotRepeatKey(t *testing.T) {
	cli, _, _ := newUsernameTestClient(t, func(node *waBinary.Node) *waBinary.Node {
		return mexResult(node, `{"data":null,"errors":[{"message":"bad key 9Z8Y7X","extensions":{"error_code":400,"severity":"CRITICAL"}}]}`)
	})
	err := cli.SetUsernamePIN(context.Background(), "9Z8Y7X")
	var gqlErr types.GraphQLError
	if !errors.As(err, &gqlErr) || gqlErr.Extensions.ErrorCode != 400 {
		t.Fatalf("error = %v, want the server error", err)
	}
	for _, printed := range []string{err.Error(), gqlErr.Error(), fmt.Sprintf("%+v", gqlErr)} {
		if strings.Contains(printed, "9Z8Y7X") {
			t.Fatalf("error repeats the username key: %s", printed)
		}
	}
}
