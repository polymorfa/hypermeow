// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"reflect"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

var (
	peopleTestPN2  = types.JID{User: "15550000003", Server: types.DefaultUserServer}
	peopleTestLID2 = types.JID{User: "200000000003", Server: types.HiddenUserServer}
)

func peopleIQError(node *waBinary.Node, code, text string) *waBinary.Node {
	resp := iqError(node)
	resp.Content = []waBinary.Node{{Tag: "error", Attrs: waBinary.Attrs{"code": code, "text": text}}}
	return resp
}

func exceptionsNode(mode, dhash string, users ...waBinary.Attrs) waBinary.Node {
	list := waBinary.Node{Tag: "list", Attrs: waBinary.Attrs{"dhash": dhash}}
	var children []waBinary.Node
	for _, attrs := range users {
		children = append(children, waBinary.Node{Tag: "user", Attrs: attrs})
	}
	list.Content = children
	return waBinary.Node{Tag: "privacy", Attrs: waBinary.Attrs{"addressing_mode": mode}, Content: []waBinary.Node{list}}
}

func TestGetPrivacyExceptions(t *testing.T) {
	cli, sent := newPeopleTestClient(t, nil, peopleIQResult(exceptionsNode("lid", "hash1",
		waBinary.Attrs{"jid": peopleTestLID, "pn_jid": peopleTestPN},
		waBinary.Attrs{"jid": peopleTestLID2, "username": "someone"},
	)))
	list, err := cli.GetPrivacyExceptions(context.Background(), types.PrivacySettingTypeLastSeen)
	if err != nil {
		t.Fatal(err)
	}
	want := &types.PrivacyExceptions{
		Setting: types.PrivacySettingTypeLastSeen, AddressingMode: types.AddressingModeLID, DHash: "hash1",
		Users: []types.PrivacyExceptionUser{{LID: peopleTestLID, PN: peopleTestPN}, {LID: peopleTestLID2, Username: "someone"}},
	}
	if !reflect.DeepEqual(list, want) {
		t.Fatalf("list = %+v, want %+v", list, want)
	}
	iqs := sent.iqs()
	if len(iqs) != 1 || iqs[0].Attrs["xmlns"] != "privacy" || iqs[0].Attrs["type"] != "get" {
		t.Fatalf("unexpected requests: %v", iqs)
	}
	privacy := iqs[0].GetChildByTag("privacy")
	requireAttrs(t, privacy, waBinary.Attrs{"addressing_mode": "lid"})
	requireAttrs(t, privacy.GetChildByTag("list"), waBinary.Attrs{"name": "last", "value": "contact_blacklist"})

	if _, err = cli.GetPrivacyExceptions(context.Background(), types.PrivacySettingTypeOnline); !errors.Is(err, ErrNoPrivacyExceptions) {
		t.Fatalf("online exceptions returned %v", err)
	}
}

func TestGetPrivacyExceptionsFallsBackToPhoneNumbers(t *testing.T) {
	respond := func(code string) iqResponder {
		return func(node *waBinary.Node) *waBinary.Node {
			privacy := node.GetChildByTag("privacy")
			if privacy.AttrGetter().OptionalString("addressing_mode") == "lid" {
				return peopleIQError(node, code, "error")
			}
			return peopleIQResult(exceptionsNode("pn", "hash1", waBinary.Attrs{"jid": peopleTestPN, "lid": peopleTestLID}))(node)
		}
	}
	cli, sent := newPeopleTestClient(t, nil, respond("400"))
	list, err := cli.GetPrivacyExceptions(context.Background(), types.PrivacySettingTypeStatus)
	if err != nil {
		t.Fatal(err)
	}
	if list.AddressingMode != types.AddressingModePN || len(list.Users) != 1 || list.Users[0] != (types.PrivacyExceptionUser{LID: peopleTestLID, PN: peopleTestPN}) {
		t.Fatalf("unexpected list %+v", list)
	}
	if n := len(sent.iqs()); n != 2 {
		t.Fatalf("sent %d requests", n)
	}

	cli, sent = newPeopleTestClient(t, nil, respond("429"))
	if _, err = cli.GetPrivacyExceptions(context.Background(), types.PrivacySettingTypeStatus); err == nil || len(sent.iqs()) != 1 {
		t.Fatalf("rate limited request returned %v after %d requests", err, len(sent.iqs()))
	}
}

func TestParsePrivacyExceptionsMalformed(t *testing.T) {
	empty, err := parsePrivacyExceptions(types.PrivacySettingTypeStatus, &waBinary.Node{Tag: "privacy"})
	if err != nil || empty.DHash != "" || len(empty.Users) != 0 {
		t.Fatalf("missing list parsed as %+v, %v", empty, err)
	}
	for name, node := range map[string]waBinary.Node{
		"no dhash":       {Tag: "privacy", Content: []waBinary.Node{{Tag: "list"}}},
		"no address":     exceptionsNode("lid", "hash1", waBinary.Attrs{"username": "someone"}),
		"group":          exceptionsNode("lid", "hash1", waBinary.Attrs{"jid": types.NewJID("1", types.GroupServer)}),
		"jid wrong type": exceptionsNode("lid", "hash1", waBinary.Attrs{"jid": 5}),
	} {
		if list, err := parsePrivacyExceptions(types.PrivacySettingTypeStatus, &node); err == nil {
			t.Errorf("%s: parsed as %+v", name, list)
		}
	}
}

func privacyCategory(attrs waBinary.Attrs, content ...waBinary.Node) waBinary.Node {
	return waBinary.Node{Tag: "privacy", Content: []waBinary.Node{{Tag: "category", Attrs: attrs, Content: content}}}
}

func TestUpdatePrivacyExceptions(t *testing.T) {
	pns := map[types.JID]types.JID{peopleTestLID2: peopleTestPN2}
	cli, sent := newPeopleTestClient(t, pns, peopleIQResult(privacyCategory(waBinary.Attrs{
		"name": "last", "value": "contact_blacklist", "dhash": "hash2",
	})))
	before := &types.PrivacySettings{LastSeen: types.PrivacySettingAll, Online: types.PrivacySettingMatchLastSeen}
	cli.privacySettingsCache.Store(before)
	list := &types.PrivacyExceptions{
		Setting: types.PrivacySettingTypeLastSeen, AddressingMode: types.AddressingModeLID, DHash: "hash1",
		Users: []types.PrivacyExceptionUser{{LID: peopleTestLID, PN: peopleTestPN}},
	}
	updated, err := cli.UpdatePrivacyExceptions(context.Background(), list, []types.JID{peopleTestLID2}, []types.JID{peopleTestLID})
	if err != nil {
		t.Fatal(err)
	}
	want := &types.PrivacyExceptions{
		Setting: types.PrivacySettingTypeLastSeen, AddressingMode: types.AddressingModeLID, DHash: "hash2",
		Users: []types.PrivacyExceptionUser{{LID: peopleTestLID2, PN: peopleTestPN2}},
	}
	if !reflect.DeepEqual(updated, want) || len(list.Users) != 1 || list.Users[0].LID != peopleTestLID {
		t.Fatalf("updated = %+v, original = %+v", updated, list)
	}
	iqs := sent.iqs()
	if len(iqs) != 1 || iqs[0].Attrs["type"] != "set" {
		t.Fatalf("unexpected requests: %v", iqs)
	}
	privacy := iqs[0].GetChildByTag("privacy")
	requireAttrs(t, privacy, waBinary.Attrs{"addressing_mode": "lid"})
	category := privacy.GetChildByTag("category")
	requireAttrs(t, category, waBinary.Attrs{"name": "last", "value": "contact_blacklist", "dhash": "hash1"})
	users := category.GetChildren()
	if len(users) != 2 {
		t.Fatalf("sent %d users", len(users))
	}
	requireAttrs(t, users[0], waBinary.Attrs{"action": "add", "jid": peopleTestLID2, "pn_jid": peopleTestPN2})
	requireAttrs(t, users[1], waBinary.Attrs{"action": "remove", "jid": peopleTestLID, "pn_jid": peopleTestPN})
	cached, err := cli.TryFetchPrivacySettings(context.Background(), false)
	if err != nil || cached.LastSeen != types.PrivacySettingContactBlacklist || cached.Online != types.PrivacySettingMatchLastSeen {
		t.Fatalf("cached settings = %+v, %v", cached, err)
	}
	if before.LastSeen != types.PrivacySettingAll {
		t.Fatal("the previously returned settings were modified")
	}
}

func TestUpdatePrivacyExceptionsWithoutLID(t *testing.T) {
	cli, sent := newPeopleTestClient(t, nil, peopleIQResult(privacyCategory(waBinary.Attrs{
		"name": "groupadd", "value": "contact_blacklist", "dhash": "hash1",
	})))
	list := &types.PrivacyExceptions{Setting: types.PrivacySettingTypeGroupAdd}
	if _, err := cli.UpdatePrivacyExceptions(context.Background(), list, []types.JID{peopleTestPN}, nil); err != nil {
		t.Fatal(err)
	}
	privacy := sent.iqs()[0].GetChildByTag("privacy")
	requireAttrs(t, privacy, waBinary.Attrs{})
	requireAttrs(t, privacy.GetChildByTag("category"), waBinary.Attrs{"name": "groupadd", "value": "contact_blacklist", "dhash": "none"})
	requireAttrs(t, privacy.GetChildByTag("category", "user"), waBinary.Attrs{"action": "add", "jid": peopleTestPN})

	if _, err := cli.UpdatePrivacyExceptions(context.Background(), list, []types.JID{peopleTestLID}, nil); err == nil {
		t.Fatal("a LID without a known phone number was accepted")
	} else if len(sent.iqs()) != 1 {
		t.Fatal("a request was sent for an unresolved user")
	}
}

func TestUpdatePrivacyExceptionsConflict(t *testing.T) {
	cli, sent := newPeopleTestClient(t, nil, func(node *waBinary.Node) *waBinary.Node {
		if node.Attrs["type"] == "set" {
			return peopleIQResult(privacyCategory(
				waBinary.Attrs{"name": "status", "value": "error"},
				waBinary.Node{Tag: "error", Attrs: waBinary.Attrs{"code": "409", "text": "conflict"}},
			))(node)
		}
		return peopleIQResult(exceptionsNode("lid", "hash9", waBinary.Attrs{"jid": peopleTestLID, "pn_jid": peopleTestPN}))(node)
	})
	list := &types.PrivacyExceptions{Setting: types.PrivacySettingTypeStatus, DHash: "hash1"}
	current, err := cli.UpdatePrivacyExceptions(context.Background(), list, nil, nil)
	if !errors.Is(err, ErrPrivacyExceptionsConflict) {
		t.Fatalf("conflict returned %v", err)
	}
	if current == nil || current.DHash != "hash9" || len(current.Users) != 1 || len(sent.iqs()) != 2 {
		t.Fatalf("current list = %+v after %d requests", current, len(sent.iqs()))
	}
}

func TestSetPrivacySettingReportsCategoryError(t *testing.T) {
	cli, _ := newPeopleTestClient(t, nil, peopleIQResult(privacyCategory(
		waBinary.Attrs{"name": "last", "value": "error"},
		waBinary.Node{Tag: "error", Attrs: waBinary.Attrs{"code": "400", "text": "bad-request"}},
	)))
	cli.privacySettingsCache.Store(&types.PrivacySettings{LastSeen: types.PrivacySettingAll})
	if _, err := cli.SetPrivacySetting(context.Background(), types.PrivacySettingTypeLastSeen, types.PrivacySettingNone); !errors.Is(err, ErrIQBadRequest) {
		t.Fatalf("refused change returned %v", err)
	}
	if cached := cli.GetPrivacySettings(context.Background()); cached.LastSeen != types.PrivacySettingAll {
		t.Fatalf("refused change was cached: %+v", cached)
	}
}

func TestPrivacyNotificationRefreshesSettings(t *testing.T) {
	cli, sent := newPeopleTestClient(t, nil, peopleIQResult(privacyCategory(waBinary.Attrs{"name": "last", "value": "contact_blacklist"})))
	var got []*events.PrivacySettings
	cli.AddEventHandler(func(evt any) {
		if e, ok := evt.(*events.PrivacySettings); ok {
			got = append(got, e)
		}
	})
	before := &types.PrivacySettings{LastSeen: types.PrivacySettingAll}
	cli.privacySettingsCache.Store(before)

	inline := privacyCategory(waBinary.Attrs{"name": "last", "value": "contacts"})
	cli.handlePrivacySettingsNotification(context.Background(), &inline)
	if len(sent.iqs()) != 0 {
		t.Fatal("a notification with the new value sent a query")
	}
	cli.handlePrivacySettingsNotification(context.Background(), &waBinary.Node{Tag: "privacy"})
	if len(sent.iqs()) != 1 {
		t.Fatal("a notification without values didn't refresh the settings")
	}
	if before.LastSeen != types.PrivacySettingAll {
		t.Fatal("the previously returned settings were modified")
	}
	want := []events.PrivacySettings{
		{LastSeenChanged: true, NewSettings: types.PrivacySettings{LastSeen: types.PrivacySettingContacts}},
		{LastSeenChanged: true, NewSettings: types.PrivacySettings{LastSeen: types.PrivacySettingContactBlacklist}},
	}
	if len(got) != 2 || *got[0] != want[0] || *got[1] != want[1] {
		t.Fatalf("unexpected events %+v", got)
	}
}
