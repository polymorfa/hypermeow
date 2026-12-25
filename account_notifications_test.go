// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"reflect"
	"testing"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

func collectEvents(cli *Client) *[]any {
	var got []any
	cli.AddEventHandler(func(evt any) { got = append(got, evt) })
	return &got
}

func requireEvents(t *testing.T, got []any, want ...any) {
	t.Helper()
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %+v, want %+v", got, want)
	}
}

func accountSync(child waBinary.Node) *waBinary.Node {
	return &waBinary.Node{Tag: "notification", Attrs: waBinary.Attrs{
		"type": "account_sync", "id": "1", "from": peopleTestOwnPN.ToNonAD(), "t": "1700000000",
	}, Content: []waBinary.Node{child}}
}

func disappearingMode(attrs waBinary.Attrs) waBinary.Node {
	return waBinary.Node{Tag: "disappearing_mode", Attrs: attrs}
}

func TestGetDefaultDisappearingTimer(t *testing.T) {
	cli, sent := newPeopleTestClient(t, nil, peopleIQResult(disappearingMode(waBinary.Attrs{"duration": "604800", "t": "1700000001"})))
	timer, err := cli.GetDefaultDisappearingTimer(context.Background())
	if err != nil || *timer != (types.DefaultDisappearingTimer{Timer: 7 * 24 * time.Hour, SetAt: time.Unix(1700000001, 0)}) {
		t.Fatalf("timer = %+v, %v", timer, err)
	}
	iq := sent.iqs()[0]
	if iq.Attrs["xmlns"] != "disappearing_mode" || iq.Attrs["type"] != "get" || len(iq.GetChildren()) != 0 {
		t.Fatalf("unexpected request %v", iq)
	}
	for name, attrs := range map[string]waBinary.Attrs{
		"no duration": {"t": "1"},
		"no time":     {"duration": "0"},
		"negative":    {"duration": "-1", "t": "1"},
		"too long":    {"duration": "9223372036854775807", "t": "1"},
		"not numbers": {"duration": "week", "t": "1"},
	} {
		node := disappearingMode(attrs)
		if timer, err = parseDefaultDisappearingTimer(&node); err == nil {
			t.Errorf("%s: parsed as %+v", name, timer)
		}
	}
	cli, _ = newPeopleTestClient(t, nil, peopleIQResult())
	if timer, err = cli.GetDefaultDisappearingTimer(context.Background()); err == nil {
		t.Fatalf("empty response parsed as %+v", timer)
	}
}

func TestDefaultDisappearingTimerNotification(t *testing.T) {
	tests := []struct {
		name     string
		node     waBinary.Attrs
		response waBinary.Attrs
		queries  int
		want     []any
	}{
		{"inline", waBinary.Attrs{"duration": "86400", "t": "1700000001"}, nil, 0,
			[]any{&events.DefaultDisappearingTimer{DefaultDisappearingTimer: types.DefaultDisappearingTimer{Timer: 24 * time.Hour, SetAt: time.Unix(1700000001, 0)}}}},
		{"inline off", waBinary.Attrs{"duration": "0", "t": "1700000001"}, nil, 0,
			[]any{&events.DefaultDisappearingTimer{DefaultDisappearingTimer: types.DefaultDisappearingTimer{SetAt: time.Unix(1700000001, 0)}}}},
		{"modify", waBinary.Attrs{"action": "modify"}, waBinary.Attrs{"duration": "86400", "t": "1700000002"}, 1,
			[]any{&events.DefaultDisappearingTimer{DefaultDisappearingTimer: types.DefaultDisappearingTimer{Timer: 24 * time.Hour, SetAt: time.Unix(1700000002, 0)}}}},
		{"modify with malformed response", waBinary.Attrs{"action": "modify"}, waBinary.Attrs{"t": "1700000002"}, 1, nil},
		{"unknown action", waBinary.Attrs{"action": "other"}, nil, 0, nil},
		{"empty", nil, nil, 0, nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cli, sent := newPeopleTestClient(t, nil, peopleIQResult(disappearingMode(test.response)))
			got := collectEvents(cli)
			cli.handleAccountSyncNotification(context.Background(), accountSync(disappearingMode(test.node)))
			requireEvents(t, *got, test.want...)
			if n := len(sent.iqs()); n != test.queries {
				t.Fatalf("sent %d queries, want %d", n, test.queries)
			}
		})
	}
}

func TestContactNumberChangeNotification(t *testing.T) {
	full := waBinary.Attrs{"old": peopleTestPN, "new": peopleTestPN2, "old_lid": peopleTestLID, "new_lid": peopleTestLID2}
	tests := []struct {
		name  string
		child waBinary.Node
		want  []any
	}{
		{"with LIDs", waBinary.Node{Tag: "modify", Attrs: full}, []any{&events.ContactNumberChange{
			Timestamp: time.Unix(1700000000, 0), OldJID: peopleTestPN, NewJID: peopleTestPN2, OldLID: peopleTestLID, NewLID: peopleTestLID2}}},
		{"without LIDs", waBinary.Node{Tag: "modify", Attrs: waBinary.Attrs{"old": peopleTestPN, "new": peopleTestPN2}}, []any{&events.ContactNumberChange{
			Timestamp: time.Unix(1700000000, 0), OldJID: peopleTestPN, NewJID: peopleTestPN2}}},
		{"without old number", waBinary.Node{Tag: "modify", Attrs: waBinary.Attrs{"new": peopleTestPN2}}, nil},
		{"wrong type", waBinary.Node{Tag: "modify", Attrs: waBinary.Attrs{"old": "someone", "new": peopleTestPN2}}, nil},
		{"update", waBinary.Node{Tag: "update", Attrs: waBinary.Attrs{"hash": "abcd"}}, nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cli, sent := newPeopleTestClient(t, nil, nil)
			cli.SynchronousAck = true
			got := collectEvents(cli)
			cli.handleNotification(context.Background(), &waBinary.Node{Tag: "notification", Attrs: waBinary.Attrs{
				"type": "contacts", "id": "1", "from": types.ServerJID, "t": "1700000000",
			}, Content: []waBinary.Node{test.child}})
			requireEvents(t, *got, test.want...)
			if tags := sent.tags(); len(tags) != 1 || tags[0] != "ack:contacts" {
				t.Fatalf("sent %v, want only the ack", tags)
			}
		})
	}
}

func mexNotification(opName, data string) *waBinary.Node {
	return &waBinary.Node{Tag: "notification", Attrs: waBinary.Attrs{"type": "mex", "id": "1", "from": types.ServerJID, "t": "1700000000"},
		Content: []waBinary.Node{{Tag: "update", Attrs: waBinary.Attrs{"op_name": opName}, Content: []byte(data)}}}
}

func TestLIDChangeNotification(t *testing.T) {
	const opName = "LidChangeNotification"
	cli, _ := newPeopleTestClient(t, nil, nil)
	got := collectEvents(cli)
	for _, data := range []string{
		`{"data":{"xwa2_notify_lid_change":{"old":"200000000002@lid","new":null}}}`,
		`{"data":{"xwa2_notify_lid_change":{"old":"200000000002@lid","new":"15550000003@s.whatsapp.net"}}}`,
		`{"data":{"xwa2_notify_lid_change":{"old":"someone","new":"200000000003@lid"}}}`,
		`{"data":{"xwa2_notify_lid_change":{"old":5,"new":"200000000003@lid"}}}`,
		`{"data":{"xwa2_notify_lid_change":null}}`,
		`{"data":null}`,
		`not json`,
	} {
		cli.handleMexNotification(context.Background(), mexNotification(opName, data))
	}
	requireEvents(t, *got)
	want := &events.LIDChange{
		Mex: events.MexNotificationData{Timestamp: time.Unix(1700000000, 0), OpName: opName},
		Old: peopleTestLID, New: peopleTestLID2,
	}
	cli.handleMexNotification(context.Background(), mexNotification(opName, `{"data":{"xwa2_notify_lid_change":{"old":"200000000002@lid","new":"200000000003@lid"}}}`))
	cli.handleMexNotification(context.Background(), mexNotification(opName, `{"data":{"xwa2_notify_lid_change":{"old":"200000000002","new":"200000000003"}}}`))
	requireEvents(t, *got, want, want)
}
