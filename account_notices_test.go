// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"slices"
	"testing"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

func TestGetAccountDisclosures(t *testing.T) {
	notice := waBinary.Node{Tag: "notice", Attrs: waBinary.Attrs{"id": "20900727", "version": "1", "type": "2", "stage": "5", "t": "1700000000"}}
	cli, sent := newPeopleTestClient(t, nil, peopleIQResult(notice, waBinary.Node{Tag: "other"}))
	before := time.Now().Unix()
	got, err := cli.GetAccountDisclosures(context.Background())
	want := []types.AccountDisclosure{{ID: 20900727, Version: 1, Type: 2, Stage: types.AccountDisclosureStageAccepted, Timestamp: time.Unix(1700000000, 0)}}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("disclosures = %+v, %v", got, err)
	}
	iqs := sent.iqs()
	if len(iqs) != 1 || iqs[0].Attrs["xmlns"] != "tos" || iqs[0].Attrs["type"] != "get" || iqs[0].Attrs["to"] != types.ServerJID {
		t.Fatalf("unexpected requests: %v", iqs)
	}
	query := iqs[0].GetChildByTag("get_user_disclosures")
	if ts := query.AttrGetter().Int64("t"); ts < before || ts > time.Now().Unix() || len(query.Attrs) != 1 {
		t.Fatalf("unexpected query %v", &query)
	}

	cli, _ = newPeopleTestClient(t, nil, peopleIQResult())
	if got, err = cli.GetAccountDisclosures(context.Background()); err != nil || len(got) != 0 {
		t.Fatalf("empty response = %+v, %v", got, err)
	}
	cli, _ = newPeopleTestClient(t, nil, peopleIQResult(notice, waBinary.Node{Tag: "notice", Attrs: waBinary.Attrs{"id": "1", "stage": "accepted"}}))
	if got, err = cli.GetAccountDisclosures(context.Background()); err == nil {
		t.Fatalf("malformed response = %+v", got)
	}
}

func TestAccountNoticeNotifications(t *testing.T) {
	cli, sent := newPeopleTestClient(t, nil, nil)
	got := collectEvents(cli)
	for _, child := range []waBinary.Node{
		{Tag: "notice", Attrs: waBinary.Attrs{"id": "20900727", "stage": "5", "version": "2", "t": "1700000001"}},
		{Tag: "notice", Attrs: waBinary.Attrs{"id": "20900727", "t": "1700000002"}},
		{Tag: "notice", Attrs: waBinary.Attrs{"stage": "5", "t": "1700000001"}},
		{Tag: "tos", Content: []waBinary.Node{
			{Tag: "notice", Attrs: waBinary.Attrs{"id": "1", "state": "false"}},
			{Tag: "notice", Attrs: waBinary.Attrs{"state": "true"}},
			{Tag: "notice", Attrs: waBinary.Attrs{"id": "2"}},
		}},
		{Tag: "tos"},
	} {
		cli.handleAccountSyncNotification(context.Background(), accountSync(child))
	}
	requireEvents(t, *got,
		&events.AccountNotice{ID: "20900727", Stage: "5", Version: "2", Timestamp: time.Unix(1700000001, 0)},
		&events.AccountNotice{ID: "20900727", Timestamp: time.Unix(1700000002, 0)},
		&events.AccountTOS{Timestamp: time.Unix(1700000000, 0), Notices: []events.AccountTOSNotice{{ID: "1", State: "false"}, {ID: "2"}}},
	)
	if len(sent.tags()) != 0 {
		t.Fatalf("sent %v", sent.tags())
	}
}
