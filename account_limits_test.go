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

func mexResult(data string) iqResponder {
	return peopleIQResult(waBinary.Node{Tag: "result", Content: []byte(data)})
}

func requireMexQuery(t *testing.T, sent *sentNodes, id, payload string) {
	t.Helper()
	iqs := sent.iqs()
	if len(iqs) != 1 || iqs[0].Attrs["xmlns"] != "w:mex" {
		t.Fatalf("unexpected requests: %v", iqs)
	}
	query := iqs[0].GetChildByTag("query")
	requireAttrs(t, query, waBinary.Attrs{"query_id": id})
	if got, _ := query.Content.([]byte); string(got) != payload {
		t.Fatalf("query payload = %s, want %s", got, payload)
	}
}

const testQuotaJSON = `{"total_quota":-1,"used_quota":"12","cycle_start_timestamp":"1700000000","cycle_end_timestamp":1700000001,` +
	`"server_sent_timestamp":"1700000002","ote_status":"ELIGIBLE","mv_status":"SOMETHING_NEW","capping_status":"NONE",` +
	`"subscription_status":{"status":"ACTIVE","name":"MP4B"}}`

func testQuota() types.NewChatQuota {
	return types.NewChatQuota{
		Total: new(int64(-1)), Used: new(int64(12)),
		CycleStart: time.Unix(1700000000, 0), CycleEnd: time.Unix(1700000001, 0), ServerSentAt: time.Unix(1700000002, 0),
		Status: types.NewChatQuotaStatusNone, OTEStatus: "ELIGIBLE", MVStatus: "SOMETHING_NEW",
		Subscription: &types.NewChatQuotaSubscription{Name: "MP4B", Status: "ACTIVE"},
	}
}

func TestGetNewChatQuota(t *testing.T) {
	cli, sent := newPeopleTestClient(t, nil, mexResult(`{"data":{"xwa2_message_capping_info":`+testQuotaJSON+`}}`))
	quota, err := cli.GetNewChatQuota(context.Background())
	if err != nil || !reflect.DeepEqual(*quota, testQuota()) {
		t.Fatalf("quota = %+v, %v", quota, err)
	}
	requireMexQuery(t, sent, "27910975521856601", `{"variables":{"input":{"type":"INDIVIDUAL_NEW_CHAT_THREAD"}}}`)

	cli, _ = newPeopleTestClient(t, nil, mexResult(`{"data":{"xwa2_message_capping_info":{"total_quota":0,"used_quota":null,"cycle_end_timestamp":"","subscription_status":null}}}`))
	quota, err = cli.GetNewChatQuota(context.Background())
	if err != nil || !reflect.DeepEqual(*quota, types.NewChatQuota{Total: new(int64(0))}) {
		t.Fatalf("sparse quota = %+v, %v", quota, err)
	}
	for _, data := range []string{
		`{"data":null}`,
		`{"data":{"xwa2_message_capping_info":null}}`,
		`{"data":{"xwa2_message_capping_info":[]}}`,
		`{"data":{"xwa2_message_capping_info":{"total_quota":"many"}}}`,
		`{"data":{"xwa2_message_capping_info":{"total_quota":99999999999999999999}}}`,
	} {
		cli, _ = newPeopleTestClient(t, nil, mexResult(data))
		if quota, err = cli.GetNewChatQuota(context.Background()); err == nil {
			t.Errorf("%s parsed as %+v", data, quota)
		}
	}
}

func TestNewChatQuotaNotification(t *testing.T) {
	const opName = "MessageCappingInfoNotification"
	cli, _ := newPeopleTestClient(t, nil, nil)
	got := collectEvents(cli)
	for _, value := range []string{`null`, `"text"`, `{"used_quota":{}}`} {
		cli.handleMexNotification(context.Background(), mexNotification(opName, `{"data":{"xwa2_notify_new_chat_messages_capping_info_update":`+value+`}}`))
	}
	requireEvents(t, *got)
	cli.handleMexNotification(context.Background(), mexNotification(opName, `{"data":{"xwa2_notify_new_chat_messages_capping_info_update":`+testQuotaJSON+`}}`))
	requireEvents(t, *got, &events.NewChatQuotaUpdate{
		Mex:          events.MexNotificationData{Timestamp: time.Unix(1700000000, 0), OpName: opName},
		NewChatQuota: testQuota(),
	})
}

func TestGetAccountReachoutTimelock(t *testing.T) {
	cli, sent := newPeopleTestClient(t, nil, mexResult(`{"data":{"xwa2_fetch_account_reachout_timelock":{"is_active":true,"time_enforcement_ends":"1700000000","enforcement_type":"NEW_TYPE"}}}`))
	timelock, err := cli.GetAccountReachoutTimelock(context.Background())
	if err != nil || *timelock != (types.AccountReachoutTimelock{IsActive: true, EnforcementType: "NEW_TYPE", EndsAt: time.Unix(1700000000, 0)}) {
		t.Fatalf("timelock = %+v, %v", timelock, err)
	}
	requireMexQuery(t, sent, "23983697327930364", `{"variables":{}}`)

	cli, _ = newPeopleTestClient(t, nil, mexResult(`{"data":{"xwa2_fetch_account_reachout_timelock":{"is_active":false,"time_enforcement_ends":null,"enforcement_type":null}}}`))
	if timelock, err = cli.GetAccountReachoutTimelock(context.Background()); err != nil || *timelock != (types.AccountReachoutTimelock{}) {
		t.Fatalf("inactive timelock = %+v, %v", timelock, err)
	}
	for _, data := range []string{
		`{"data":{"xwa2_fetch_account_reachout_timelock":null}}`,
		`{"data":{"xwa2_fetch_account_reachout_timelock":{}}}`,
		`{"data":{"xwa2_fetch_account_reachout_timelock":{"is_active":"yes"}}}`,
	} {
		cli, _ = newPeopleTestClient(t, nil, mexResult(data))
		if timelock, err = cli.GetAccountReachoutTimelock(context.Background()); err == nil {
			t.Errorf("%s parsed as %+v", data, timelock)
		}
	}
}
