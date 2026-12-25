// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/appstate"
	"github.com/polymorfa/hypermeow/proto/waServerSync"
	"github.com/polymorfa/hypermeow/proto/waSyncAction"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

func TestBuildStatusMute(t *testing.T) {
	known := map[types.JID]types.JID{peopleTestLID: peopleTestPN}
	tests := []struct {
		name    string
		contact types.JID
		muted   bool
		pns     map[types.JID]types.JID
		want    []types.JID
	}{
		{"mute LID with known number", peopleTestLID, true, known, []types.JID{peopleTestPN}},
		{"mute LID", peopleTestLID, true, nil, []types.JID{peopleTestLID}},
		{"mute number", peopleTestPN, true, known, []types.JID{peopleTestPN}},
		{"unmute LID", peopleTestLID, false, known, []types.JID{peopleTestLID, peopleTestPN}},
		{"unmute number", peopleTestPN, false, known, []types.JID{peopleTestPN, peopleTestLID}},
		{"unmute unknown", peopleTestPN, false, nil, []types.JID{peopleTestPN}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cli, _ := newPeopleTestClient(t, test.pns, nil)
			patch, err := cli.buildStatusMute(context.Background(), test.contact, test.muted)
			if err != nil {
				t.Fatal(err)
			}
			if patch.Type != appstate.WAPatchRegularHigh || len(patch.Mutations) != len(test.want) {
				t.Fatalf("unexpected patch %+v", patch)
			}
			for i, mutation := range patch.Mutations {
				action := mutation.Value.GetUserStatusMuteAction()
				if mutation.Version != 7 || len(mutation.Index) != 2 || mutation.Index[0] != "userStatusMute" || mutation.Index[1] != test.want[i].String() ||
					action == nil || action.Muted == nil || *action.Muted != test.muted {
					t.Fatalf("unexpected mutation %+v", mutation)
				}
			}
		})
	}
	cli, sent := newPeopleTestClient(t, nil, nil)
	if err := cli.SetStatusMuted(context.Background(), types.StatusBroadcastJID, true); err == nil || len(sent.tags()) != 0 {
		t.Fatalf("muting a broadcast list returned %v", err)
	}
}

func TestStatusAudienceEvent(t *testing.T) {
	cli, _ := newPeopleTestClient(t, nil, nil)
	dispatch := func(op waServerSync.SyncdMutation_SyncdOperation, action *waSyncAction.StatusPrivacyAction) any {
		return cli.dispatchAppState(context.Background(), appstate.WAPatchRegularHigh, appstate.Mutation{
			Operation: op,
			Index:     []string{appstate.IndexStatusPrivacy},
			Action:    &waSyncAction.SyncActionValue{Timestamp: proto.Int64(1700000000000), StatusPrivacy: action},
		}, true)
	}
	action := &waSyncAction.StatusPrivacyAction{
		Mode:    waSyncAction.StatusPrivacyAction_StatusDistributionMode(99).Enum(),
		UserJID: []string{peopleTestLID.String()},
	}
	evt, ok := dispatch(waServerSync.SyncdMutation_SET, action).(*events.StatusAudience)
	if !ok || evt.Action != action || !evt.FromFullSync || !evt.Timestamp.Equal(time.UnixMilli(1700000000000)) {
		t.Fatalf("unexpected event %+v", evt)
	}
	for name, got := range map[string]any{
		"no action": dispatch(waServerSync.SyncdMutation_SET, nil),
		"no mode":   dispatch(waServerSync.SyncdMutation_SET, &waSyncAction.StatusPrivacyAction{}),
		"remove":    dispatch(waServerSync.SyncdMutation_REMOVE, action),
	} {
		if got != nil {
			t.Errorf("%s dispatched %+v", name, got)
		}
	}
}
