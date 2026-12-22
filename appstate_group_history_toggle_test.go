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
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func TestDispatchAppStateGroupHistoryToggle(t *testing.T) {
	cli := &Client{Log: waLog.Noop}
	groupJID := types.NewJID("120363000000001", types.GroupServer)
	userJID := types.NewJID("15551234567", types.DefaultUserServer)
	tsMs := int64(1700006000000)

	for _, tc := range []struct {
		name        string
		mode        waSyncAction.GroupHistoryToggleAction_GroupHistoryToggleMode
		fullSync    bool
		wantEnabled bool
	}{
		{
			name:        "enabled",
			mode:        waSyncAction.GroupHistoryToggleAction_GROUP_HISTORY_TOGGLE_MODE_ON,
			fullSync:    false,
			wantEnabled: true,
		},
		{
			name:        "disabled from full sync",
			mode:        waSyncAction.GroupHistoryToggleAction_GROUP_HISTORY_TOGGLE_MODE_OFF,
			fullSync:    true,
			wantEnabled: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := appstate.Mutation{
				Operation: waServerSync.SyncdMutation_SET,
				Version:   1,
				Index:     []string{appstate.IndexGroupHistoryToggle, groupJID.String()},
				Action: &waSyncAction.SyncActionValue{
					Timestamp: proto.Int64(tsMs),
					GroupHistoryToggleAction: &waSyncAction.GroupHistoryToggleAction{
						GroupHistoryToggleMode: tc.mode.Enum(),
					},
				},
			}
			got, ok := cli.dispatchAppState(context.Background(), appstate.WAPatchRegularLow, m, tc.fullSync).(*events.GroupHistoryToggle)
			if !ok {
				t.Fatalf("expected *events.GroupHistoryToggle, got %T", got)
			}
			if got.JID != groupJID || got.Enabled != tc.wantEnabled || got.FromFullSync != tc.fullSync || !got.Timestamp.Equal(time.UnixMilli(tsMs)) {
				t.Fatalf("unexpected event: %#v", got)
			}
			if got.Action.GetGroupHistoryToggleMode() != tc.mode {
				t.Fatalf("unexpected raw action mode: %v", got.Action.GetGroupHistoryToggleMode())
			}
		})
	}

	unknownMode := waSyncAction.GroupHistoryToggleAction_GroupHistoryToggleMode(99)
	malformed := []struct {
		name     string
		mutation appstate.Mutation
	}{
		{
			name: "remove operation",
			mutation: appstate.Mutation{
				Operation: waServerSync.SyncdMutation_REMOVE,
				Index:     []string{appstate.IndexGroupHistoryToggle, groupJID.String()},
				Action: &waSyncAction.SyncActionValue{
					GroupHistoryToggleAction: &waSyncAction.GroupHistoryToggleAction{
						GroupHistoryToggleMode: waSyncAction.GroupHistoryToggleAction_GROUP_HISTORY_TOGGLE_MODE_ON.Enum(),
					},
				},
			},
		},
		{
			name: "missing chat jid",
			mutation: appstate.Mutation{
				Operation: waServerSync.SyncdMutation_SET,
				Index:     []string{appstate.IndexGroupHistoryToggle},
				Action: &waSyncAction.SyncActionValue{
					GroupHistoryToggleAction: &waSyncAction.GroupHistoryToggleAction{
						GroupHistoryToggleMode: waSyncAction.GroupHistoryToggleAction_GROUP_HISTORY_TOGGLE_MODE_ON.Enum(),
					},
				},
			},
		},
		{
			name: "extra index part",
			mutation: appstate.Mutation{
				Operation: waServerSync.SyncdMutation_SET,
				Index:     []string{appstate.IndexGroupHistoryToggle, groupJID.String(), "extra"},
				Action: &waSyncAction.SyncActionValue{
					GroupHistoryToggleAction: &waSyncAction.GroupHistoryToggleAction{
						GroupHistoryToggleMode: waSyncAction.GroupHistoryToggleAction_GROUP_HISTORY_TOGGLE_MODE_ON.Enum(),
					},
				},
			},
		},
		{
			name: "non-group jid",
			mutation: appstate.Mutation{
				Operation: waServerSync.SyncdMutation_SET,
				Index:     []string{appstate.IndexGroupHistoryToggle, userJID.String()},
				Action: &waSyncAction.SyncActionValue{
					GroupHistoryToggleAction: &waSyncAction.GroupHistoryToggleAction{
						GroupHistoryToggleMode: waSyncAction.GroupHistoryToggleAction_GROUP_HISTORY_TOGGLE_MODE_ON.Enum(),
					},
				},
			},
		},
		{
			name: "nil action",
			mutation: appstate.Mutation{
				Operation: waServerSync.SyncdMutation_SET,
				Index:     []string{appstate.IndexGroupHistoryToggle, groupJID.String()},
				Action:    &waSyncAction.SyncActionValue{},
			},
		},
		{
			name: "nil mode",
			mutation: appstate.Mutation{
				Operation: waServerSync.SyncdMutation_SET,
				Index:     []string{appstate.IndexGroupHistoryToggle, groupJID.String()},
				Action: &waSyncAction.SyncActionValue{
					GroupHistoryToggleAction: &waSyncAction.GroupHistoryToggleAction{},
				},
			},
		},
		{
			name: "unknown mode 0",
			mutation: appstate.Mutation{
				Operation: waServerSync.SyncdMutation_SET,
				Index:     []string{appstate.IndexGroupHistoryToggle, groupJID.String()},
				Action: &waSyncAction.SyncActionValue{
					GroupHistoryToggleAction: &waSyncAction.GroupHistoryToggleAction{
						GroupHistoryToggleMode: waSyncAction.GroupHistoryToggleAction_GROUP_HISTORY_TOGGLE_MODE_UNKNOWN.Enum(),
					},
				},
			},
		},
		{
			name: "unrecognized enum value",
			mutation: appstate.Mutation{
				Operation: waServerSync.SyncdMutation_SET,
				Index:     []string{appstate.IndexGroupHistoryToggle, groupJID.String()},
				Action: &waSyncAction.SyncActionValue{
					GroupHistoryToggleAction: &waSyncAction.GroupHistoryToggleAction{
						GroupHistoryToggleMode: &unknownMode,
					},
				},
			},
		},
	}
	for _, tc := range malformed {
		t.Run(tc.name, func(t *testing.T) {
			if evt := cli.dispatchAppState(context.Background(), appstate.WAPatchRegularLow, tc.mutation, false); evt != nil {
				t.Fatalf("expected nil event for %s, got %#v", tc.name, evt)
			}
		})
	}
}
