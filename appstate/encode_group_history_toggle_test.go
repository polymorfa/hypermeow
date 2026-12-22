// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package appstate

import (
	"reflect"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waSyncAction"
	"github.com/polymorfa/hypermeow/types"
)

func TestBuildGroupHistoryToggle(t *testing.T) {
	groupJID := types.NewJID("120363000000001", types.GroupServer)

	for _, tc := range []struct {
		name     string
		enabled  bool
		wantMode waSyncAction.GroupHistoryToggleAction_GroupHistoryToggleMode
	}{
		{name: "on", enabled: true, wantMode: waSyncAction.GroupHistoryToggleAction_GROUP_HISTORY_TOGGLE_MODE_ON},
		{name: "off", enabled: false, wantMode: waSyncAction.GroupHistoryToggleAction_GROUP_HISTORY_TOGGLE_MODE_OFF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			patch := BuildGroupHistoryToggle(groupJID, tc.enabled)
			if patch.Type != WAPatchRegularLow || len(patch.Mutations) != 1 {
				t.Fatalf("unexpected patch: %#v", patch)
			}
			m := patch.Mutations[0]
			if m.Version != 1 || !reflect.DeepEqual(m.Index, []string{IndexGroupHistoryToggle, groupJID.String()}) {
				t.Fatalf("unexpected mutation: %#v", m)
			}
			act := m.Value.GetGroupHistoryToggleAction()
			if act == nil || act.GroupHistoryToggleMode == nil || act.GetGroupHistoryToggleMode() != tc.wantMode {
				t.Fatalf("unexpected action: %#v (want mode %v)", act, tc.wantMode)
			}

			raw, err := proto.Marshal(m.Value)
			if err != nil {
				t.Fatal(err)
			}
			var decoded waSyncAction.SyncActionValue
			if err := proto.Unmarshal(raw, &decoded); err != nil {
				t.Fatal(err)
			}
			if decoded.GetGroupHistoryToggleAction().GetGroupHistoryToggleMode() != tc.wantMode {
				t.Fatalf("round-trip mode = %v, want %v", decoded.GetGroupHistoryToggleAction().GetGroupHistoryToggleMode(), tc.wantMode)
			}
		})
	}
}
