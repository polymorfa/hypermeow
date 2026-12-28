// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"testing"

	"github.com/polymorfa/hypermeow/appstate"
	"github.com/polymorfa/hypermeow/proto/waServerSync"
)

func TestAppStateDispatchInvalidIndex(t *testing.T) {
	cli := &Client{}
	for _, index := range [][]string{
		nil, {appstate.IndexLabelEdit}, {appstate.IndexLabelEdit, ""},
		{appstate.IndexLabelAssociationChat, "", "chat"},
		{appstate.IndexLabelAssociationMessage, "", "chat", "message", "0", "0"},
	} {
		for _, op := range []waServerSync.SyncdMutation_SyncdOperation{waServerSync.SyncdMutation_SET, waServerSync.SyncdMutation_REMOVE} {
			if evt := cli.dispatchAppState(t.Context(), appstate.WAPatchRegular, appstate.Mutation{Operation: op, Index: index}, false); evt != nil {
				t.Errorf("got %T for index %q", evt, index)
			}
		}
	}
}
