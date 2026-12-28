// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/polymorfa/hypermeow/appstate"
	"github.com/polymorfa/hypermeow/proto/waServerSync"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func TestRequestMissingAppStateKeysForgetsOnSendFailure(t *testing.T) {
	ctx := context.Background()
	ownID := types.NewJID("15550001111", types.DefaultUserServer)
	ownLID := types.NewJID("100000000001", types.HiddenUserServer)
	ownDev, _ := newSignalTestDevice(ownID, &lidStub{pn: ownID, lid: ownLID})
	ownDev.LID = ownLID

	cli := &Client{
		Store:        ownDev,
		Log:          waLog.Noop,
		appStateProc: appstate.NewProcessor(ownDev, waLog.Noop),
	}
	// Fail any outbound send so SendPeerMessage returns an error.
	cli.testSendHook = func([]byte) error {
		return errors.New("simulated send failure")
	}

	keyID := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06}
	patches := &appstate.PatchList{
		Patches: []*waServerSync.SyncdPatch{{
			KeyID: &waServerSync.KeyId{ID: keyID},
		}},
	}

	cli.requestMissingAppStateKeys(ctx, patches)

	cli.appStateKeyRequestsLock.RLock()
	_, stillTracked := cli.appStateKeyRequests[hex.EncodeToString(keyID)]
	cli.appStateKeyRequestsLock.RUnlock()
	if stillTracked {
		t.Fatal("failed app-state key request remained cached in appStateKeyRequests")
	}
}
