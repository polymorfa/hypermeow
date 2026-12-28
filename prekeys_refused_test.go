// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"testing"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func TestRefusedCompanionRefreshesDeviceList(t *testing.T) {
	user := types.NewJID("100000000000001", types.HiddenUserServer)
	other := types.NewJID("100000000000002", types.HiddenUserServer)
	companion := types.JID{User: user.User, Device: 4, Server: user.Server}
	errorNode := func(code string) []waBinary.Node {
		return []waBinary.Node{{Tag: "error", Attrs: waBinary.Attrs{"code": code, "text": "not-acceptable"}}}
	}
	perUser := func(code string) func([]types.JID) (string, []waBinary.Node) {
		return func(devices []types.JID) (string, []waBinary.Node) {
			var users []waBinary.Node
			for _, jid := range devices {
				users = append(users, waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": jid}, Content: errorNode(code)})
			}
			return "result", []waBinary.Node{{Tag: "list", Content: users}}
		}
	}
	whole := func(code string) func([]types.JID) (string, []waBinary.Node) {
		return func([]types.JID) (string, []waBinary.Node) { return "error", errorNode(code) }
	}
	for name, test := range map[string]struct {
		devices []types.JID
		respond func([]types.JID) (string, []waBinary.Node)
		forget  bool
	}{
		"companion refused":            {[]types.JID{companion}, perUser("406"), true},
		"request refused":              {[]types.JID{companion}, whole("406"), true},
		"primary refused":              {[]types.JID{user}, perUser("406"), false},
		"request with primary refused": {[]types.JID{companion, other}, whole("406"), false},
		"another error":                {[]types.JID{companion}, perUser("500"), false},
		"request fails differently":    {[]types.JID{companion}, whole("500"), false},
	} {
		t.Run(name, func(t *testing.T) {
			device, _ := newSignalTestDevice(types.JID{User: "15550000000", Device: 7, Server: types.DefaultUserServer}, &lidStub{})
			cli := NewClient(device, waLog.Noop)
			sent := &sentNodes{}
			cli.testSendHook = func(raw []byte) error {
				if err := sent.hook(raw); err != nil {
					return err
				}
				sent.mu.Lock()
				request := sent.nodes[len(sent.nodes)-1]
				sent.mu.Unlock()
				kind, content := test.respond(test.devices)
				cli.receiveResponse(context.Background(), &waBinary.Node{Tag: "iq", Attrs: waBinary.Attrs{
					"id": request.AttrGetter().String("id"), "type": kind, "from": types.ServerJID,
				}, Content: content})
				return nil
			}
			fill := func() {
				ensureMap(&cli.userDevicesCache)[user] = deviceCache{devices: []types.JID{user, companion}}
				ensureMap(&cli.userDevicesCache)[other] = deviceCache{devices: []types.JID{other}}
			}
			cached := func(jid types.JID) bool {
				_, ok := cli.userDevicesCache[jid]
				return ok
			}
			fill()
			if got := cli.fetchPreKeysNoError(context.Background(), test.devices); len(got) != 0 {
				t.Fatalf("got bundles %v", got)
			}
			if cached(user) == test.forget || !cached(other) {
				t.Fatalf("cached lists: user %t, other %t", cached(user), cached(other))
			}
			if !test.forget {
				return
			}
			// The server may keep listing the companion. That must not cost a request per message.
			fill()
			cli.fetchPreKeysNoError(context.Background(), test.devices)
			if !cached(user) {
				t.Error("the list was dropped again right away")
			}
			cli.refusedCompanions[companion] = time.Now().Add(-refusedCompanionInterval)
			cli.fetchPreKeysNoError(context.Background(), test.devices)
			if cached(user) {
				t.Error("the list was kept after the interval")
			}
		})
	}
}
