// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
)

func serverPing(changes waBinary.Attrs) waBinary.Node {
	attrs := waBinary.Attrs{"from": types.ServerJID, "type": "get", "xmlns": "urn:xmpp:ping", "t": "1700000000", "id": "srv-1"}
	for key, value := range changes {
		if attrs[key] = value; value == nil {
			delete(attrs, key)
		}
	}
	return waBinary.Node{Tag: "iq", Attrs: attrs}
}

func TestAnswerServerPing(t *testing.T) {
	for _, held := range []bool{false, true} {
		f := newGateFixture(t)
		sent := &sentNodes{}
		f.cli.testSendHook = sent.hook
		answers := func() []*waBinary.Node {
			sent.mu.Lock()
			defer sent.mu.Unlock()
			return append([]*waBinary.Node(nil), sent.nodes...)
		}
		receive := func(node waBinary.Node) {
			t.Helper()
			data, err := waBinary.Marshal(node)
			if err != nil {
				t.Fatal(err)
			}
			f.receive(f.ctx, data)
		}
		if held {
			f.send("success", "")
			<-f.entered
		}
		// None of these is a request from the server.
		receive(serverPing(waBinary.Attrs{"type": "result"}))
		receive(serverPing(waBinary.Attrs{"xmlns": "w:p"}))
		receive(serverPing(waBinary.Attrs{"from": types.NewJID("100000000000001", types.HiddenUserServer)}))
		receive(serverPing(nil))
		eventually(t, "the ping was not answered", func() bool { return len(answers()) > 0 })
		receive(serverPing(waBinary.Attrs{"id": nil}))
		eventually(t, "the ping without an ID was not answered", func() bool { return len(answers()) > 1 })
		got := answers()
		if len(got) != 2 {
			t.Fatalf("held=%t: sent %d nodes, want 2", held, len(got))
		}
		for i, node := range got {
			ag := node.AttrGetter()
			if node.Tag != "iq" || ag.String("type") != "result" || ag.JID("to") != types.ServerJID || !ag.OK() || node.Content != nil {
				t.Errorf("held=%t: unexpected answer %s", held, node)
			}
			if id := ag.String("id"); id == "" || (i == 0) != (id == "srv-1") {
				t.Errorf("held=%t: answer %d has ID %q", held, i, id)
			}
		}
		if held {
			f.answer <- false
		}
	}
}
