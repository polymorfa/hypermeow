// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
)

func TestIsOnWhatsAppSendsPlainNumber(t *testing.T) {
	cli, _ := newPreKeyFetchClient(t, map[string]string{})
	contact := func(jid any, kind string, content any) waBinary.Node {
		return waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": jid}, Content: []waBinary.Node{
			{Tag: "contact", Attrs: waBinary.Attrs{"type": kind}, Content: content},
		}}
	}
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		return usyncResult(node,
			contact(lidDevice("200000000000002", 0), "in", []byte("+15550000002")),
			contact(pnDevice("15550000003", 0), "out", []byte("15550000003@c.us")),
			contact(pnDevice("15550000004", 0), "in", nil),
			contact("not a JID", "in", []byte("+15550000005")),
		)
	})
	result, err := cli.IsOnWhatsApp(context.Background(), []string{"+15550000002", "15550000003"})
	if err != nil {
		t.Fatal(err)
	}

	list := sent.iqs()[0].GetChildByTag("usync", "list")
	users := list.GetChildren()
	if len(users) != 2 {
		t.Fatalf("queried %d users", len(users))
	}
	for i, want := range []string{"+15550000002", "15550000003"} {
		children := users[i].GetChildren()
		if len(users[i].Attrs) != 0 || len(children) != 1 || children[0].Tag != "contact" || len(children[0].Attrs) != 0 {
			t.Fatalf("user %d = %v", i, users[i])
		}
		if got, ok := children[0].Content.([]byte); !ok || string(got) != want {
			t.Errorf("contact %d = %q (%T), want %q as bytes", i, children[0].Content, children[0].Content, want)
		}
	}

	want := []types.IsOnWhatsAppResponse{
		{Query: "+15550000002", JID: lidDevice("200000000000002", 0), IsIn: true},
		{Query: "15550000003", JID: pnDevice("15550000003", 0)},
		{JID: pnDevice("15550000004", 0), IsIn: true},
	}
	if len(result) != len(want) {
		t.Fatalf("result = %+v", result)
	}
	for i := range want {
		if result[i].Query != want[i].Query || result[i].JID != want[i].JID || result[i].IsIn != want[i].IsIn {
			t.Errorf("result %d = %+v, want %+v", i, result[i], want[i])
		}
	}
}
