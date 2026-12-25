// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"testing"

	"github.com/polymorfa/libsignal-protocol-go/session"

	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
)

func TestMediaStanzaTypes(t *testing.T) {
	to := types.NewJID("2", types.DefaultUserServer)
	device, _ := newSignalTestDevice(types.NewJID("1", types.DefaultUserServer), &lidStub{})
	peer, _ := newSignalTestDevice(to, &lidStub{})
	cli := NewClient(device, nil)
	ensureMap(&cli.userDevicesCache)[to] = deviceCache{devices: []types.JID{to}}
	builder := session.NewBuilderFromSignal(device, to.SignalAddress(), pbSerializer)
	if err := builder.ProcessBundle(t.Context(), signalTestBundle(t, peer, 0)); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		msg   *waE2E.Message
		media string
	}{
		{&waE2E.Message{PtvMessage: &waE2E.VideoMessage{}}, "ptv"},
		{&waE2E.Message{LocationMessage: &waE2E.LocationMessage{}}, "location"},
		{&waE2E.Message{LocationMessage: &waE2E.LocationMessage{IsLive: new(true)}}, "livelocation"},
		{&waE2E.Message{LiveLocationMessage: &waE2E.LiveLocationMessage{}}, ""},
		{&waE2E.Message{GroupInviteMessage: &waE2E.GroupInviteMessage{}}, "url"},
		{&waE2E.Message{ContactMessage: &waE2E.ContactMessage{}}, "vcard"},
		{&waE2E.Message{ContactsArrayMessage: &waE2E.ContactsArrayMessage{}}, "contact_array"},
		{&waE2E.Message{ProductMessage: &waE2E.ProductMessage{}}, "product"},
	} {
		p, d, err := marshalMessage(to, tc.msg)
		if err != nil {
			t.Fatal(err)
		}
		node, _, err := cli.prepareMessageNode(t.Context(), to, "id", tc.msg, []types.JID{to}, p, d, &MessageDebugTimings{}, nodeExtraParams{})
		if err != nil {
			t.Fatal(err)
		}
		enc, ok := node.GetOptionalChildByTag("participants", "to", "enc")
		value, present := enc.Attrs["mediatype"]
		if !ok || node.Attrs["type"] != "media" || present != (tc.media != "") || present && value != tc.media {
			t.Errorf("%T %q: message %v, enc %v", tc.msg, tc.media, node.Attrs, enc.Attrs)
		}
	}
}

func BenchmarkMessageClassification(b *testing.B) {
	msg := &waE2E.Message{Conversation: new("test")}
	b.ReportAllocs()
	for b.Loop() {
		getTypeFromMessage(msg)
		getMediaTypeFromMessage(msg)
	}
}
