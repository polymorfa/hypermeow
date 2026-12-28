// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

var reportTestGroup = types.JID{User: "120363000000000001", Server: types.GroupServer}

func reportTestMessage(chat types.JID, content *waE2E.Message) *events.Message {
	sender := peopleTestLID
	sender.Device = 3
	return &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: chat, Sender: sender, IsGroup: chat.Server == types.GroupServer},
			ID:            "MSG1",
			Timestamp:     time.Unix(1700000000, 0),
		},
		Message: content,
	}
}

func reportedContent(t *testing.T, node waBinary.Node) *waE2E.Message {
	t.Helper()
	data, ok := node.Content.([]byte)
	if !ok {
		t.Fatalf("raw content is %T", node.Content)
	}
	var msg waE2E.Message
	if err := proto.Unmarshal(data, &msg); err != nil {
		t.Fatal(err)
	}
	return &msg
}

func TestReportChatUser(t *testing.T) {
	cli, sent := newPeopleTestClient(t, nil, peopleIQResult(waBinary.Node{Tag: "report", Attrs: waBinary.Attrs{"id": "R1"}}))
	content := &waE2E.Message{
		Conversation:                 proto.String("buy now"),
		SenderKeyDistributionMessage: &waE2E.SenderKeyDistributionMessage{AxolotlSenderKeyDistributionMessage: []byte{1}},
		MessageContextInfo:           &waE2E.MessageContextInfo{MessageSecret: []byte{2}, DeviceListMetadataVersion: proto.Int32(2)},
	}
	original := proto.Clone(content)
	id, err := cli.ReportChat(context.Background(), ChatReport{
		Chat:     peopleTestLID,
		Messages: []*events.Message{reportTestMessage(peopleTestLID, content)},
	})
	if err != nil || id != "R1" {
		t.Fatalf("report = %q, %v", id, err)
	}
	if !proto.Equal(content, original) {
		t.Fatal("the message of the caller was changed")
	}
	// Nothing but the report: no block, no leave.
	iqs := sent.iqs()
	if len(sent.tags()) != 1 || len(iqs) != 1 {
		t.Fatalf("sent %v", sent.tags())
	}
	requireAttrs(t, *iqs[0], waBinary.Attrs{"id": iqs[0].Attrs["id"], "xmlns": "spam", "type": "set", "to": types.ServerJID})
	list := iqs[0].GetChildByTag("spam_list")
	requireAttrs(t, list, waBinary.Attrs{"jid": peopleTestLID, "spam_flow": "overflow_menu_report"})
	messages := list.GetChildren()
	if len(messages) != 1 || messages[0].Tag != "message" || len(messages[0].GetChildren()) != 1 {
		t.Fatalf("unexpected messages %v", messages)
	}
	requireAttrs(t, messages[0], waBinary.Attrs{"from": peopleTestLID, "id": "MSG1", "t": "1700000000", "type": "text"})
	raw := messages[0].GetChildByTag("raw")
	requireAttrs(t, raw, waBinary.Attrs{"v": "2", "local_message_type": "8"})
	want := &waE2E.Message{
		Conversation:       proto.String("buy now"),
		MessageContextInfo: &waE2E.MessageContextInfo{DeviceListMetadataVersion: proto.Int32(2)},
	}
	if got := reportedContent(t, raw); !proto.Equal(got, want) {
		t.Fatalf("reported %v", got)
	}
}

func TestReportChatGroup(t *testing.T) {
	cli, sent := newPeopleTestClient(t, nil, peopleIQResult())
	poll := &waE2E.Message{PollCreationMessageV3: &waE2E.PollCreationMessage{
		Name: proto.String("?"), PollContentType: waE2E.PollContentType_IMAGE.Enum(),
	}}
	id, err := cli.ReportChat(context.Background(), ChatReport{
		Chat:     reportTestGroup,
		Subject:  "Prizes",
		Messages: []*events.Message{reportTestMessage(reportTestGroup, poll)},
	})
	if err != nil || id != "" {
		t.Fatalf("report = %q, %v", id, err)
	}
	list := sent.iqs()[0].GetChildByTag("spam_list")
	requireAttrs(t, list, waBinary.Attrs{"jid": reportTestGroup, "spam_flow": "overflow_menu_report", "subject": "Prizes"})
	message := list.GetChildByTag("message")
	requireAttrs(t, message, waBinary.Attrs{
		"from": reportTestGroup, "id": "MSG1", "t": "1700000000", "type": "poll",
		"participant": peopleTestLID, "participant_type": "original_sender",
	})
	requireAttrs(t, message.GetChildByTag("raw"), waBinary.Attrs{"v": "2", "local_message_type": "42"})
	requireAttrs(t, message.GetChildByTag("meta"), waBinary.Attrs{"polltype": "creation", "contenttype": "image"})
}

func TestReportChatAcceptsAlternateAddress(t *testing.T) {
	cli, sent := newPeopleTestClient(t, nil, peopleIQResult())
	msg := reportTestMessage(peopleTestPN, &waE2E.Message{Conversation: proto.String("hi")})
	msg.Info.SenderAlt = peopleTestLID
	if _, err := cli.ReportChat(context.Background(), ChatReport{Chat: peopleTestLID, Messages: []*events.Message{msg}}); err != nil {
		t.Fatal(err)
	}
	list := sent.iqs()[0].GetChildByTag("spam_list")
	message := list.GetChildByTag("message")
	if message.Attrs["from"] != peopleTestPN {
		t.Fatalf("from = %v", message.Attrs["from"])
	}
}

func TestReportChatRefusesInvalidReports(t *testing.T) {
	text := &waE2E.Message{Conversation: proto.String("hi")}
	own := reportTestMessage(peopleTestLID, text)
	own.Info.IsFromMe = true
	valid := reportTestMessage(peopleTestLID, text)
	groupMessage := reportTestMessage(reportTestGroup, text)
	groupMessage.Info.SenderAlt = peopleTestLID
	tests := map[string]ChatReport{
		"newsletter":        {Chat: types.JID{User: "1", Server: types.NewsletterServer}},
		"status":            {Chat: types.StatusBroadcastJID},
		"no chat":           {},
		"no group subject":  {Chat: reportTestGroup},
		"too many messages": {Chat: peopleTestLID, Messages: []*events.Message{valid, valid, valid, valid, valid, valid}},
		"nil message":       {Chat: peopleTestLID, Messages: []*events.Message{nil}},
		"empty message":     {Chat: peopleTestLID, Messages: []*events.Message{{}}},
		"own message":       {Chat: peopleTestLID, Messages: []*events.Message{own}},
		"other chat":        {Chat: peopleTestPN2, Messages: []*events.Message{valid}},
		"message in group":  {Chat: peopleTestLID, Messages: []*events.Message{groupMessage}},
		"unsupported type": {Chat: peopleTestLID, Messages: []*events.Message{
			valid, reportTestMessage(peopleTestLID, &waE2E.Message{ReactionMessage: &waE2E.ReactionMessage{}}),
		}},
	}
	for name, report := range tests {
		cli, sent := newPeopleTestClient(t, nil, peopleIQResult())
		if _, err := cli.ReportChat(context.Background(), report); !errors.Is(err, ErrInvalidChatReport) || len(sent.tags()) != 0 {
			t.Errorf("%s: error %v, sent %v", name, err, sent.tags())
		}
	}
}

func TestReportChatReturnsServerError(t *testing.T) {
	cli, _ := newPeopleTestClient(t, nil, func(node *waBinary.Node) *waBinary.Node {
		return peopleIQError(node, "429", "rate-overlimit")
	})
	if _, err := cli.ReportChat(context.Background(), ChatReport{Chat: peopleTestLID}); !errors.Is(err, ErrIQRateOverLimit) {
		t.Fatalf("error = %v", err)
	}
}

func TestGetReportTypes(t *testing.T) {
	tests := []struct {
		msg        *waE2E.Message
		localType  int
		stanzaType string
		mediaType  string
	}{
		{&waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("hi")}}, 8, "text", ""},
		{&waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{MatchedText: proto.String("https://example.com")}}, 8, "media", "url"},
		{&waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{}}, 24, "text", ""},
		{&waE2E.Message{EventMessage: &waE2E.EventMessage{}}, 15, "media", ""},
		{&waE2E.Message{LocationMessage: &waE2E.LocationMessage{}}, 29, "media", "location"},
		{&waE2E.Message{LocationMessage: &waE2E.LocationMessage{IsLive: proto.Bool(true)}}, 29, "media", "livelocation"},
		{&waE2E.Message{ImageMessage: &waE2E.ImageMessage{}}, 23, "media", "image"},
		{&waE2E.Message{VideoMessage: &waE2E.VideoMessage{}}, 61, "media", "video"},
		{&waE2E.Message{VideoMessage: &waE2E.VideoMessage{GifPlayback: proto.Bool(true)}}, 61, "media", "gif"},
		{&waE2E.Message{PtvMessage: &waE2E.VideoMessage{}}, 48, "media", "ptv"},
		{&waE2E.Message{AudioMessage: &waE2E.AudioMessage{}}, 1, "media", "audio"},
		{&waE2E.Message{AudioMessage: &waE2E.AudioMessage{PTT: proto.Bool(true)}}, 47, "media", "ptt"},
		{&waE2E.Message{DocumentMessage: &waE2E.DocumentMessage{}}, 13, "media", "document"},
		{&waE2E.Message{StickerMessage: &waE2E.StickerMessage{}}, 56, "media", "sticker"},
		{&waE2E.Message{StickerPackMessage: &waE2E.StickerPackMessage{}}, 57, "media", "sticker_pack"},
		{&waE2E.Message{ContactMessage: &waE2E.ContactMessage{}}, 60, "media", "vcard"},
		{&waE2E.Message{ListMessage: &waE2E.ListMessage{}}, 27, "media", "list"},
		{&waE2E.Message{ListResponseMessage: &waE2E.ListResponseMessage{}}, 28, "media", "list_response"},
		{&waE2E.Message{ButtonsResponseMessage: &waE2E.ButtonsResponseMessage{}}, 6, "media", "buttons_response"},
	}
	for _, test := range tests {
		localType, stanzaType, mediaType := getReportTypes(test.msg)
		if localType != test.localType || stanzaType != test.stanzaType || mediaType != test.mediaType {
			t.Errorf("%v = %d %q %q", test.msg, localType, stanzaType, mediaType)
		}
	}
	for _, msg := range []*waE2E.Message{{}, {ContactsArrayMessage: &waE2E.ContactsArrayMessage{}}, {ProtocolMessage: &waE2E.ProtocolMessage{}}} {
		if localType, _, _ := getReportTypes(msg); localType != 0 {
			t.Errorf("%v = %d", msg, localType)
		}
	}
}
