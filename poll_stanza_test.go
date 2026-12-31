// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"testing"

	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	waE2E "github.com/polymorfa/hypermeow/proto/waE2E"
)

func TestPollCreationVersionsStanzaAttributes(t *testing.T) {
	poll := &waE2E.PollCreationMessage{
		Name:                   proto.String("Lunch?"),
		Options:                []*waE2E.PollCreationMessage_Option{{OptionName: proto.String("Pizza")}},
		SelectableOptionsCount: proto.Uint32(1),
	}
	// WhatsApp Web types every poll creation version as a poll stanza
	// (WAWebE2EProtoUtils) with <meta polltype="creation"> (WAWebSendMsgMetaNode).
	cases := map[string]*waE2E.Message{
		"v1": {PollCreationMessage: poll},
		"v2": {PollCreationMessageV2: poll},
		"v3": {PollCreationMessageV3: poll},
		"v5": {PollCreationMessageV5: poll},
		"v6": {PollCreationMessageV6: poll},
	}
	for name, msg := range cases {
		t.Run(name, func(t *testing.T) {
			msgType := getTypeFromMessage(msg)
			if msgType != "poll" {
				t.Fatalf("getTypeFromMessage() = %q, want %q", msgType, "poll")
			}
			content := (&Client{}).getMessageContent(waBinary.Node{Tag: "enc"}, msg, waBinary.Attrs{"type": msgType}, false, nodeExtraParams{})
			var pollType any
			for _, node := range content {
				if node.Tag == "meta" {
					pollType = node.Attrs["polltype"]
				}
			}
			if pollType != "creation" {
				t.Fatalf("meta polltype = %v, want %q", pollType, "creation")
			}
		})
	}
}
