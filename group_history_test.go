// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"bytes"
	"compress/zlib"
	"encoding/hex"
	"io"
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/proto/waGroupHistory"
	"github.com/polymorfa/hypermeow/proto/waWeb"
	"github.com/polymorfa/hypermeow/types"
)

func TestGroupHistoryWireFormat(t *testing.T) {
	entry := &waWeb.WebMessageInfo{
		Key:              &waCommon.MessageKey{RemoteJID: new("1@g.us"), ID: new("A")},
		Message:          &waE2E.Message{Conversation: new("hello")},
		MessageTimestamp: new(uint64(42)),
	}
	history := &waGroupHistory.GroupHistory{Messages: []*waWeb.WebMessageInfo{entry}}
	compressed, err := encodeGroupHistory(history)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := zlib.NewReader(bytes.NewReader(compressed))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	plaintext, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	// GroupHistory field 1 wraps one WebMessageInfo with key, message and timestamp.
	const want = "0a180a0b0a063140672e75731a014112070a0568656c6c6f182a"
	if got := hex.EncodeToString(plaintext); got != want {
		t.Errorf("protobuf = %s, want %s", got, want)
	}
	decoded, err := decodeGroupHistory(compressed)
	if err != nil || !proto.Equal(decoded, history) {
		t.Errorf("decodeGroupHistory = %v, %v", decoded, err)
	}
	if _, err = decodeGroupHistory(compressed[:len(compressed)-1]); err == nil {
		t.Error("truncated zlib stream was accepted")
	}
}

func TestBuildGroupHistoryMessages(t *testing.T) {
	upload := UploadResponse{
		DirectPath:    "/bundle",
		MediaKey:      []byte{1},
		FileSHA256:    []byte{2},
		FileEncSHA256: []byte{3},
	}
	receivers := []string{"2@lid"}
	bundleMsg, noticeMsg := buildGroupHistoryMessages(upload, 80, receivers, 2, 42)
	bundle, notice := bundleMsg.GetMessageHistoryBundle(), noticeMsg.GetMessageHistoryNotice()
	if bundle.GetMimetype() != "application/protobuf" || bundle.GetMediaKeyTimestamp() != 80 ||
		bundle.GetDirectPath() != upload.DirectPath || !bytes.Equal(bundle.GetMediaKey(), upload.MediaKey) ||
		!bytes.Equal(bundle.GetFileSHA256(), upload.FileSHA256) || !bytes.Equal(bundle.GetFileEncSHA256(), upload.FileEncSHA256) ||
		bundle.GetContextInfo() != nil || len(bundleMsg.GetMessageContextInfo().GetMessageSecret()) != 32 ||
		GetMediaType(bundle) != MediaGroupHistory || mediaTypeToMMSType[MediaGroupHistory] != "group-history" {
		t.Fatal("incorrect group history media metadata")
	}
	receivers[0] = "different@lid"
	for _, metadata := range []*waE2E.MessageHistoryMetadata{bundle.GetMessageHistoryMetadata(), notice.GetMessageHistoryMetadata()} {
		if metadata.GetMessageCount() != 2 || metadata.GetOldestMessageTimestampInWindow() != 42 ||
			!slices.Equal(metadata.GetHistoryReceivers(), []string{"2@lid"}) || len(metadata.GetNonHistoryReceivers()) != 0 {
			t.Fatalf("incorrect history metadata: %v", metadata)
		}
	}
	if bundle.GetMessageHistoryMetadata().GetOldestMessageTimestampInBundle() != 42 ||
		notice.GetMessageHistoryMetadata().OldestMessageTimestampInBundle != nil {
		t.Fatal("bundle and notice encode different oldest timestamp fields")
	}
	if getTypeFromMessage(bundleMsg) != "media" || getMediaTypeFromMessage(bundleMsg) != "group_history" ||
		getTypeFromMessage(noticeMsg) != "text" || getMediaTypeFromMessage(noticeMsg) != "" {
		t.Fatal("incorrect stanza types")
	}
	node := (&Client{}).getMessageContent(waBinary.Node{Tag: "participants"}, noticeMsg, waBinary.Attrs{"type": "text"}, false, nodeExtraParams{})
	if len(node) != 2 || node[1].Tag != "meta" || node[1].Attrs["appdata"] != "group_history" {
		t.Fatalf("incorrect notice stanza metadata: %v", node)
	}
}

func TestGroupHistoryFanout(t *testing.T) {
	sender := types.NewJID("1", types.HiddenUserServer)
	recipient := types.NewJID("2", types.HiddenUserServer)
	recipientPN := types.NewJID("4", types.DefaultUserServer)
	bystander := types.NewJID("3", types.HiddenUserServer)
	info := &types.GroupInfo{Participants: []types.GroupParticipant{
		{JID: sender, IsAdmin: true}, {JID: recipient, PhoneNumber: recipientPN}, {JID: bystander},
	}}
	metadataReceivers, err := groupHistoryRecipients(info, types.EmptyJID, sender, []types.JID{recipientPN, recipient})
	if err != nil || !slices.Equal(metadataReceivers, []string{recipient.String()}) {
		t.Fatalf("history receivers = %v, %v", metadataReceivers, err)
	}
	members := []types.JID{sender, recipient, bystander}
	fanout, err := groupHistoryFanout(metadataReceivers, members, sender)
	if err != nil || !slices.Equal(fanout, []types.JID{recipient, sender}) {
		t.Fatalf("fanout = %v, %v", fanout, err)
	}
	for _, invalid := range [][]string{nil, {sender.String()}, {recipient.String(), "missing@lid"}, {recipientPN.String()}} {
		if _, err = groupHistoryFanout(invalid, members, sender); err == nil {
			t.Errorf("accepted invalid fanout %v", invalid)
		}
	}
	info.Participants[0].IsAdmin = false
	if _, err = groupHistoryRecipients(info, types.EmptyJID, sender, []types.JID{recipient}); err == nil {
		t.Error("accepted sender without permission")
	}
	info.MemberShareGroupHistoryMode = types.GroupMemberShareGroupHistoryModeAllMember
	if _, err = groupHistoryRecipients(info, types.EmptyJID, sender, []types.JID{recipient}); err != nil {
		t.Fatal(err)
	}
}

func TestPrepareGroupHistoryRejectsWrongGroupAndOldMessages(t *testing.T) {
	now := time.Unix(3000000, 0)
	group := types.NewJID("1", types.GroupServer)
	message := &waWeb.WebMessageInfo{
		Key:              &waCommon.MessageKey{RemoteJID: new("2@g.us"), ID: new("A")},
		Message:          &waE2E.Message{Conversation: new("hello")},
		MessageTimestamp: new(uint64(now.Unix() - 1)),
	}
	if _, _, err := prepareGroupHistory(group, []*waWeb.WebMessageInfo{message}, now); err == nil {
		t.Fatal("accepted a message from a different group")
	}
	message.Key.RemoteJID = new(group.String())
	if _, oldest, err := prepareGroupHistory(group, []*waWeb.WebMessageInfo{message}, now); err != nil || oldest != now.Unix()-1 {
		t.Fatalf("prepareGroupHistory timestamp = %d, %v", oldest, err)
	}
	message.MessageTimestamp = new(uint64(1))
	if _, _, err := prepareGroupHistory(group, []*waWeb.WebMessageInfo{message}, now); err == nil {
		t.Fatal("accepted an old message")
	}
}

func TestGroupHistoryMediaKeys(t *testing.T) {
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i)
	}
	iv, encKey, macKey, refKey := getMediaKeys(key, MediaGroupHistory)
	expanded := slices.Concat(iv, encKey, macKey, refKey)
	const want = "a1a11bcadd6e04232de1b1f303f28f1f36298c906389b22e234902614eea48df3e04b3f833fb0610e90d486807cc1e932f899fdbdc8e23b44d47b55708c36207352bf5fa8fcae5502a0aeaeb80ac5e3eefa636edf15a19a88b3af91ddb1e488eef0819c194d8307b56060c9eef1f46dd"
	if got := hex.EncodeToString(expanded); got != want {
		t.Errorf("expanded group history media key = %s, want %s", got, want)
	}
}

func TestGroupHistoryDeviceSentMessage(t *testing.T) {
	group := types.NewJID("1", types.GroupServer)
	bundle, _ := buildGroupHistoryMessages(UploadResponse{}, 80, []string{"2@lid"}, 2, 42)
	recipientPlaintext, ownPlaintext, err := marshalMessageWithDSM(group, bundle, true)
	if err != nil {
		t.Fatal(err)
	}
	recipient, own := &waE2E.Message{}, &waE2E.Message{}
	if err = proto.Unmarshal(recipientPlaintext, recipient); err != nil || !proto.Equal(recipient, bundle) {
		t.Fatalf("recipient payload is not the bundle: %v", err)
	}
	if err = proto.Unmarshal(ownPlaintext, own); err != nil ||
		own.GetDeviceSentMessage().GetDestinationJID() != group.String() ||
		!proto.Equal(own.GetDeviceSentMessage().GetMessage(), bundle) {
		t.Fatalf("companion payload lacks a device-sent wrapper for the bundle: %v", err)
	}
}
