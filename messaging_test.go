// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	waE2E "github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/proto/waWa6"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func TestIQErrorIsDistinguishesSensitiveAttributes(t *testing.T) {
	first := &IQError{ErrorNode: &waBinary.Node{Tag: "error", Attrs: waBinary.Attrs{"token": "first"}}}
	second := &IQError{ErrorNode: &waBinary.Node{Tag: "error", Attrs: waBinary.Attrs{"token": "second"}}}
	if errors.Is(first, second) {
		t.Fatal("errors with distinct sensitive attributes compare equal")
	}
}

func TestIQErrorIsNormalizesEquivalentAttributes(t *testing.T) {
	decoded := &IQError{ErrorNode: &waBinary.Node{Tag: "error"}}
	handBuilt := &IQError{ErrorNode: &waBinary.Node{
		Tag:   "error",
		Attrs: waBinary.Attrs{"ignored-empty": "", "ignored-nil": nil},
		Content: []waBinary.Node{{
			Tag:   "detail",
			Attrs: waBinary.Attrs{},
		}},
	}}
	decoded.ErrorNode.Content = []waBinary.Node{{Tag: "detail"}}
	if !errors.Is(decoded, handBuilt) || !errors.Is(handBuilt, decoded) {
		t.Fatal("semantically equivalent IQ error nodes did not compare equal")
	}
}

func TestIQErrorIsNormalizesEmptyChildLists(t *testing.T) {
	decoded := &IQError{ErrorNode: &waBinary.Node{Tag: "error"}}
	handBuilt := &IQError{ErrorNode: &waBinary.Node{Tag: "error", Content: []waBinary.Node{}}}
	if !errors.Is(decoded, handBuilt) || !errors.Is(handBuilt, decoded) {
		t.Fatal("empty and nil IQ error child lists did not compare equal")
	}
}

func TestIQErrorIsNormalizesEncodedAttributeScalars(t *testing.T) {
	for _, test := range []struct {
		name    string
		value   any
		encoded string
	}{
		{name: "int", value: int(-30), encoded: "-30"},
		{name: "int32", value: int32(-31), encoded: "-31"},
		{name: "int64", value: int64(-32), encoded: "-32"},
		{name: "uint", value: uint(30), encoded: "30"},
		{name: "uint32", value: uint32(31), encoded: "31"},
		{name: "uint64", value: uint64(32), encoded: "32"},
		{name: "bool", value: false, encoded: "false"},
		{name: "bytes", value: []byte("opaque"), encoded: "opaque"},
	} {
		t.Run(test.name, func(t *testing.T) {
			decoded := &IQError{ErrorNode: &waBinary.Node{Tag: "error", Attrs: waBinary.Attrs{"value": test.encoded}}}
			handBuilt := &IQError{ErrorNode: &waBinary.Node{Tag: "error", Attrs: waBinary.Attrs{"value": test.value}}}
			if !errors.Is(decoded, handBuilt) || !errors.Is(handBuilt, decoded) {
				t.Fatal("wire-equivalent IQ error attributes did not compare equal")
			}
		})
	}
}

func TestIQErrorIsNormalizesEncodedContentScalars(t *testing.T) {
	for _, test := range []struct {
		name    string
		value   any
		encoded string
	}{
		{name: "string", value: "details", encoded: "details"},
		{name: "int", value: int(-30), encoded: "-30"},
		{name: "int32", value: int32(-31), encoded: "-31"},
		{name: "int64", value: int64(-32), encoded: "-32"},
		{name: "uint", value: uint(30), encoded: "30"},
		{name: "uint32", value: uint32(31), encoded: "31"},
		{name: "uint64", value: uint64(32), encoded: "32"},
		{name: "bool", value: false, encoded: "false"},
		{name: "bytes", value: []byte("opaque"), encoded: "opaque"},
	} {
		t.Run(test.name, func(t *testing.T) {
			decoded := &IQError{ErrorNode: &waBinary.Node{Tag: "error", Content: []byte(test.encoded)}}
			handBuilt := &IQError{ErrorNode: &waBinary.Node{Tag: "error", Content: test.value}}
			if !errors.Is(decoded, handBuilt) || !errors.Is(handBuilt, decoded) {
				t.Fatal("wire-equivalent IQ error content did not compare equal")
			}
		})
	}
}

func TestBuildDeleteNewsletterVariablesRejectsNonNewsletterJID(t *testing.T) {
	tests := []types.JID{
		types.EmptyJID,
		types.NewJID("15551234567", types.DefaultUserServer),
		types.NewJID("120363000000000000", types.GroupServer),
		types.NewJID("not-numeric", types.NewsletterServer),
		types.NewJID(strings.Repeat("1", 257), types.NewsletterServer),
	}
	for _, jid := range tests {
		if _, err := buildDeleteNewsletterVariables(jid); err == nil {
			t.Errorf("expected %q to be rejected", jid)
		}
	}
}

func TestBuildDeleteNewsletterVariablesUsesCanonicalJID(t *testing.T) {
	jid := types.NewJID("120363000000000001", types.NewsletterServer)
	got, err := buildDeleteNewsletterVariables(jid)
	if err != nil {
		t.Fatal(err)
	}
	if got.NewsletterID != "120363000000000001@newsletter" {
		t.Fatalf("newsletter_id = %q", got.NewsletterID)
	}
}

func TestDecodeDeleteNewsletterResponseRequiresMatchingDeletedState(t *testing.T) {
	want := types.NewJID("120363000000000001", types.NewsletterServer)
	tests := []struct {
		name string
		raw  string
	}{
		{"missing discriminator", `{"unexpected":{}}`},
		{"null result", `{"xwa2_newsletter_delete_v2":null}`},
		{"wrong id", `{"xwa2_newsletter_delete_v2":{"id":"120363000000000002@newsletter","state":{"type":"DELETED"}}}`},
		{"active state", `{"xwa2_newsletter_delete_v2":{"id":"120363000000000001@newsletter","state":{"type":"ACTIVE"}}}`},
		{"missing state", `{"xwa2_newsletter_delete_v2":{"id":"120363000000000001@newsletter"}}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := decodeDeleteNewsletterResponse(json.RawMessage(tc.raw), want); err == nil {
				t.Fatal("expected response validation error")
			}
		})
	}
}

func TestDecodeDeleteNewsletterResponseAcceptsMatchingDeletedState(t *testing.T) {
	want := types.NewJID("120363000000000001", types.NewsletterServer)
	raw := json.RawMessage(`{"xwa2_newsletter_delete_v2":{"id":"120363000000000001@newsletter","state":{"type":"DELETED"}}}`)
	if err := decodeDeleteNewsletterResponse(raw, want); err != nil {
		t.Fatal(err)
	}
}

func TestDeleteNewsletterQueryIsRejectedForDesktopPayloads(t *testing.T) {
	originalPayload := store.BaseClientPayload
	store.BaseClientPayload = &waWa6.ClientPayload{
		UserAgent: &waWa6.ClientPayload_UserAgent{},
	}
	t.Cleanup(func() {
		store.BaseClientPayload = originalPayload
	})

	jid := types.NewJID("15551234567", types.DefaultUserServer)
	client := &Client{Store: &store.Device{ID: &jid}}
	if got := convertQueryID(client, "30062808666639665"); got != "" {
		t.Fatalf("desktop query ID = %q, want unsupported", got)
	}
}

func TestMarkReadRejectsMultipleReceiptTypes(t *testing.T) {
	client := &Client{}
	err := client.MarkRead(
		context.Background(),
		[]types.MessageID{"message"},
		time.Now(),
		types.NewJID("123", types.DefaultUserServer),
		types.EmptyJID,
		types.ReceiptTypePlayed,
		types.ReceiptTypeRead,
	)
	if err == nil || !strings.Contains(err.Error(), "too many receipt types") {
		t.Fatalf("MarkRead error = %v", err)
	}
}

func TestRecentMessageCacheStoresSerializedMessage(t *testing.T) {
	cli := &Client{}
	to := types.NewJID("123", types.DefaultUserServer)
	message := &waE2E.Message{Conversation: proto.String("original")}
	if err := cli.addRecentMessage(context.Background(), to, "message", message, nil); err != nil {
		t.Fatalf("failed to cache message: %v", err)
	}
	message.Conversation = proto.String("mutated")

	cached := cli.getRecentMessage(to, "message")
	if cached.wa.GetConversation() != "original" {
		t.Fatalf("cached message changed to %q", cached.wa.GetConversation())
	}
	if len(cli.recentMessagesMap[recentMessageKey{To: to, ID: "message"}].payload) == 0 {
		t.Fatal("serialized payload is empty")
	}
}

func TestRecentMessageCacheGrowsOnDemand(t *testing.T) {
	cli := &Client{}
	to := types.NewJID("123", types.DefaultUserServer)
	message := &waE2E.Message{Conversation: proto.String("first")}
	if err := cli.addRecentMessage(context.Background(), to, "message", message, nil); err != nil {
		t.Fatalf("failed to cache message: %v", err)
	}
	if len(cli.recentMessagesList) != 1 {
		t.Fatalf("recent message ring length = %d, want 1", len(cli.recentMessagesList))
	}
}

func TestRecentMessageCacheDoesNotDuplicateKeys(t *testing.T) {
	cli := &Client{}
	to := types.NewJID("123", types.DefaultUserServer)
	for _, text := range []string{"first", "updated"} {
		message := &waE2E.Message{Conversation: proto.String(text)}
		if err := cli.addRecentMessage(context.Background(), to, "message", message, nil); err != nil {
			t.Fatalf("failed to cache message: %v", err)
		}
	}
	if len(cli.recentMessagesList) != 1 {
		t.Fatalf("recent message ring length = %d, want 1", len(cli.recentMessagesList))
	}
	if got := cli.getRecentMessage(to, "message").wa.GetConversation(); got != "updated" {
		t.Fatalf("cached message = %q, want updated", got)
	}
}

func TestRecentMessageCacheEvictsOldest(t *testing.T) {
	cli := &Client{}
	to := types.NewJID("123", types.DefaultUserServer)
	for i := 0; i <= recentMessagesSize; i++ {
		id := fmt.Sprintf("message-%d", i)
		message := &waE2E.Message{Conversation: proto.String(id)}
		if err := cli.addRecentMessage(context.Background(), to, id, message, nil); err != nil {
			t.Fatalf("failed to cache message: %v", err)
		}
	}

	if !cli.getRecentMessage(to, "message-0").IsEmpty() {
		t.Fatal("oldest message was retained")
	}
	if cli.getRecentMessage(to, "message-1").IsEmpty() {
		t.Fatal("second-oldest message was evicted")
	}
	if cli.getRecentMessage(to, fmt.Sprintf("message-%d", recentMessagesSize)).IsEmpty() {
		t.Fatal("newest message was not cached")
	}
}

func TestRecentMessageBufferSizeCustomAndDisabled(t *testing.T) {
	to := types.NewJID("123", types.DefaultUserServer)

	t.Run("custom size", func(t *testing.T) {
		cli := &Client{RecentMessageBufferSize: 3}
		for i := range 5 {
			id := fmt.Sprintf("msg-%d", i)
			if err := cli.addRecentMessage(context.Background(), to, id, &waE2E.Message{Conversation: proto.String(id)}, nil); err != nil {
				t.Fatalf("failed to cache %s: %v", id, err)
			}
		}
		if len(cli.recentMessagesMap) != 3 || len(cli.recentMessagesList) != 3 {
			t.Fatalf("cache size = %d/%d, want 3/3", len(cli.recentMessagesMap), len(cli.recentMessagesList))
		}
		for _, evicted := range []string{"msg-0", "msg-1"} {
			if !cli.getRecentMessage(to, evicted).IsEmpty() {
				t.Fatalf("%s was not evicted", evicted)
			}
		}
		for _, kept := range []string{"msg-2", "msg-3", "msg-4"} {
			if got := cli.getRecentMessage(to, kept).wa.GetConversation(); got != kept {
				t.Fatalf("cached %s = %q, want %q", kept, got, kept)
			}
		}
	})

	t.Run("size one", func(t *testing.T) {
		cli := &Client{RecentMessageBufferSize: 1}
		for i := range 3 {
			id := fmt.Sprintf("msg-%d", i)
			if err := cli.addRecentMessage(context.Background(), to, id, &waE2E.Message{Conversation: proto.String(id)}, nil); err != nil {
				t.Fatalf("failed to cache %s: %v", id, err)
			}
		}
		if !cli.getRecentMessage(to, "msg-0").IsEmpty() || !cli.getRecentMessage(to, "msg-1").IsEmpty() {
			t.Fatal("older messages were not evicted for buffer size 1")
		}
		if got := cli.getRecentMessage(to, "msg-2").wa.GetConversation(); got != "msg-2" {
			t.Fatalf("cached msg-2 = %q, want msg-2", got)
		}
	})

	t.Run("negative disables memory cache", func(t *testing.T) {
		calledCallback := false
		cli := &Client{
			Log:                     waLog.Noop,
			RecentMessageBufferSize: -1,
			Store:                   &store.Device{LIDs: &lidStub{}},
			GetMessageForRetry: func(requester, chat types.JID, id types.MessageID) *waE2E.Message {
				calledCallback = true
				return &waE2E.Message{Conversation: proto.String("from-callback")}
			},
		}
		if err := cli.addRecentMessage(context.Background(), to, "msg-0", &waE2E.Message{Conversation: proto.String("hello")}, nil); err != nil {
			t.Fatalf("addRecentMessage failed: %v", err)
		}
		if cli.recentMessagesMap != nil || len(cli.recentMessagesList) != 0 {
			t.Fatalf("memory cache populated when disabled: map=%d list=%d", len(cli.recentMessagesMap), len(cli.recentMessagesList))
		}
		if !cli.getRecentMessage(to, "msg-0").IsEmpty() {
			t.Fatal("getRecentMessage returned entry when memory cache is disabled")
		}
		got, err := cli.getMessageForRetry(context.Background(), &events.Receipt{MessageSource: types.MessageSource{Chat: to, Sender: to}}, "msg-0")
		if err != nil {
			t.Fatalf("getMessageForRetry failed: %v", err)
		}
		if !calledCallback || got == nil || got.wa.GetConversation() != "from-callback" {
			t.Fatalf("getMessageForRetry = %v (called=%v), want callback message", got, calledCallback)
		}
	})

	t.Run("negative still writes to retry store", func(t *testing.T) {
		var savedFormat string
		var savedPayload []byte
		evBuf := &outgoingEventBufferStub{
			add: func(_ context.Context, _ types.JID, _ types.MessageID, format string, plaintext []byte) error {
				savedFormat = format
				savedPayload = append([]byte(nil), plaintext...)
				return nil
			},
			get: func(_ context.Context, _, _ types.JID, _ types.MessageID) (string, []byte, error) {
				return savedFormat, savedPayload, nil
			},
		}
		cli := &Client{
			Log:                     waLog.Noop,
			RecentMessageBufferSize: -1,
			UseRetryMessageStore:    true,
			lastRetryStoreClear:     time.Now(),
			Store:                   &store.Device{LIDs: &lidStub{}, EventBuffer: evBuf},
		}
		if err := cli.addRecentMessage(context.Background(), to, "msg-db", &waE2E.Message{Conversation: proto.String("from-store")}, nil); err != nil {
			t.Fatalf("addRecentMessage failed: %v", err)
		}
		if cli.recentMessagesMap != nil || len(cli.recentMessagesList) != 0 {
			t.Fatalf("memory cache populated when disabled: map=%d list=%d", len(cli.recentMessagesMap), len(cli.recentMessagesList))
		}
		got, err := cli.getMessageForRetry(context.Background(), &events.Receipt{MessageSource: types.MessageSource{Chat: to, Sender: to}}, "msg-db")
		if err != nil {
			t.Fatalf("getMessageForRetry failed: %v", err)
		}
		if got == nil || got.wa.GetConversation() != "from-store" {
			t.Fatalf("getMessageForRetry = %v, want from-store", got)
		}
	})

	t.Run("dynamic shrink and grow preserve FIFO order", func(t *testing.T) {
		cli := &Client{RecentMessageBufferSize: 5}
		for i := range 7 {
			id := fmt.Sprintf("msg-%d", i)
			if err := cli.addRecentMessage(context.Background(), to, id, &waE2E.Message{Conversation: proto.String(id)}, nil); err != nil {
				t.Fatal(err)
			}
		}
		// Ring holds msg-2..msg-6 with ptr=2. Shrink to 3 and add msg-7: keep msg-5, msg-6, msg-7.
		cli.RecentMessageBufferSize = 3
		if err := cli.addRecentMessage(context.Background(), to, "msg-7", &waE2E.Message{Conversation: proto.String("msg-7")}, nil); err != nil {
			t.Fatal(err)
		}
		for _, evicted := range []string{"msg-2", "msg-3", "msg-4"} {
			if !cli.getRecentMessage(to, evicted).IsEmpty() {
				t.Fatalf("%s survived shrink", evicted)
			}
		}
		for _, kept := range []string{"msg-5", "msg-6", "msg-7"} {
			if cli.getRecentMessage(to, kept).IsEmpty() {
				t.Fatalf("%s missing after shrink", kept)
			}
		}
		// Grow to 5 and add msg-8, msg-9, msg-10: msg-5 evicted first.
		cli.RecentMessageBufferSize = 5
		for _, id := range []string{"msg-8", "msg-9", "msg-10"} {
			if err := cli.addRecentMessage(context.Background(), to, id, &waE2E.Message{Conversation: proto.String(id)}, nil); err != nil {
				t.Fatal(err)
			}
		}
		if !cli.getRecentMessage(to, "msg-5").IsEmpty() {
			t.Fatal("msg-5 was not evicted first after grow")
		}
		for _, kept := range []string{"msg-6", "msg-7", "msg-8", "msg-9", "msg-10"} {
			if cli.getRecentMessage(to, kept).IsEmpty() {
				t.Fatalf("%s missing after grow", kept)
			}
		}
		// Disable dynamically clears existing in-memory entries.
		cli.RecentMessageBufferSize = -1
		if err := cli.addRecentMessage(context.Background(), to, "msg-11", &waE2E.Message{Conversation: proto.String("msg-11")}, nil); err != nil {
			t.Fatal(err)
		}
		if len(cli.recentMessagesMap) != 0 || len(cli.recentMessagesList) != 0 {
			t.Fatalf("cache not cleared after disabling: map=%d list=%d", len(cli.recentMessagesMap), len(cli.recentMessagesList))
		}
	})
}

type outgoingEventBufferStub struct {
	store.NoopStore
	add func(ctx context.Context, chatJID types.JID, id types.MessageID, format string, plaintext []byte) error
	get func(ctx context.Context, chatJID, altChatJID types.JID, id types.MessageID) (string, []byte, error)
}

func (s *outgoingEventBufferStub) AddOutgoingEvent(ctx context.Context, chatJID types.JID, id types.MessageID, format string, plaintext []byte) error {
	return s.add(ctx, chatJID, id, format, plaintext)
}

func (s *outgoingEventBufferStub) GetOutgoingEvent(ctx context.Context, chatJID, altChatJID types.JID, id types.MessageID) (string, []byte, error) {
	return s.get(ctx, chatJID, altChatJID, id)
}

// TestResponsesDoNotRequestBusinessMetadata keeps <biz> off reply stanzas. WhatsApp Web
// derives its biz node only from interactiveMessage and buttonsMessage
// (WAWebE2EProtoUtils.getBizNativeFlowName), never from a response.
func TestResponsesDoNotRequestBusinessMetadata(t *testing.T) {
	tests := []struct {
		name string
		msg  *waE2E.Message
	}{
		{name: "buttons response", msg: &waE2E.Message{ButtonsResponseMessage: &waE2E.ButtonsResponseMessage{}}},
		{name: "list response", msg: &waE2E.Message{ListResponseMessage: &waE2E.ListResponseMessage{}}},
		{name: "interactive response", msg: &waE2E.Message{InteractiveResponseMessage: &waE2E.InteractiveResponseMessage{}}},
		{name: "native flow response", msg: &waE2E.Message{InteractiveResponseMessage: &waE2E.InteractiveResponseMessage{
			InteractiveResponseMessage: &waE2E.InteractiveResponseMessage_NativeFlowResponseMessage_{NativeFlowResponseMessage: &waE2E.InteractiveResponseMessage_NativeFlowResponseMessage{
				Name: proto.String("quick_reply"), ParamsJSON: proto.String(`{"id":"stable"}`), Version: proto.Int32(3),
			}},
		}}},
		{name: "ephemeral interactive response", msg: &waE2E.Message{EphemeralMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{
			InteractiveResponseMessage: &waE2E.InteractiveResponseMessage{},
		}}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := getButtonTypeFromMessage(tc.msg); got != "" {
				t.Fatalf("response requested unexpected business metadata type %q", got)
			}
		})
	}
}

// TestNativeFlowsRequestMixedBusinessMetadata checks that every native flow,
// wrapped or not, gets <native_flow name="mixed">. WhatsApp Web accepts "mixed"
// for any button set (WAWebE2EProtoUtils.isValidNativeFlowName).
func TestNativeFlowsRequestMixedBusinessMetadata(t *testing.T) {
	flow := func(names ...string) *waE2E.Message {
		buttons := make([]*waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton, len(names))
		for i, name := range names {
			buttons[i] = &waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{Name: proto.String(name)}
		}
		return &waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{
			InteractiveMessage: &waE2E.InteractiveMessage_NativeFlowMessage_{NativeFlowMessage: &waE2E.InteractiveMessage_NativeFlowMessage{Buttons: buttons}},
		}}
	}
	inner := flow("galaxy_message")
	messages := map[string]*waE2E.Message{
		"quick replies":          flow("quick_reply", "quick_reply"),
		"url and call":           flow("cta_url", "cta_call"),
		"review and pay":         flow("review_and_pay"),
		"address":                flow("address_message"),
		"view once":              {ViewOnceMessage: &waE2E.FutureProofMessage{Message: inner}},
		"view once v2":           {ViewOnceMessageV2: &waE2E.FutureProofMessage{Message: inner}},
		"view once v2 extension": {ViewOnceMessageV2Extension: &waE2E.FutureProofMessage{Message: inner}},
		"ephemeral":              {EphemeralMessage: &waE2E.FutureProofMessage{Message: inner}},
	}
	for name, msg := range messages {
		t.Run(name, func(t *testing.T) {
			if got := getButtonTypeFromMessage(msg); got != "native_flow" {
				t.Fatalf("button type = %q", got)
			}
			biz := buildNativeFlowBizNode(1_700_000_000)
			if biz.Tag != "biz" || biz.Attrs["actual_actors"] != "2" || biz.Attrs["host_storage"] != "2" || biz.Attrs["privacy_mode_ts"] != "1700000000" {
				t.Fatalf("unexpected biz attrs: %#v", biz)
			}
			children, ok := biz.Content.([]waBinary.Node)
			if !ok || len(children) != 2 || children[0].Tag != "interactive" {
				t.Fatalf("unexpected biz children: %#v", biz.Content)
			}
			flowChildren := children[0].Content.([]waBinary.Node)
			if flowChildren[0].Tag != "native_flow" || flowChildren[0].Attrs["name"] != "mixed" || flowChildren[0].Attrs["v"] != "9" {
				t.Fatalf("unexpected native-flow metadata: %#v", flowChildren[0])
			}
		})
	}
}

// TestSendMessageRefusesButtonsMessage checks that a buttonsMessage, wrapped or
// not, is refused before anything is sent.
func TestSendMessageRefusesButtonsMessage(t *testing.T) {
	buttons := &waE2E.Message{ButtonsMessage: &waE2E.ButtonsMessage{
		ContentText: proto.String("Choose"),
		Buttons: []*waE2E.ButtonsMessage_Button{{
			ButtonID:   proto.String("yes"),
			ButtonText: &waE2E.ButtonsMessage_Button_ButtonText{DisplayText: proto.String("Yes")},
			Type:       waE2E.ButtonsMessage_Button_RESPONSE.Enum(),
		}},
	}}
	messages := map[string]*waE2E.Message{
		"plain":     buttons,
		"ephemeral": {EphemeralMessage: &waE2E.FutureProofMessage{Message: buttons}},
		"view once": {ViewOnceMessageV2: &waE2E.FutureProofMessage{Message: buttons}},
	}
	cli := &Client{}
	for name, msg := range messages {
		t.Run(name, func(t *testing.T) {
			_, err := cli.SendMessage(context.Background(), types.NewJID("1234567890", types.DefaultUserServer), msg)
			if !errors.Is(err, ErrButtonsMessageUnsupported) {
				t.Fatalf("err = %v", err)
			}
		})
	}
}

func TestListBusinessMetadataUnwrapsViewOnceV2Extension(t *testing.T) {
	msg := &waE2E.Message{ViewOnceMessageV2Extension: &waE2E.FutureProofMessage{Message: &waE2E.Message{
		ListMessage: &waE2E.ListMessage{ListType: waE2E.ListMessage_SINGLE_SELECT.Enum()},
	}}}
	attrs := getButtonAttributes(msg)
	if attrs["v"] != "2" || attrs["type"] != "single_select" {
		t.Fatalf("unexpected list metadata: %#v", attrs)
	}
}

func TestSetParticipantHashMismatch(t *testing.T) {
	tests := []struct {
		name string
		sent string
		ack  string
		want bool
	}{
		{name: "matching", sent: "same", ack: "same"},
		{name: "missing acknowledgement hash", sent: "sent"},
		{name: "mismatch", sent: "old", ack: "new", want: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp := SendResponse{}
			if got := setParticipantHashMismatch(&resp, tc.sent, tc.ack); got != tc.want {
				t.Fatalf("mismatch = %t, want %t", got, tc.want)
			}
			if resp.PHashMismatch != tc.want {
				t.Fatalf("response mismatch = %t, want %t", resp.PHashMismatch, tc.want)
			}
		})
	}
}

type failingReadSeeker struct{}

func (failingReadSeeker) Read([]byte) (int, error) {
	return 0, errors.New("fixture read failure")
}

func (failingReadSeeker) Seek(int64, int) (int64, error) {
	return 0, nil
}

func TestUploadNewsletterReaderReturnsHashingError(t *testing.T) {
	client := &Client{}
	_, err := client.UploadNewsletterReader(context.Background(), failingReadSeeker{}, MediaImage)
	if err == nil || !strings.Contains(err.Error(), "failed to hash newsletter upload") {
		t.Fatalf("UploadNewsletterReader error = %v", err)
	}
}

var _ io.ReadSeeker = failingReadSeeker{}

func TestAssociatedChildMessageStanzaAttributes(t *testing.T) {
	wrap := func(child *waE2E.Message) *waE2E.Message {
		return &waE2E.Message{
			AssociatedChildMessage: &waE2E.FutureProofMessage{Message: child},
			MessageContextInfo: &waE2E.MessageContextInfo{
				MessageAssociation: &waE2E.MessageAssociation{
					AssociationType: waE2E.MessageAssociation_HD_IMAGE_DUAL_UPLOAD.Enum(),
				},
			},
		}
	}
	cases := []struct {
		name      string
		msg       *waE2E.Message
		wantType  string
		wantMedia string
	}{
		{"hd image child", wrap(&waE2E.Message{ImageMessage: &waE2E.ImageMessage{}}), "media", "image"},
		{"hd video child", wrap(&waE2E.Message{VideoMessage: &waE2E.VideoMessage{}}), "media", "video"},
		{"gif child", wrap(&waE2E.Message{VideoMessage: &waE2E.VideoMessage{GifPlayback: proto.Bool(true)}}), "media", "gif"},
		{"text child", wrap(&waE2E.Message{Conversation: proto.String("hi")}), "text", ""},
		{"empty wrapper", wrap(nil), "text", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := getTypeFromMessage(tc.msg); got != tc.wantType {
				t.Errorf("getTypeFromMessage() = %q, want %q", got, tc.wantType)
			}
			if got := getMediaTypeFromMessage(tc.msg); got != tc.wantMedia {
				t.Errorf("getMediaTypeFromMessage() = %q, want %q", got, tc.wantMedia)
			}
		})
	}
}

func TestExtendedTextMessageLinkPreviewAttributes(t *testing.T) {
	cases := []struct {
		name      string
		msg       *waE2E.Message
		wantType  string
		wantMedia string
	}{
		{
			name: "matchedText without title",
			msg: &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
				Text:        proto.String("https://example.com"),
				MatchedText: proto.String("https://example.com"),
			}},
			wantType:  "media",
			wantMedia: "url",
		},
		{
			name: "matchedText with title",
			msg: &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
				Text:        proto.String("https://example.com"),
				MatchedText: proto.String("https://example.com"),
				Title:       proto.String("Example"),
			}},
			wantType:  "media",
			wantMedia: "url",
		},
		{
			name: "title without matchedText",
			msg: &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
				Text:  proto.String("hello"),
				Title: proto.String("Title only"),
			}},
			wantType:  "text",
			wantMedia: "",
		},
		{
			name: "whitespace matchedText with title",
			msg: &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
				Text:        proto.String("hello"),
				MatchedText: proto.String(" \t\n "),
				Title:       proto.String("Title only"),
			}},
			wantType:  "text",
			wantMedia: "",
		},
		{
			name: "empty matchedText",
			msg: &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
				Text:        proto.String("hello"),
				MatchedText: proto.String(""),
			}},
			wantType:  "text",
			wantMedia: "",
		},
		{
			name: "plain extended text",
			msg: &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
				Text: proto.String("hello"),
			}},
			wantType:  "text",
			wantMedia: "",
		},
		{
			name: "ephemeral wrapped matchedText without title",
			msg: &waE2E.Message{EphemeralMessage: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
					Text:        proto.String("https://example.com"),
					MatchedText: proto.String("https://example.com"),
				}},
			}},
			wantType:  "media",
			wantMedia: "url",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := getTypeFromMessage(tc.msg); got != tc.wantType {
				t.Errorf("getTypeFromMessage() = %q, want %q", got, tc.wantType)
			}
			if got := getMediaTypeFromMessage(tc.msg); got != tc.wantMedia {
				t.Errorf("getMediaTypeFromMessage() = %q, want %q", got, tc.wantMedia)
			}
		})
	}
}

func TestUnwrapRawAssociatedChildMessage(t *testing.T) {
	assoc := &waE2E.MessageAssociation{
		AssociationType: waE2E.MessageAssociation_HD_IMAGE_DUAL_UPLOAD.Enum(),
		ParentMessageKey: &waCommon.MessageKey{
			RemoteJID: proto.String("123@s.whatsapp.net"),
			FromMe:    proto.Bool(false),
			ID:        proto.String("PARENT"),
		},
	}
	image := &waE2E.ImageMessage{Caption: proto.String("hd")}
	raw := &waE2E.Message{
		AssociatedChildMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{ImageMessage: image}},
		MessageContextInfo:     &waE2E.MessageContextInfo{MessageAssociation: assoc},
	}
	evt := (&events.Message{RawMessage: raw}).UnwrapRaw()
	if !evt.IsAssociatedChild {
		t.Fatal("IsAssociatedChild = false, want true")
	}
	if !proto.Equal(evt.Message.GetImageMessage(), image) {
		t.Fatalf("unwrapped message = %v, want the child image", evt.Message)
	}
	if got := evt.Message.GetMessageContextInfo().GetMessageAssociation(); !proto.Equal(got, assoc) {
		t.Fatalf("message association = %v, want the outer association", got)
	}
	if evt.RawMessage.GetAssociatedChildMessage() == nil {
		t.Fatal("RawMessage lost the associatedChildMessage wrapper")
	}
	if raw.GetAssociatedChildMessage().GetMessage().GetMessageContextInfo() != nil {
		t.Fatal("UnwrapRaw mutated the child referenced by RawMessage")
	}

	// A child with its own MessageContextInfo keeps its fields and gains the
	// wrapper's association; wrapper fields win on conflict, as in WhatsApp Web.
	childCtx := &waE2E.MessageContextInfo{
		MessageSecret:              []byte("child-secret"),
		MessageAddOnDurationInSecs: proto.Uint32(7),
	}
	withCtx := &waE2E.Message{
		AssociatedChildMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{
			ImageMessage:       image,
			MessageContextInfo: childCtx,
		}},
		MessageContextInfo: &waE2E.MessageContextInfo{
			MessageAssociation:         assoc,
			MessageAddOnDurationInSecs: proto.Uint32(9),
		},
	}
	merged := (&events.Message{RawMessage: withCtx}).UnwrapRaw()
	gotCtx := merged.Message.GetMessageContextInfo()
	if !proto.Equal(gotCtx.GetMessageAssociation(), assoc) {
		t.Fatalf("merged association = %v, want the outer association", gotCtx.GetMessageAssociation())
	}
	if string(gotCtx.GetMessageSecret()) != "child-secret" {
		t.Fatalf("merged message secret = %q, want the child's", gotCtx.GetMessageSecret())
	}
	if gotCtx.GetMessageAddOnDurationInSecs() != 9 {
		t.Fatalf("merged add-on duration = %d, want the wrapper's 9", gotCtx.GetMessageAddOnDurationInSecs())
	}
	if childCtx.MessageAssociation != nil || childCtx.GetMessageAddOnDurationInSecs() != 7 {
		t.Fatal("UnwrapRaw mutated the child context referenced by RawMessage")
	}

	plain := (&events.Message{RawMessage: &waE2E.Message{ImageMessage: image}}).UnwrapRaw()
	if plain.IsAssociatedChild {
		t.Fatal("IsAssociatedChild = true for an unwrapped image")
	}
	empty := (&events.Message{RawMessage: &waE2E.Message{AssociatedChildMessage: &waE2E.FutureProofMessage{}}}).UnwrapRaw()
	if empty.IsAssociatedChild || empty.Message.GetAssociatedChildMessage() == nil {
		t.Fatal("an empty associatedChildMessage wrapper must be left in place")
	}
}
