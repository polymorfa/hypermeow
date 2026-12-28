// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/polymorfa/libsignal-protocol-go/session"
	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	"github.com/polymorfa/hypermeow/util/gcmutil"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type memoryMsgSecretStore struct {
	secrets map[string]storedMsgSecret
}

type storedMsgSecret struct {
	secret []byte
	sender types.JID
}

func newMemoryMsgSecretStore() *memoryMsgSecretStore {
	return &memoryMsgSecretStore{secrets: make(map[string]storedMsgSecret)}
}

func msgSecretMapKey(chat, sender types.JID, id types.MessageID) string {
	return chat.ToNonAD().String() + "|" + sender.ToNonAD().String() + "|" + string(id)
}

func (m *memoryMsgSecretStore) PutMessageSecrets(_ context.Context, inserts []store.MessageSecretInsert) error {
	for _, ins := range inserts {
		m.secrets[msgSecretMapKey(ins.Chat, ins.Sender, ins.ID)] = storedMsgSecret{
			secret: bytes.Clone(ins.Secret),
			sender: ins.Sender.ToNonAD(),
		}
	}
	return nil
}

func (m *memoryMsgSecretStore) PutMessageSecret(_ context.Context, chat, sender types.JID, id types.MessageID, secret []byte) error {
	m.secrets[msgSecretMapKey(chat, sender, id)] = storedMsgSecret{
		secret: bytes.Clone(secret),
		sender: sender.ToNonAD(),
	}
	return nil
}

func (m *memoryMsgSecretStore) GetMessageSecret(_ context.Context, chat, sender types.JID, id types.MessageID) ([]byte, types.JID, error) {
	entry, ok := m.secrets[msgSecretMapKey(chat, sender, id)]
	if !ok {
		return nil, types.EmptyJID, nil
	}
	return bytes.Clone(entry.secret), entry.sender, nil
}

func newCalendarEventTestClient(ownPN, ownLID types.JID) (*Client, *memoryMsgSecretStore) {
	secrets := newMemoryMsgSecretStore()
	dev := &store.Device{
		ID:         &ownPN,
		LID:        ownLID,
		MsgSecrets: secrets,
	}
	cli := NewClient(dev, nil)
	return cli, secrets
}

func TestBuildEventCreation(t *testing.T) {
	cli, _ := newCalendarEventTestClient(
		types.NewJID("15550000001", types.DefaultUserServer),
		types.NewJID("100000000000001", types.HiddenUserServer),
	)

	start := time.Date(2027, 1, 10, 15, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	reminder := int64(900)
	allowGuests := true
	schedCall := true

	msg, err := cli.BuildEventCreation(EventOptions{
		Name:        "  Team sync  ",
		Description: "  Weekly status  ",
		StartTime:   start,
		EndTime:     end,
		Location: &waE2E.LocationMessage{
			Name:             new("HQ"),
			DegreesLatitude:  new(37.422),
			DegreesLongitude: new(-122.084),
		},
		JoinLink:           "https://call.whatsapp.com/video/abc123",
		ExtraGuestsAllowed: &allowGuests,
		IsScheduleCall:     &schedCall,
		ReminderOffsetSec:  &reminder,
	})
	if err != nil {
		t.Fatalf("BuildEventCreation failed: %v", err)
	}
	ev := msg.GetEventMessage()
	if ev == nil {
		t.Fatal("expected EventMessage")
	}
	if ev.GetName() != "Team sync" || ev.GetDescription() != "Weekly status" {
		t.Fatalf("unexpected name/description: %q / %q", ev.GetName(), ev.GetDescription())
	}
	if ev.IsCanceled == nil || ev.GetIsCanceled() {
		t.Fatalf("expected explicit IsCanceled=false, got %v", ev.IsCanceled)
	}
	if ev.GetStartTime() != start.Unix() || ev.GetEndTime() != end.Unix() {
		t.Fatalf("unexpected start/end: %d / %d", ev.GetStartTime(), ev.GetEndTime())
	}
	if !ev.GetHasReminder() || ev.GetReminderOffsetSec() != 900 {
		t.Fatalf("unexpected reminder fields: has=%v offset=%d", ev.GetHasReminder(), ev.GetReminderOffsetSec())
	}
	if !ev.GetExtraGuestsAllowed() || !ev.GetIsScheduleCall() || ev.GetJoinLink() != "https://call.whatsapp.com/video/abc123" {
		t.Fatalf("unexpected optional event fields: %+v", ev)
	}
	if len(msg.GetMessageContextInfo().GetMessageSecret()) != 32 {
		t.Fatalf("expected 32-byte message secret, got %d", len(msg.GetMessageContextInfo().GetMessageSecret()))
	}

	// Minimal event without reminder should omit reminder fields.
	plain, err := cli.BuildEventCreation(EventOptions{
		Name:      "Coffee",
		StartTime: start,
	})
	if err != nil {
		t.Fatalf("BuildEventCreation minimal failed: %v", err)
	}
	if plain.GetEventMessage().HasReminder != nil || plain.GetEventMessage().ReminderOffsetSec != nil {
		t.Fatalf("expected reminder fields omitted when unset, got has=%v offset=%v",
			plain.GetEventMessage().HasReminder, plain.GetEventMessage().ReminderOffsetSec)
	}

	// Zero-second reminder is allowed and sets HasReminder=true.
	zero := int64(0)
	atStart, err := cli.BuildEventCreation(EventOptions{
		Name:              "Standup",
		StartTime:         start,
		ReminderOffsetSec: &zero,
	})
	if err != nil {
		t.Fatalf("BuildEventCreation zero reminder failed: %v", err)
	}
	if !atStart.GetEventMessage().GetHasReminder() || atStart.GetEventMessage().GetReminderOffsetSec() != 0 {
		t.Fatalf("expected HasReminder=true and ReminderOffsetSec=0")
	}
}

func TestBuildEventCreationValidation(t *testing.T) {
	cli, _ := newCalendarEventTestClient(
		types.NewJID("15550000001", types.DefaultUserServer),
		types.NewJID("100000000000001", types.HiddenUserServer),
	)
	start := time.Date(2027, 1, 10, 15, 0, 0, 0, time.UTC)
	neg := int64(-1)

	cases := []struct {
		name string
		opts EventOptions
	}{
		{"empty name", EventOptions{Name: "   ", StartTime: start}},
		{"zero start time", EventOptions{Name: "Sync"}},
		{"end before start", EventOptions{Name: "Sync", StartTime: start, EndTime: start.Add(-time.Second)}},
		{"half location", EventOptions{Name: "Sync", StartTime: start, Location: &waE2E.LocationMessage{DegreesLatitude: new(1.0)}}},
		{"negative reminder", EventOptions{Name: "Sync", StartTime: start, ReminderOffsetSec: &neg}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := cli.BuildEventCreation(tc.opts); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestEventResponseRoundTripAndValidation(t *testing.T) {
	ctx := context.Background()
	aliceLID := types.NewJID("100000000000001", types.HiddenUserServer)
	alicePN := types.NewJID("15550000001", types.DefaultUserServer)
	bobLID := types.NewJID("100000000000002", types.HiddenUserServer)
	bobPN := types.NewJID("15550000002", types.DefaultUserServer)
	groupJID := types.NewJID("120363000000000001", types.GroupServer)

	alice, aliceSecrets := newCalendarEventTestClient(alicePN, aliceLID)
	bob, bobSecrets := newCalendarEventTestClient(bobPN, bobLID)

	start := time.Date(2027, 2, 1, 18, 0, 0, 0, time.UTC)
	created, err := alice.BuildEventCreation(EventOptions{Name: "Dinner", StartTime: start})
	if err != nil {
		t.Fatalf("BuildEventCreation: %v", err)
	}
	secret := created.GetMessageContextInfo().GetMessageSecret()
	const eventID types.MessageID = "EVENT-MSG-1"

	// 1:1 chat: Alice created event -> Bob responds GOING with 2 guests -> Alice decrypts.
	_ = aliceSecrets.PutMessageSecret(ctx, bobLID, aliceLID, eventID, secret)
	_ = bobSecrets.PutMessageSecret(ctx, aliceLID, aliceLID, eventID, secret)

	bobEventInfo := &types.MessageInfo{
		MessageSource: types.MessageSource{
			Chat:     aliceLID,
			Sender:   aliceLID,
			IsFromMe: false,
		},
		ID: eventID,
	}
	rsvpMsg, err := bob.BuildEventResponse(ctx, bobEventInfo, waE2E.EventResponseMessage_GOING, 2)
	if err != nil {
		t.Fatalf("BuildEventResponse 1:1: %v", err)
	}
	if len(rsvpMsg.GetEncEventResponseMessage().GetEncIV()) != 12 {
		t.Fatalf("expected 12-byte IV, got %d", len(rsvpMsg.GetEncEventResponseMessage().GetEncIV()))
	}

	// Verify exact AAD/HKDF vector independently (matching WAWebAddonEncryption).
	key, aad := generateMsgSecretKey(EncSecretEventResponse, bobLID, eventID, aliceLID, secret)
	expectedAAD := append(append([]byte(eventID), 0), []byte(bobLID.String())...)
	if !bytes.Equal(aad, expectedAAD) {
		t.Fatalf("unexpected AAD: %x != %x", aad, expectedAAD)
	}
	rawPlain, err := gcmutil.Decrypt(key, rsvpMsg.GetEncEventResponseMessage().GetEncIV(), rsvpMsg.GetEncEventResponseMessage().GetEncPayload(), aad)
	if err != nil {
		t.Fatalf("independent GCM decrypt failed: %v", err)
	}
	var rawResp waE2E.EventResponseMessage
	if err := proto.Unmarshal(rawPlain, &rawResp); err != nil {
		t.Fatalf("unmarshal raw response: %v", err)
	}
	if rawResp.GetResponse() != waE2E.EventResponseMessage_GOING || rawResp.GetExtraGuestCount() != 2 || rawResp.GetTimestampMS() <= 0 {
		t.Fatalf("unexpected raw decrypted response: %+v", &rawResp)
	}

	// Alice decrypts via Client.DecryptEventResponse.
	decrypted, err := alice.DecryptEventResponse(ctx, &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: bobLID, Sender: bobLID, IsFromMe: false},
			ID:            "RSVP-1",
		},
		Message: rsvpMsg,
	})
	if err != nil {
		t.Fatalf("DecryptEventResponse 1:1: %v", err)
	}
	if decrypted.GetResponse() != waE2E.EventResponseMessage_GOING || decrypted.GetExtraGuestCount() != 2 {
		t.Fatalf("unexpected decrypted response: %+v", decrypted)
	}

	// Group chat: Alice created event -> Bob responds MAYBE with 0 extra guests -> Alice decrypts.
	_ = aliceSecrets.PutMessageSecret(ctx, groupJID, aliceLID, eventID, secret)
	_ = bobSecrets.PutMessageSecret(ctx, groupJID, aliceLID, eventID, secret)

	bobGroupEventInfo := &types.MessageInfo{
		MessageSource: types.MessageSource{
			Chat:     groupJID,
			Sender:   types.JID{User: aliceLID.User, Device: 2, Server: aliceLID.Server},
			IsGroup:  true,
			IsFromMe: false,
		},
		ID: eventID,
	}
	groupRSVP, err := bob.BuildEventResponse(ctx, bobGroupEventInfo, waE2E.EventResponseMessage_MAYBE, 0)
	if err != nil {
		t.Fatalf("BuildEventResponse group: %v", err)
	}
	if gotPart := groupRSVP.GetEncEventResponseMessage().GetEventCreationMessageKey().GetParticipant(); gotPart != aliceLID.String() {
		t.Fatalf("expected non-AD participant %s, got %s", aliceLID.String(), gotPart)
	}
	decGroup, err := alice.DecryptEventResponse(ctx, &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: groupJID, Sender: bobLID, IsGroup: true},
			ID:            "RSVP-2",
		},
		Message: groupRSVP,
	})
	if err != nil {
		t.Fatalf("DecryptEventResponse group: %v", err)
	}
	if decGroup.GetResponse() != waE2E.EventResponseMessage_MAYBE || decGroup.ExtraGuestCount != nil {
		t.Fatalf("unexpected group response: %+v", decGroup)
	}

	// Validation & error cases.
	if _, err := bob.BuildEventResponse(ctx, bobEventInfo, waE2E.EventResponseMessage_UNKNOWN, 0); err == nil {
		t.Fatal("expected error for UNKNOWN response type")
	}
	if _, err := bob.BuildEventResponse(ctx, bobEventInfo, waE2E.EventResponseMessage_GOING, -1); err == nil {
		t.Fatal("expected error for negative extraGuestCount")
	}
	if _, err := alice.DecryptEventResponse(ctx, &events.Message{Message: &waE2E.Message{Conversation: new("hi")}}); !errors.Is(err, ErrNotEncryptedEventResponseMessage) {
		t.Fatalf("expected ErrNotEncryptedEventResponseMessage, got %v", err)
	}
	missingInfo := &types.MessageInfo{
		MessageSource: types.MessageSource{Chat: aliceLID, Sender: aliceLID},
		ID:            "UNKNOWN-EVENT",
	}
	if _, err := bob.BuildEventResponse(ctx, missingInfo, waE2E.EventResponseMessage_NOT_GOING, 0); !errors.Is(err, ErrOriginalMessageSecretNotFound) {
		t.Fatalf("expected ErrOriginalMessageSecretNotFound, got %v", err)
	}
}

func TestEventEditAndCancelRoundTripAndSecurity(t *testing.T) {
	ctx := context.Background()
	aliceLID := types.NewJID("100000000000001", types.HiddenUserServer)
	alicePN := types.NewJID("15550000001", types.DefaultUserServer)
	bobLID := types.NewJID("100000000000002", types.HiddenUserServer)
	bobPN := types.NewJID("15550000002", types.DefaultUserServer)
	groupJID := types.NewJID("120363000000000001", types.GroupServer)

	alice, aliceSecrets := newCalendarEventTestClient(alicePN, aliceLID)
	bob, bobSecrets := newCalendarEventTestClient(bobPN, bobLID)

	start := time.Date(2027, 3, 1, 10, 0, 0, 0, time.UTC)
	created, err := alice.BuildEventCreation(EventOptions{Name: "Launch", StartTime: start})
	if err != nil {
		t.Fatalf("BuildEventCreation: %v", err)
	}
	secret := created.GetMessageContextInfo().GetMessageSecret()
	const eventID types.MessageID = "EVENT-EDIT-1"

	_ = aliceSecrets.PutMessageSecret(ctx, groupJID, aliceLID, eventID, secret)
	_ = bobSecrets.PutMessageSecret(ctx, groupJID, aliceLID, eventID, secret)

	aliceGroupInfo := &types.MessageInfo{
		MessageSource: types.MessageSource{Chat: groupJID, Sender: aliceLID, IsGroup: true, IsFromMe: true},
		ID:            eventID,
	}

	// Edit event with updated title and reminder.
	reminder := int64(1800)
	editMsg, err := alice.BuildEventEdit(ctx, aliceGroupInfo, EventOptions{
		Name:              "Launch v2",
		Description:       "Updated agenda",
		StartTime:         start.Add(time.Hour),
		ReminderOffsetSec: &reminder,
	})
	if err != nil {
		t.Fatalf("BuildEventEdit: %v", err)
	}
	if editMsg.GetSecretEncryptedMessage().GetSecretEncType() != waE2E.SecretEncryptedMessage_EVENT_EDIT {
		t.Fatalf("expected EVENT_EDIT secret enc type, got %v", editMsg.GetSecretEncryptedMessage().GetSecretEncType())
	}

	decEdit, err := bob.DecryptEventEdit(ctx, &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: groupJID, Sender: aliceLID, IsGroup: true},
			ID:            "EDIT-MSG-1",
		},
		Message: editMsg,
	})
	if err != nil {
		t.Fatalf("DecryptEventEdit: %v", err)
	}
	if decEdit.GetName() != "Launch v2" || decEdit.GetIsCanceled() || !decEdit.GetHasReminder() || decEdit.GetReminderOffsetSec() != 1800 {
		t.Fatalf("unexpected decrypted edit: %+v", decEdit)
	}

	// Cancel event.
	cancelMsg, err := alice.BuildEventCancel(ctx, aliceGroupInfo, EventOptions{
		Name:      "Launch v2",
		StartTime: start.Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("BuildEventCancel: %v", err)
	}
	decCancel, err := bob.DecryptEventEdit(ctx, &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: groupJID, Sender: aliceLID, IsGroup: true},
			ID:            "CANCEL-MSG-1",
		},
		Message: cancelMsg,
	})
	if err != nil {
		t.Fatalf("DecryptEventEdit cancel: %v", err)
	}
	if !decCancel.GetIsCanceled() || decCancel.GetName() != "Launch v2" {
		t.Fatalf("expected canceled event, got %+v", decCancel)
	}

	// Forged edit by Bob targeting Alice's event MUST be rejected.
	forgedInfo := &types.MessageInfo{
		MessageSource: types.MessageSource{Chat: groupJID, Sender: aliceLID, IsGroup: true, IsFromMe: false},
		ID:            eventID,
	}
	forgedMsg, err := bob.BuildEventCancel(ctx, forgedInfo, EventOptions{Name: "Launch v2", StartTime: start})
	if err != nil {
		t.Fatalf("building forged edit failed: %v", err)
	}
	if _, err := alice.DecryptEventEdit(ctx, &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: groupJID, Sender: bobLID, IsGroup: true},
			ID:            "FORGED-1",
		},
		Message: forgedMsg,
	}); err == nil {
		t.Fatal("expected forged event edit from non-creator to be rejected")
	}

	// Non-event-edit SecretEncryptedMessage rejected by DecryptEventEdit.
	if _, err := bob.DecryptEventEdit(ctx, &events.Message{
		Message: &waE2E.Message{
			SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
				SecretEncType: waE2E.SecretEncryptedMessage_MESSAGE_EDIT.Enum(),
			},
		},
	}); !errors.Is(err, ErrNotEventEditMessage) {
		t.Fatalf("expected ErrNotEventEditMessage, got %v", err)
	}
}

func TestCalendarEventStanzaAttributesAndMeta(t *testing.T) {
	cli, _ := newCalendarEventTestClient(
		types.NewJID("15550000001", types.DefaultUserServer),
		types.NewJID("100000000000001", types.HiddenUserServer),
	)
	cli.SendReportingTokens = true

	start := time.Date(2027, 4, 1, 12, 0, 0, 0, time.UTC)
	creationMsg, err := cli.BuildEventCreation(EventOptions{Name: "Retro", StartTime: start})
	if err != nil {
		t.Fatalf("BuildEventCreation: %v", err)
	}
	rsvpMsg := &waE2E.Message{
		EncEventResponseMessage: &waE2E.EncEventResponseMessage{
			EventCreationMessageKey: &waCommon.MessageKey{ID: new("E1")},
			EncPayload:              []byte("cipher"),
			EncIV:                   make([]byte, 12),
		},
	}
	editMsg := &waE2E.Message{
		SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
			TargetMessageKey: &waCommon.MessageKey{ID: new("E1")},
			EncPayload:       []byte("cipher"),
			EncIV:            make([]byte, 12),
			SecretEncType:    waE2E.SecretEncryptedMessage_EVENT_EDIT.Enum(),
		},
	}

	cases := []struct {
		name          string
		msg           *waE2E.Message
		wantType      string
		wantMediaType string
		wantEdit      types.EditAttribute
		wantEventMeta string
		wantReporting bool
	}{
		{"creation", creationMsg, "event", "", types.EditAttributeEmpty, "creation", true},
		{"response", rsvpMsg, "event", "", types.EditAttributeEmpty, "response", false},
		{"edit", editMsg, "event", "", types.EditAttributeMessageEdit, "edit", false},
		{"ephemeral creation", &waE2E.Message{EphemeralMessage: &waE2E.FutureProofMessage{Message: creationMsg}}, "event", "", types.EditAttributeEmpty, "creation", true},
		{"ephemeral response", &waE2E.Message{EphemeralMessage: &waE2E.FutureProofMessage{Message: rsvpMsg}}, "event", "", types.EditAttributeEmpty, "response", false},
		{"ephemeral edit", &waE2E.Message{EphemeralMessage: &waE2E.FutureProofMessage{Message: editMsg}}, "event", "", types.EditAttributeMessageEdit, "edit", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := getTypeFromMessage(tc.msg); got != tc.wantType {
				t.Errorf("getTypeFromMessage = %q, want %q", got, tc.wantType)
			}
			if got := getMediaTypeFromMessage(tc.msg); got != tc.wantMediaType {
				t.Errorf("getMediaTypeFromMessage = %q, want %q", got, tc.wantMediaType)
			}
			if got := getEditAttribute(tc.msg); got != tc.wantEdit {
				t.Errorf("getEditAttribute = %q, want %q", got, tc.wantEdit)
			}
			if got := getEventTypeFromMessage(tc.msg); got != tc.wantEventMeta {
				t.Errorf("getEventTypeFromMessage = %q, want %q", got, tc.wantEventMeta)
			}
			if got := cli.shouldIncludeReportingToken(tc.msg); got != tc.wantReporting {
				t.Errorf("shouldIncludeReportingToken = %v, want %v", got, tc.wantReporting)
			}

			attrs := waBinary.Attrs{"type": getTypeFromMessage(tc.msg)}
			content := cli.getMessageContent(waBinary.Node{Tag: "participants"}, tc.msg, attrs, false, nodeExtraParams{})
			var metas []waBinary.Node
			for _, child := range content {
				if child.Tag == "meta" {
					metas = append(metas, child)
				}
			}
			if len(metas) != 1 || metas[0].Attrs["event_type"] != tc.wantEventMeta {
				t.Fatalf("expected single <meta event_type=%q>, got %+v", tc.wantEventMeta, metas)
			}
		})
	}

	// Merging event_type into caller-provided extraParams.metaNode produces a single <meta> node.
	origMeta := &waBinary.Node{
		Tag:   "meta",
		Attrs: waBinary.Attrs{"deprecated_lid_session": true},
	}
	content := cli.getMessageContent(
		waBinary.Node{Tag: "participants"},
		rsvpMsg,
		waBinary.Attrs{"type": "event"},
		false,
		nodeExtraParams{metaNode: origMeta},
	)
	var metas []waBinary.Node
	for _, child := range content {
		if child.Tag == "meta" {
			metas = append(metas, child)
		}
	}
	if len(metas) != 1 {
		t.Fatalf("expected 1 merged <meta> node, got %d: %+v", len(metas), metas)
	}
	if metas[0].Attrs["event_type"] != "response" || metas[0].Attrs["deprecated_lid_session"] != true {
		t.Fatalf("unexpected merged meta attrs: %+v", metas[0].Attrs)
	}
	if _, mutated := origMeta.Attrs["event_type"]; mutated {
		t.Fatal("extraParams.metaNode.Attrs was mutated in place")
	}
}

func TestDecryptEventEditRejectsInnerKeyMismatch(t *testing.T) {
	ctx := context.Background()
	aliceLID := types.NewJID("100000000000001", types.HiddenUserServer)
	alicePN := types.NewJID("15550000001", types.DefaultUserServer)
	groupJID := types.NewJID("120363000000000001", types.GroupServer)

	alice, aliceSecrets := newCalendarEventTestClient(alicePN, aliceLID)
	secret := make([]byte, 32)
	for i := range secret {
		secret[i] = byte(i + 1)
	}
	const eventID types.MessageID = "EVENT-ORIG"
	_ = aliceSecrets.PutMessageSecret(ctx, groupJID, aliceLID, eventID, secret)

	inner := &waE2E.Message{
		ProtocolMessage: &waE2E.ProtocolMessage{
			Key: &waCommon.MessageKey{
				RemoteJID:   new(groupJID.String()),
				FromMe:      new(true),
				ID:          new("DIFFERENT-EVENT-ID"),
				Participant: new(aliceLID.String()),
			},
			Type:        waE2E.ProtocolMessage_MESSAGE_EDIT.Enum(),
			TimestampMS: new(time.Now().UnixMilli()),
			EditedMessage: &waE2E.Message{
				EventMessage: &waE2E.EventMessage{
					Name:       new("Tampered"),
					StartTime:  new(int64(1900000000)),
					IsCanceled: new(false),
				},
			},
		},
	}
	plaintext, err := proto.Marshal(inner)
	if err != nil {
		t.Fatal(err)
	}
	ciphertext, iv, err := alice.encryptMsgSecret(ctx, aliceLID, groupJID, aliceLID, eventID, EncSecretEventEdit, plaintext)
	if err != nil {
		t.Fatal(err)
	}
	msg := &waE2E.Message{
		SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
			TargetMessageKey: &waCommon.MessageKey{
				RemoteJID:   new(groupJID.String()),
				FromMe:      new(true),
				ID:          new(string(eventID)),
				Participant: new(aliceLID.String()),
			},
			EncPayload:    ciphertext,
			EncIV:         iv,
			SecretEncType: waE2E.SecretEncryptedMessage_EVENT_EDIT.Enum(),
		},
	}
	if _, err := alice.DecryptEventEdit(ctx, &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: groupJID, Sender: aliceLID, IsGroup: true},
			ID:            "EDIT-MISMATCH",
		},
		Message: msg,
	}); err == nil {
		t.Fatal("expected DecryptEventEdit to reject mismatched inner ProtocolMessage.Key.ID")
	}
}

func TestPrepareMessageNodeCalendarEvents(t *testing.T) {
	ctx := context.Background()
	ownPN := types.JID{User: "15550000000", Device: 1, Server: types.DefaultUserServer}
	peerLID := types.NewJID("123456789012345", types.HiddenUserServer)
	companion, _ := newSignalTestDevice(ownPN, &lidStub{})
	companion.LID = types.JID{User: "100000000000009", Device: 1, Server: types.HiddenUserServer}
	secrets := newMemoryMsgSecretStore()
	companion.MsgSecrets = secrets
	cli := NewClient(companion, waLog.Noop)

	ensureMap(&cli.userDevicesCache)[peerLID] = deviceCache{devices: []types.JID{peerLID}}
	peerDev, _ := newSignalTestDevice(peerLID, &lidStub{})
	builder := session.NewBuilderFromSignal(companion, peerLID.SignalAddress(), pbSerializer)
	if err := builder.ProcessBundle(ctx, signalTestBundle(t, peerDev, 0)); err != nil {
		t.Fatal(err)
	}

	start := time.Date(2027, 5, 1, 14, 0, 0, 0, time.UTC)
	creationMsg, err := cli.BuildEventCreation(EventOptions{Name: "Sync", StartTime: start})
	if err != nil {
		t.Fatal(err)
	}
	_ = secrets.PutMessageSecret(ctx, peerLID, companion.LID, "EVT-1", creationMsg.GetMessageContextInfo().GetMessageSecret())
	parentInfo := &types.MessageInfo{
		MessageSource: types.MessageSource{Chat: peerLID, Sender: companion.LID, IsFromMe: true},
		ID:            "EVT-1",
	}
	rsvpMsg, err := cli.BuildEventResponse(ctx, parentInfo, waE2E.EventResponseMessage_GOING, 1)
	if err != nil {
		t.Fatal(err)
	}
	cancelMsg, err := cli.BuildEventCancel(ctx, parentInfo, EventOptions{Name: "Sync", StartTime: start})
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name          string
		msg           *waE2E.Message
		wantEventType string
		wantEdit      string
	}{
		{"creation", creationMsg, "creation", ""},
		{"response", rsvpMsg, "response", ""},
		{"cancel", cancelMsg, "edit", "1"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			plaintext, dsmPlaintext, err := marshalMessage(peerLID, tc.msg)
			if err != nil {
				t.Fatal(err)
			}
			node, _, err := cli.prepareMessageNode(ctx, peerLID, "MSG-"+types.MessageID(tc.name), tc.msg, []types.JID{peerLID}, plaintext, dsmPlaintext, &MessageDebugTimings{}, nodeExtraParams{})
			if err != nil {
				t.Fatalf("prepareMessageNode failed: %v", err)
			}
			if got := node.Attrs["type"]; got != "event" {
				t.Fatalf("message type = %v, want event", got)
			}
			if tc.wantEdit == "" {
				if _, hasEdit := node.Attrs["edit"]; hasEdit {
					t.Fatalf("unexpected edit attr: %v", node.Attrs["edit"])
				}
			} else if got := node.Attrs["edit"]; got != tc.wantEdit {
				t.Fatalf("message edit = %v, want %q", got, tc.wantEdit)
			}
			meta, ok := node.GetOptionalChildByTag("meta")
			if !ok || meta.Attrs["event_type"] != tc.wantEventType {
				t.Fatalf("meta = (%v, %+v), want event_type=%q", ok, meta, tc.wantEventType)
			}
			participants := node.GetChildByTag("participants")
			toNodes := participants.GetChildren()
			if len(toNodes) != 1 {
				t.Fatalf("expected 1 participant node, got %d", len(toNodes))
			}
			enc := toNodes[0].GetChildByTag("enc")
			if _, hasMedia := enc.Attrs["mediatype"]; hasMedia {
				t.Fatalf("unexpected mediatype attr on event enc: %v", enc.Attrs["mediatype"])
			}
		})
	}
}
