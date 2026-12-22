// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/polymorfa/libsignal-protocol-go/groups"
	"github.com/polymorfa/libsignal-protocol-go/protocol"
	"github.com/polymorfa/libsignal-protocol-go/session"
	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waConsumerApplication"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/util/gcmutil"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type scheduledTestSecretStore struct {
	*memSignalStore
	mu           sync.Mutex
	secrets      map[string][]byte
	senderKeys   map[string][]byte
	groupDevices map[string]map[string]bool
}

func newScheduledTestStore() *scheduledTestSecretStore {
	return &scheduledTestSecretStore{
		memSignalStore: newMemSignalStore(),
		secrets:        make(map[string][]byte),
		senderKeys:     make(map[string][]byte),
		groupDevices:   make(map[string]map[string]bool),
	}
}

func (s *scheduledTestSecretStore) secretKey(chat, sender types.JID, id types.MessageID) string {
	return chat.String() + "|" + sender.ToNonAD().String() + "|" + id
}

func (s *scheduledTestSecretStore) PutMessageSecret(_ context.Context, chat, sender types.JID, id types.MessageID, secret []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.secrets[s.secretKey(chat, sender, id)] = bytes.Clone(secret)
	return nil
}

func (s *scheduledTestSecretStore) GetMessageSecret(_ context.Context, chat, sender types.JID, id types.MessageID) ([]byte, types.JID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Clone(s.secrets[s.secretKey(chat, sender, id)]), sender, nil
}

func (s *scheduledTestSecretStore) PutSenderKey(_ context.Context, group, user string, key []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.senderKeys[group+"|"+user] = bytes.Clone(key)
	return nil
}

func (s *scheduledTestSecretStore) GetSenderKey(_ context.Context, group, user string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Clone(s.senderKeys[group+"|"+user]), nil
}

func (s *scheduledTestSecretStore) MarkHasSenderKey(_ context.Context, group, user string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.groupDevices[group] == nil {
		s.groupDevices[group] = make(map[string]bool)
	}
	s.groupDevices[group][user] = true
	return nil
}

func (s *scheduledTestSecretStore) GetSenderKeyMemory(_ context.Context, group string) (map[string]bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]bool, len(s.groupDevices[group]))
	for k, v := range s.groupDevices[group] {
		out[k] = v
	}
	return out, nil
}

type scheduledTestHarness struct {
	cli      *Client
	store    *scheduledTestSecretStore
	ownPN    types.JID
	ownLID   types.JID
	ownOther *signalTestPeer
	peerPN   types.JID
	peerLID  types.JID
	peer     *signalTestPeer
	sent     []*waBinary.Node
	sentMu   sync.Mutex
	ackError int
}

func newScheduledTestHarness(t *testing.T) *scheduledTestHarness {
	t.Helper()
	ownPN := types.JID{User: "15550000000", Device: 7, Server: types.DefaultUserServer}
	ownLID := types.JID{User: "100000000000001", Device: 7, Server: types.HiddenUserServer}
	ownOtherLID := types.JID{User: "100000000000001", Device: 2, Server: types.HiddenUserServer}
	peerPN := types.NewJID("15551234567", types.DefaultUserServer)
	peerLID := types.NewJID("200000000000002", types.HiddenUserServer)

	lids := &lidStub{pn: peerPN, lid: peerLID}
	dev, _ := newSignalTestDevice(ownPN, lids)
	mem := newScheduledTestStore()
	dev.SetAllStores(mem)
	dev.LID = ownLID

	cli := NewClient(dev, waLog.Noop)
	cli.SendReportingTokens = true

	// Establish real Signal sessions from cli -> peerLID and cli -> ownOtherLID.
	peerDev, _ := newSignalTestDevice(peerLID, &store.NoopStore{})
	ownOtherDev, _ := newSignalTestDevice(ownOtherLID, &store.NoopStore{})

	for _, remote := range []*store.Device{peerDev, ownOtherDev} {
		addr := remote.ID.SignalAddress()
		b := session.NewBuilderFromSignal(dev, addr, pbSerializer)
		if err := b.ProcessBundle(context.Background(), signalTestBundle(t, remote, uint32(remote.ID.Device))); err != nil {
			t.Fatalf("process bundle for %s: %v", remote.ID, err)
		}
	}

	// Pre-populate device cache so GetUserDevices needs no network usync.
	cli.userDevicesCache = map[types.JID]deviceCache{
		peerLID.ToNonAD(): {devices: []types.JID{peerLID}, dhash: "2:peer"},
		ownLID.ToNonAD():  {devices: []types.JID{ownLID, ownOtherLID}, dhash: "2:own"},
		ownPN.ToNonAD():   {devices: []types.JID{ownPN}, dhash: "2:ownpn"},
	}
	cli.groupCache = make(map[types.JID]*groupMetaCache)

	h := &scheduledTestHarness{
		cli:    cli,
		store:  mem,
		ownPN:  ownPN,
		ownLID: ownLID,
		ownOther: &signalTestPeer{
			device: ownOtherDev,
			cipher: session.NewCipher(session.NewBuilderFromSignal(ownOtherDev, ownLID.SignalAddress(), pbSerializer), ownLID.SignalAddress()),
		},
		peerPN:  peerPN,
		peerLID: peerLID,
		peer: &signalTestPeer{
			device: peerDev,
			cipher: session.NewCipher(session.NewBuilderFromSignal(peerDev, ownLID.SignalAddress(), pbSerializer), ownLID.SignalAddress()),
		},
	}

	cli.testSendHook = func(raw []byte) error {
		unpacked, err := waBinary.Unpack(raw)
		if err != nil {
			return err
		}
		node, err := waBinary.Unmarshal(unpacked)
		if err != nil {
			return err
		}
		if node.Tag != "message" {
			if node.Tag == "iq" {
				go cli.receiveResponse(context.Background(), &waBinary.Node{
					Tag:   "iq",
					Attrs: waBinary.Attrs{"id": node.Attrs["id"], "type": "result"},
				})
			}
			return nil
		}
		h.sentMu.Lock()
		h.sent = append(h.sent, node)
		ackErr := h.ackError
		h.sentMu.Unlock()

		ackAttrs := waBinary.Attrs{
			"id":    node.Attrs["id"],
			"class": "message",
			"t":     "1760000100",
		}
		if ackErr != 0 {
			ackAttrs["error"] = strconv.Itoa(ackErr)
		}
		ack := &waBinary.Node{Tag: "ack", Attrs: ackAttrs}
		go cli.receiveResponse(context.Background(), ack)
		return nil
	}

	return h
}

func (h *scheduledTestHarness) lastSent(t *testing.T) *waBinary.Node {
	t.Helper()
	h.sentMu.Lock()
	defer h.sentMu.Unlock()
	if len(h.sent) == 0 {
		t.Fatal("no stanza sent")
	}
	return h.sent[len(h.sent)-1]
}

func decryptPeerEnc(t *testing.T, peer *signalTestPeer, enc *waBinary.Node) *waE2E.Message {
	t.Helper()
	encType := enc.AttrGetter().String("type")
	raw, ok := enc.Content.([]byte)
	if !ok {
		t.Fatalf("enc content is %T, want []byte", enc.Content)
	}
	var padded []byte
	var err error
	switch encType {
	case "pkmsg":
		pk, perr := protocol.NewPreKeySignalMessageFromBytes(raw, pbSerializer.PreKeySignalMessage, pbSerializer.SignalMessage)
		if perr != nil {
			t.Fatalf("parse pkmsg: %v", perr)
		}
		padded, err = peer.cipher.DecryptMessage(context.Background(), pk)
	case "msg":
		sm, serr := protocol.NewSignalMessageFromBytes(raw, pbSerializer.SignalMessage)
		if serr != nil {
			t.Fatalf("parse msg: %v", serr)
		}
		padded, err = peer.cipher.Decrypt(context.Background(), sm)
	default:
		t.Fatalf("unexpected enc type %q", encType)
	}
	if err != nil {
		t.Fatalf("decrypt %s: %v", encType, err)
	}
	unpadded, err := unpadMessage(padded, 2)
	if err != nil {
		t.Fatalf("unpad: %v", err)
	}
	var msg waE2E.Message
	if err := proto.Unmarshal(unpadded, &msg); err != nil {
		t.Fatalf("unmarshal decrypted message: %v", err)
	}
	return &msg
}

func findParticipantEnc(t *testing.T, stanza *waBinary.Node, target types.JID) *waBinary.Node {
	t.Helper()
	participants, ok := stanza.GetOptionalChildByTag("participants")
	if !ok {
		t.Fatalf("stanza missing <participants>: %s", stanza)
	}
	for _, toNode := range participants.GetChildrenByTag("to") {
		if toNode.AttrGetter().JID("jid") == target {
			enc, ok := toNode.GetOptionalChildByTag("enc")
			if !ok {
				t.Fatalf("<to jid=%s> missing <enc>", target)
			}
			return &enc
		}
	}
	t.Fatalf("participant %s not found in %s", target, stanza)
	return nil
}

func TestValidateSchedulableMessage(t *testing.T) {
	validCases := map[string]*waE2E.Message{
		"conversation": {Conversation: proto.String("hello")},
		"extended text": {ExtendedTextMessage: &waE2E.ExtendedTextMessage{
			Text: proto.String("check https://example.com"),
		}},
		"image": {ImageMessage: &waE2E.ImageMessage{Caption: proto.String("pic")}},
		"video": {VideoMessage: &waE2E.VideoMessage{Caption: proto.String("clip")}},
		"gif video": {VideoMessage: &waE2E.VideoMessage{
			GifPlayback: proto.Bool(true),
		}},
		"ephemeral conversation": {EphemeralMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{Conversation: proto.String("disappearing")},
		}},
		"ephemeral image": {EphemeralMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{}},
		}},
		"with message context info": {
			Conversation:       proto.String("with secret"),
			MessageContextInfo: &waE2E.MessageContextInfo{MessageSecret: bytes.Repeat([]byte{0x42}, 32)},
		},
	}
	for name, msg := range validCases {
		t.Run("valid/"+name, func(t *testing.T) {
			if err := validateSchedulableMessage(msg); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}

	invalidCases := map[string]*waE2E.Message{
		"nil":            nil,
		"empty":          {},
		"blank text":     {Conversation: proto.String("  \t\n ")},
		"blank ext text": {ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("   ")}},
		"nil ext text":   {ExtendedTextMessage: &waE2E.ExtendedTextMessage{}},
		"view once image": {ImageMessage: &waE2E.ImageMessage{
			ViewOnce: proto.Bool(true),
		}},
		"view once video": {VideoMessage: &waE2E.VideoMessage{
			ViewOnce: proto.Bool(true),
		}},
		"viewOnceMessage": {ViewOnceMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{}},
		}},
		"viewOnceMessageV2": {ViewOnceMessageV2: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{}},
		}},
		"viewOnceMessageV2Extension": {ViewOnceMessageV2Extension: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{}},
		}},
		"ephemeral view once": {EphemeralMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{ViewOnce: proto.Bool(true)}},
		}},
		"ephemeral empty": {EphemeralMessage: &waE2E.FutureProofMessage{}},
		"nested ephemeral": {EphemeralMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{EphemeralMessage: &waE2E.FutureProofMessage{
				Message: &waE2E.Message{Conversation: proto.String("nested")},
			}},
		}},
		"multiple content fields": {
			Conversation: proto.String("hi"),
			ImageMessage: &waE2E.ImageMessage{},
		},
		"poll":     {PollCreationMessage: &waE2E.PollCreationMessage{Name: proto.String("q")}},
		"reaction": {ReactionMessage: &waE2E.ReactionMessage{Text: proto.String("👍")}},
		"revoke": {ProtocolMessage: &waE2E.ProtocolMessage{
			Type: waE2E.ProtocolMessage_REVOKE.Enum(),
		}},
		"sticker":  {StickerMessage: &waE2E.StickerMessage{}},
		"audio":    {AudioMessage: &waE2E.AudioMessage{}},
		"document": {DocumentMessage: &waE2E.DocumentMessage{}},
		"location": {LocationMessage: &waE2E.LocationMessage{}},
		"contact":  {ContactMessage: &waE2E.ContactMessage{}},
		"conditional reveal": {ConditionalRevealMessage: &waE2E.ConditionalRevealMessage{
			RevealKeyID: proto.String("id"),
		}},
	}
	for name, msg := range invalidCases {
		t.Run("invalid/"+name, func(t *testing.T) {
			err := validateSchedulableMessage(msg)
			if !errors.Is(err, ErrScheduledMessageUnsupported) {
				t.Fatalf("err = %v, want ErrScheduledMessageUnsupported", err)
			}
		})
	}
}

func TestPrepareScheduledMessageCryptoAndSecret(t *testing.T) {
	t.Run("generates secret and reveal key matching bundle", func(t *testing.T) {
		orig := &waE2E.Message{Conversation: proto.String("see you at 9")}
		snapshot := proto.Clone(orig).(*waE2E.Message)

		prepared, err := prepareScheduledMessage(orig, "")
		if err != nil {
			t.Fatalf("prepareScheduledMessage: %v", err)
		}
		if !proto.Equal(orig, snapshot) {
			t.Fatal("prepareScheduledMessage mutated caller message")
		}
		if len(prepared.revealKey) != 32 {
			t.Fatalf("revealKey len = %d, want 32", len(prepared.revealKey))
		}
		if _, err := uuid.Parse(prepared.revealKeyID); err != nil {
			t.Fatalf("revealKeyID %q is not a valid UUID: %v", prepared.revealKeyID, err)
		}
		if prepared.stanzaType != "text" || prepared.mediaType != "" {
			t.Fatalf("stanzaType=%q mediaType=%q, want text/empty", prepared.stanzaType, prepared.mediaType)
		}

		cr := prepared.wrapped.GetConditionalRevealMessage()
		if cr == nil {
			t.Fatal("wrapped missing ConditionalRevealMessage")
		}
		if cr.GetConditionalRevealMessageType() != waE2E.ConditionalRevealMessage_SCHEDULED_MESSAGE {
			t.Fatalf("type = %v, want SCHEDULED_MESSAGE", cr.GetConditionalRevealMessageType())
		}
		if cr.GetRevealKeyID() != prepared.revealKeyID {
			t.Fatalf("wrapped rkid = %q, want %q", cr.GetRevealKeyID(), prepared.revealKeyID)
		}
		if len(cr.GetEncIV()) != 12 {
			t.Fatalf("encIV len = %d, want 12", len(cr.GetEncIV()))
		}
		outerSecret := prepared.wrapped.GetMessageContextInfo().GetMessageSecret()
		if len(outerSecret) != 32 {
			t.Fatalf("outer messageSecret len = %d, want 32", len(outerSecret))
		}

		// Decrypt with AES-256-GCM and empty AAD, as WAWebScheduledMsgCrypto does.
		decryptedBytes, err := gcmutil.Decrypt(prepared.revealKey, cr.GetEncIV(), cr.GetEncPayload(), nil)
		if err != nil {
			t.Fatalf("AES-256-GCM decrypt failed: %v", err)
		}
		if !bytes.Equal(decryptedBytes, prepared.innerPlaintext) {
			t.Fatal("decrypted bytes differ from innerPlaintext")
		}
		var inner waE2E.Message
		if err := proto.Unmarshal(decryptedBytes, &inner); err != nil {
			t.Fatalf("unmarshal inner: %v", err)
		}
		if inner.GetConversation() != "see you at 9" {
			t.Fatalf("inner conversation = %q, want %q", inner.GetConversation(), "see you at 9")
		}
		if !bytes.Equal(inner.GetMessageContextInfo().GetMessageSecret(), outerSecret) {
			t.Fatal("inner and outer messageSecret do not match")
		}

		// Non-empty AAD or wrong key must fail authentication.
		if _, err := gcmutil.Decrypt(prepared.revealKey, cr.GetEncIV(), cr.GetEncPayload(), []byte("aad")); err == nil {
			t.Fatal("decrypt succeeded with unexpected AAD")
		}
		wrongKey := bytes.Clone(prepared.revealKey)
		wrongKey[0] ^= 0xff
		if _, err := gcmutil.Decrypt(wrongKey, cr.GetEncIV(), cr.GetEncPayload(), nil); err == nil {
			t.Fatal("decrypt succeeded with wrong reveal key")
		}
	})

	t.Run("preserves existing message secret and media stanza types", func(t *testing.T) {
		existingSecret := bytes.Repeat([]byte{0xab}, 32)
		orig := &waE2E.Message{
			ImageMessage: &waE2E.ImageMessage{Caption: proto.String("sunset")},
			MessageContextInfo: &waE2E.MessageContextInfo{
				MessageSecret: existingSecret,
			},
		}
		prepared, err := prepareScheduledMessage(orig, "")
		if err != nil {
			t.Fatalf("prepareScheduledMessage: %v", err)
		}
		if prepared.stanzaType != "media" || prepared.mediaType != "image" {
			t.Fatalf("stanzaType=%q mediaType=%q, want media/image", prepared.stanzaType, prepared.mediaType)
		}
		if !bytes.Equal(prepared.wrapped.GetMessageContextInfo().GetMessageSecret(), existingSecret) {
			t.Fatal("outer messageSecret did not preserve caller secret")
		}
		// Mutating caller slice must not affect wrapped messageSecret.
		existingSecret[0] = 0x00
		if prepared.wrapped.GetMessageContextInfo().GetMessageSecret()[0] != 0xab {
			t.Fatal("wrapped messageSecret aliased caller slice")
		}
	})
}

func TestSendScheduledMessageDM(t *testing.T) {
	h := newScheduledTestHarness(t)
	future := time.Now().Add(2 * time.Hour).Truncate(time.Second)

	orig := &waE2E.Message{
		ImageMessage: &waE2E.ImageMessage{
			Caption:  proto.String("scheduled photo"),
			Mimetype: proto.String("image/jpeg"),
		},
	}
	snapshot := proto.Clone(orig).(*waE2E.Message)

	resp, err := h.cli.SendMessage(context.Background(), h.peerPN, orig, SendRequestExtra{
		ID:          "3EB0SCHEDDM1",
		ScheduledAt: future,
	})
	if err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	if !proto.Equal(orig, snapshot) {
		t.Fatal("SendMessage mutated caller message")
	}
	if resp.ID != "3EB0SCHEDDM1" {
		t.Fatalf("resp.ID = %q", resp.ID)
	}
	if resp.Chat != h.peerLID {
		t.Fatalf("resp.Chat = %s, want %s", resp.Chat, h.peerLID)
	}
	if _, err := uuid.Parse(resp.RevealKeyID); err != nil {
		t.Fatalf("resp.RevealKeyID = %q: %v", resp.RevealKeyID, err)
	}

	stanza := h.lastSent(t)
	ag := stanza.AttrGetter()
	if ag.String("id") != "3EB0SCHEDDM1" || ag.JID("to") != h.peerLID || ag.String("type") != "media" {
		t.Fatalf("unexpected stanza attrs: %#v", stanza.Attrs)
	}
	if ag.OptionalString("edit") != "" {
		t.Fatalf("unexpected edit attr %q on scheduled send", ag.OptionalString("edit"))
	}

	// Verify <meta type="scheduled_message" st="..."><key rkid="...">32 bytes</key></meta>.
	meta, ok := stanza.GetOptionalChildByTag("meta")
	if !ok {
		t.Fatalf("stanza missing <meta>: %s", stanza)
	}
	if meta.AttrGetter().String("type") != "scheduled_message" {
		t.Fatalf("meta type = %q, want scheduled_message", meta.AttrGetter().String("type"))
	}
	if meta.AttrGetter().Int64("st") != future.Unix() {
		t.Fatalf("meta st = %d, want %d", meta.AttrGetter().Int64("st"), future.Unix())
	}
	keyNode, ok := meta.GetOptionalChildByTag("key")
	if !ok {
		t.Fatalf("meta missing <key>: %s", meta)
	}
	if keyNode.AttrGetter().String("rkid") != resp.RevealKeyID {
		t.Fatalf("key rkid = %q, want %q", keyNode.AttrGetter().String("rkid"), resp.RevealKeyID)
	}
	revealKey, ok := keyNode.Content.([]byte)
	if !ok || len(revealKey) != 32 {
		t.Fatalf("key content len = %d (%T), want 32 bytes", len(revealKey), keyNode.Content)
	}

	// Node.String() must never leak the reveal key (hex or raw).
	logged := stanza.String()
	if strings.Contains(logged, hex.EncodeToString(revealKey)) {
		t.Fatalf("reveal key hex leaked in stanza.String(): %s", logged)
	}
	if !strings.Contains(logged, `<key rkid="`+resp.RevealKeyID+`">[redacted]</key>`) {
		t.Fatalf("expected redacted reveal key in stanza.String(): %s", logged)
	}

	// Verify recipient <enc> has mediatype="image" and decrypt-fail="hide", and decrypts to ConditionalRevealMessage.
	peerEnc := findParticipantEnc(t, stanza, h.peerLID)
	if peerEnc.AttrGetter().String("mediatype") != "image" {
		t.Fatalf("peer enc mediatype = %q, want image", peerEnc.AttrGetter().String("mediatype"))
	}
	if peerEnc.AttrGetter().String("decrypt-fail") != "hide" {
		t.Fatalf("peer enc decrypt-fail = %q, want hide", peerEnc.AttrGetter().String("decrypt-fail"))
	}
	peerMsg := decryptPeerEnc(t, h.peer, peerEnc)
	cr := peerMsg.GetConditionalRevealMessage()
	if cr == nil || cr.GetRevealKeyID() != resp.RevealKeyID || cr.GetConditionalRevealMessageType() != waE2E.ConditionalRevealMessage_SCHEDULED_MESSAGE {
		t.Fatalf("unexpected peer conditionalRevealMessage: %v", cr)
	}
	outerSecret := peerMsg.GetMessageContextInfo().GetMessageSecret()
	if len(outerSecret) != 32 {
		t.Fatalf("peer outer messageSecret len = %d, want 32", len(outerSecret))
	}

	// Decrypt inner payload with the reveal key from <meta>.
	innerBytes, err := gcmutil.Decrypt(revealKey, cr.GetEncIV(), cr.GetEncPayload(), nil)
	if err != nil {
		t.Fatalf("decrypt conditional reveal payload: %v", err)
	}
	var inner waE2E.Message
	if err := proto.Unmarshal(innerBytes, &inner); err != nil {
		t.Fatalf("unmarshal inner: %v", err)
	}
	if inner.GetImageMessage().GetCaption() != "scheduled photo" {
		t.Fatalf("inner image caption = %q", inner.GetImageMessage().GetCaption())
	}
	if !bytes.Equal(inner.GetMessageContextInfo().GetMessageSecret(), outerSecret) {
		t.Fatal("inner and outer messageSecret mismatch")
	}

	// Verify own companion device receives DeviceSentMessage wrapping ConditionalRevealMessage.
	ownEnc := findParticipantEnc(t, stanza, *h.ownOther.device.ID)
	ownMsg := decryptPeerEnc(t, h.ownOther, ownEnc)
	dsm := ownMsg.GetDeviceSentMessage()
	if dsm == nil || dsm.GetDestinationJID() != h.peerLID.String() {
		t.Fatalf("unexpected own DSM: %v", dsm)
	}
	if dsm.GetMessage().GetConditionalRevealMessage().GetRevealKeyID() != resp.RevealKeyID {
		t.Fatalf("own DSM inner rkid = %q, want %q", dsm.GetMessage().GetConditionalRevealMessage().GetRevealKeyID(), resp.RevealKeyID)
	}

	// Verify MsgSecrets stored the exact messageSecret for later reactions/edits.
	storedSecret, _, err := h.store.GetMessageSecret(context.Background(), h.peerLID, h.ownLID, resp.ID)
	if err != nil || !bytes.Equal(storedSecret, outerSecret) {
		t.Fatalf("stored message secret mismatch: got %x, want %x (err=%v)", storedSecret, outerSecret, err)
	}

	// Verify retry cache stored the encrypted ConditionalRevealMessage, never plaintext.
	recent := h.cli.getRecentMessage(h.peerLID, resp.ID)
	if recent.wa.GetConditionalRevealMessage() == nil || recent.wa.GetImageMessage() != nil {
		t.Fatalf("recent message cache must store ConditionalRevealMessage, got %v", recent.wa)
	}

	// Verify reporting token was computed over INNER protobuf bytes, not ConditionalRevealMessage.
	reportingNode, ok := stanza.GetOptionalChildByTag("reporting")
	if !ok {
		t.Fatal("stanza missing <reporting>")
	}
	tokenNode, ok := reportingNode.GetOptionalChildByTag("reporting_token")
	if !ok {
		t.Fatal("reporting missing <reporting_token>")
	}
	reportingSecret, _ := generateMsgSecretKey(EncSecretReportToken, h.peerLID, resp.ID, h.ownLID, outerSecret)
	mac := hmac.New(sha256.New, reportingSecret)
	mac.Write(getReportingToken(innerBytes))
	wantToken := mac.Sum(nil)[:16]
	gotToken, _ := tokenNode.Content.([]byte)
	if !bytes.Equal(gotToken, wantToken) {
		t.Fatalf("reporting token = %x, want %x (computed over inner protobuf)", gotToken, wantToken)
	}
}

func TestSendScheduledMessageGroup(t *testing.T) {
	h := newScheduledTestHarness(t)
	groupJID := types.NewJID("120363000000000001", types.GroupServer)
	h.cli.groupCache[groupJID] = &groupMetaCache{
		AddressingMode: types.AddressingModeLID,
		Members:        []types.JID{h.ownLID.ToNonAD(), h.peerLID},
	}

	future := time.Now().Add(3 * time.Hour).Truncate(time.Second)
	orig := &waE2E.Message{
		VideoMessage: &waE2E.VideoMessage{
			Caption:  proto.String("scheduled video"),
			Mimetype: proto.String("video/mp4"),
		},
	}

	resp, err := h.cli.SendMessage(context.Background(), groupJID, orig, SendRequestExtra{
		ID:          "3EB0SCHEDGRP1",
		ScheduledAt: future,
	})
	if err != nil {
		t.Fatalf("SendMessage group: %v", err)
	}
	if _, err := uuid.Parse(resp.RevealKeyID); err != nil {
		t.Fatalf("resp.RevealKeyID = %q: %v", resp.RevealKeyID, err)
	}

	stanza := h.lastSent(t)
	ag := stanza.AttrGetter()
	if ag.JID("to") != groupJID || ag.String("type") != "media" || ag.String("addressing_mode") != "lid" {
		t.Fatalf("unexpected group stanza attrs: %#v", stanza.Attrs)
	}

	// Verify SKDM enc has decrypt-fail="hide" and skmsg has mediatype="video" + decrypt-fail="hide".
	peerSKDMEnc := findParticipantEnc(t, stanza, h.peerLID)
	if peerSKDMEnc.AttrGetter().String("decrypt-fail") != "hide" {
		t.Fatalf("group SKDM decrypt-fail = %q, want hide", peerSKDMEnc.AttrGetter().String("decrypt-fail"))
	}
	if peerSKDMEnc.AttrGetter().OptionalString("mediatype") != "" {
		t.Fatalf("group SKDM should not carry mediatype, got %q", peerSKDMEnc.AttrGetter().OptionalString("mediatype"))
	}
	skMsg, ok := stanza.GetOptionalChildByTag("enc")
	if !ok {
		t.Fatal("group stanza missing <enc type=skmsg>")
	}
	if skMsg.AttrGetter().String("type") != "skmsg" || skMsg.AttrGetter().String("mediatype") != "video" || skMsg.AttrGetter().String("decrypt-fail") != "hide" {
		t.Fatalf("unexpected skmsg attrs: %#v", skMsg.Attrs)
	}

	meta, ok := stanza.GetOptionalChildByTag("meta")
	if !ok || meta.AttrGetter().String("type") != "scheduled_message" || meta.AttrGetter().Int64("st") != future.Unix() {
		t.Fatalf("unexpected group <meta>: %s", meta)
	}
	keyNode, ok := meta.GetOptionalChildByTag("key")
	if !ok || keyNode.AttrGetter().String("rkid") != resp.RevealKeyID {
		t.Fatalf("unexpected group <key>: %s", keyNode)
	}
	revealKey := keyNode.Content.([]byte)

	// Decrypt SKDM then skmsg as the peer group member.
	skdmMsg := decryptPeerEnc(t, h.peer, peerSKDMEnc)
	skdmBytes := skdmMsg.GetSenderKeyDistributionMessage().GetAxolotlSenderKeyDistributionMessage()
	parsedSKDM, err := protocol.NewSenderKeyDistributionMessageFromBytes(skdmBytes, pbSerializer.SenderKeyDistributionMessage)
	if err != nil {
		t.Fatalf("parse SKDM: %v", err)
	}
	peerGroupStore := newScheduledTestStore()
	h.peer.device.SetAllStores(peerGroupStore)
	groupBuilder := groups.NewGroupSessionBuilder(h.peer.device, pbSerializer)
	skName := protocol.NewSenderKeyName(groupJID.String(), h.ownLID.SignalAddress())
	groupBuilder.Process(context.Background(), skName, parsedSKDM)
	groupCipher := groups.NewGroupCipher(groupBuilder, skName, h.peer.device)

	parsedSKMsg, err := protocol.NewSenderKeyMessageFromBytes(skMsg.Content.([]byte), pbSerializer.SenderKeyMessage)
	if err != nil {
		t.Fatalf("parse skmsg: %v", err)
	}
	padded, err := groupCipher.Decrypt(context.Background(), parsedSKMsg)
	if err != nil {
		t.Fatalf("decrypt skmsg: %v", err)
	}
	unpadded, err := unpadMessage(padded, 2)
	if err != nil {
		t.Fatalf("unpad skmsg: %v", err)
	}
	var outer waE2E.Message
	if err := proto.Unmarshal(unpadded, &outer); err != nil {
		t.Fatalf("unmarshal group outer: %v", err)
	}
	cr := outer.GetConditionalRevealMessage()
	if cr == nil || cr.GetRevealKeyID() != resp.RevealKeyID {
		t.Fatalf("unexpected group outer message: %v", &outer)
	}
	innerBytes, err := gcmutil.Decrypt(revealKey, cr.GetEncIV(), cr.GetEncPayload(), nil)
	if err != nil {
		t.Fatalf("decrypt group reveal payload: %v", err)
	}
	var inner waE2E.Message
	if err := proto.Unmarshal(innerBytes, &inner); err != nil {
		t.Fatalf("unmarshal group inner: %v", err)
	}
	if inner.GetVideoMessage().GetCaption() != "scheduled video" {
		t.Fatalf("group inner caption = %q", inner.GetVideoMessage().GetCaption())
	}
	if !bytes.Equal(inner.GetMessageContextInfo().GetMessageSecret(), outer.GetMessageContextInfo().GetMessageSecret()) {
		t.Fatal("group inner/outer messageSecret mismatch")
	}

	// Verify group reporting token uses inner protobuf bytes.
	reportingNode, ok := stanza.GetOptionalChildByTag("reporting")
	if !ok {
		t.Fatal("group stanza missing <reporting>")
	}
	tokenNode := reportingNode.GetChildByTag("reporting_token")
	reportingSecret, _ := generateMsgSecretKey(EncSecretReportToken, groupJID, resp.ID, h.ownLID, outer.GetMessageContextInfo().GetMessageSecret())
	mac := hmac.New(sha256.New, reportingSecret)
	mac.Write(getReportingToken(innerBytes))
	if !bytes.Equal(tokenNode.Content.([]byte), mac.Sum(nil)[:16]) {
		t.Fatal("group reporting token does not match inner protobuf")
	}
}

func TestSendScheduledMessageLimitNack419(t *testing.T) {
	h := newScheduledTestHarness(t)
	h.ackError = 419
	future := time.Now().Add(time.Hour)

	_, err := h.cli.SendMessage(context.Background(), h.peerLID, &waE2E.Message{
		Conversation: proto.String("too many"),
	}, SendRequestExtra{ScheduledAt: future})
	if !errors.Is(err, ErrScheduledMessageLimitReached) {
		t.Fatalf("err = %v, want ErrScheduledMessageLimitReached", err)
	}
	if !errors.Is(err, ErrServerReturnedError) {
		t.Fatalf("err = %v, want also ErrServerReturnedError", err)
	}

	// Non-scheduled send with 419 must NOT match ErrScheduledMessageLimitReached.
	_, err = h.cli.SendMessage(context.Background(), h.peerLID, &waE2E.Message{
		Conversation: proto.String("plain"),
	})
	if errors.Is(err, ErrScheduledMessageLimitReached) {
		t.Fatalf("non-scheduled send unexpectedly matched ErrScheduledMessageLimitReached: %v", err)
	}
	if !errors.Is(err, ErrServerReturnedError) {
		t.Fatalf("err = %v, want ErrServerReturnedError", err)
	}
}

func TestSendScheduledMessageValidationErrors(t *testing.T) {
	h := newScheduledTestHarness(t)
	future := time.Now().Add(time.Hour)
	text := &waE2E.Message{Conversation: proto.String("later")}

	cagJID := types.NewJID("120363000000000099", types.GroupServer)
	h.cli.groupCache[cagJID] = &groupMetaCache{
		AddressingMode:             types.AddressingModeLID,
		CommunityAnnouncementGroup: true,
		Members:                    []types.JID{h.ownLID.ToNonAD()},
	}

	cases := []struct {
		name  string
		to    types.JID
		msg   *waE2E.Message
		extra SendRequestExtra
		want  error
	}{
		{"past time", h.peerLID, text, SendRequestExtra{ScheduledAt: time.Now().Add(-time.Minute)}, ErrScheduledTimeNotInFuture},
		{"current second", h.peerLID, text, SendRequestExtra{ScheduledAt: time.Now()}, ErrScheduledTimeNotInFuture},
		{"newsletter", types.NewJID("120363000000000001", types.NewsletterServer), text, SendRequestExtra{ScheduledAt: future}, ErrScheduledMessageUnsupported},
		{"status broadcast", types.StatusBroadcastJID, text, SendRequestExtra{ScheduledAt: future}, ErrScheduledMessageUnsupported},
		{"broadcast list", types.NewJID("12345", types.BroadcastServer), text, SendRequestExtra{ScheduledAt: future}, ErrScheduledMessageUnsupported},
		{"bot", types.MetaAIJID, text, SendRequestExtra{ScheduledAt: future}, ErrScheduledMessageUnsupported},
		{"hosted", types.NewJID("15551234567", types.HostedServer), text, SendRequestExtra{ScheduledAt: future}, ErrScheduledMessageUnsupported},
		{"device jid", types.JID{User: "15551234567", Device: 2, Server: types.DefaultUserServer}, text, SendRequestExtra{ScheduledAt: future}, ErrRecipientADJID},
		{"cag group", cagJID, text, SendRequestExtra{ScheduledAt: future}, ErrScheduledMessageUnsupported},
		{"peer flag", h.peerLID, text, SendRequestExtra{Peer: true, ScheduledAt: future}, ErrScheduledMessageUnsupported},
		{"inline bot", h.peerLID, text, SendRequestExtra{InlineBotJID: types.MetaAIJID, ScheduledAt: future}, ErrScheduledMessageUnsupported},
		{"media handle", h.peerLID, text, SendRequestExtra{MediaHandle: "h", ScheduledAt: future}, ErrScheduledMessageUnsupported},
		{"poll message", h.peerLID, &waE2E.Message{PollCreationMessage: &waE2E.PollCreationMessage{Name: proto.String("q")}}, SendRequestExtra{ScheduledAt: future}, ErrScheduledMessageUnsupported},
		{"blank reveal key ID", h.peerLID, text, SendRequestExtra{ScheduledAt: future, RevealKeyID: " "}, ErrScheduledMessageUnsupported},
		{"reveal key ID without time", h.peerLID, text, SendRequestExtra{RevealKeyID: "id"}, ErrScheduledMessageUnsupported},
		{"guarded send", h.peerLID, text, SendRequestExtra{
			ID:          "G1",
			ScheduledAt: future,
			GuardedSend: &GuardedSendHooks{
				Admit: func(_ context.Context, _ types.MessageID, write func(context.Context) error) error {
					return write(context.Background())
				},
				Entered: func() {},
			},
		}, ErrGuardedSendUnsupported},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := h.cli.SendMessage(context.Background(), tc.to, tc.msg, tc.extra)
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}

	if _, err := h.cli.SendFBMessage(context.Background(), h.peerLID, &waConsumerApplication.ConsumerApplication{}, nil, SendRequestExtra{ScheduledAt: future}); !errors.Is(err, ErrScheduledMessageUnsupported) {
		t.Fatalf("SendFBMessage err = %v, want ErrScheduledMessageUnsupported", err)
	}

	h.sentMu.Lock()
	if len(h.sent) != 0 {
		t.Fatalf("expected 0 sent stanzas for invalid cases, got %d", len(h.sent))
	}
	h.sentMu.Unlock()
}

func TestUnscheduleMessageDM(t *testing.T) {
	h := newScheduledTestHarness(t)
	rkid := "550e8400-e29b-41d4-a716-446655440000"

	resp, err := h.cli.UnscheduleMessage(context.Background(), h.peerPN, "3EB0ORIGDM", rkid)
	if err != nil {
		t.Fatalf("UnscheduleMessage DM: %v", err)
	}
	if resp.ID == "" || resp.ID == "3EB0ORIGDM" {
		t.Fatalf("unschedule stanza ID = %q, want a new ID distinct from original", resp.ID)
	}
	if resp.RevealKeyID != "" {
		t.Fatalf("unschedule resp.RevealKeyID = %q, want empty", resp.RevealKeyID)
	}
	if resp.Chat != h.peerLID {
		t.Fatalf("resp.Chat = %s, want %s", resp.Chat, h.peerLID)
	}

	stanza := h.lastSent(t)
	ag := stanza.AttrGetter()
	if ag.String("id") != resp.ID || ag.JID("to") != h.peerLID || ag.String("type") != "text" || ag.String("edit") != "7" {
		t.Fatalf("unexpected unschedule DM stanza attrs: %#v", stanza.Attrs)
	}
	if _, hasReporting := stanza.GetOptionalChildByTag("reporting"); hasReporting {
		t.Fatal("unschedule stanza must not include <reporting>")
	}

	meta, ok := stanza.GetOptionalChildByTag("meta")
	if !ok || meta.AttrGetter().String("type") != "scheduled_message" {
		t.Fatalf("unexpected unschedule <meta>: %s", meta)
	}
	if meta.AttrGetter().OptionalString("st") != "" {
		t.Fatalf("unschedule <meta> must not include st attr: %s", meta)
	}
	keyNode, ok := meta.GetOptionalChildByTag("key")
	if !ok || keyNode.AttrGetter().String("rkid") != rkid || keyNode.Content != nil {
		t.Fatalf("unexpected unschedule <key>: %#v", keyNode)
	}

	peerEnc := findParticipantEnc(t, stanza, h.peerLID)
	if peerEnc.AttrGetter().String("decrypt-fail") != "hide" {
		t.Fatalf("unschedule enc decrypt-fail = %q, want hide", peerEnc.AttrGetter().String("decrypt-fail"))
	}
	if peerEnc.AttrGetter().OptionalString("mediatype") != "" {
		t.Fatalf("unschedule enc should have no mediatype, got %q", peerEnc.AttrGetter().OptionalString("mediatype"))
	}
	peerMsg := decryptPeerEnc(t, h.peer, peerEnc)
	pm := peerMsg.GetProtocolMessage()
	if pm == nil || pm.GetType() != waE2E.ProtocolMessage_MESSAGE_UNSCHEDULE {
		t.Fatalf("unexpected protocol message: %v", pm)
	}
	wantKey := &waCommon.MessageKey{
		RemoteJID: proto.String(h.peerLID.String()),
		FromMe:    proto.Bool(true),
		ID:        proto.String("3EB0ORIGDM"),
	}
	if !proto.Equal(pm.GetKey(), wantKey) {
		t.Fatalf("protocol key = %v, want %v", pm.GetKey(), wantKey)
	}
	if peerMsg.GetMessageContextInfo().GetMessageSecret() != nil {
		t.Fatal("unschedule message must not carry a messageSecret")
	}
}

func TestUnscheduleMessageGroup(t *testing.T) {
	for _, mode := range []types.AddressingMode{types.AddressingModeLID, types.AddressingModePN} {
		t.Run(string(mode), func(t *testing.T) {
			h := newScheduledTestHarness(t)
			groupJID := types.NewJID("120363000000000002", types.GroupServer)
			h.cli.groupCache[groupJID] = &groupMetaCache{
				AddressingMode: mode,
				Members:        []types.JID{h.ownLID.ToNonAD(), h.peerLID},
			}
			rkid := "660e8400-e29b-41d4-a716-446655440000"

			resp, err := h.cli.UnscheduleMessage(context.Background(), groupJID, "3EB0ORIGGRP", rkid)
			if err != nil {
				t.Fatalf("UnscheduleMessage group: %v", err)
			}

			stanza := h.lastSent(t)
			ag := stanza.AttrGetter()
			if ag.String("id") != resp.ID || ag.JID("to") != groupJID || ag.String("type") != "text" || ag.String("edit") != "7" {
				t.Fatalf("unexpected unschedule group stanza attrs: %#v", stanza.Attrs)
			}
			if _, hasReporting := stanza.GetOptionalChildByTag("reporting"); hasReporting {
				t.Fatal("unschedule group stanza must not include <reporting>")
			}

			meta, ok := stanza.GetOptionalChildByTag("meta")
			if !ok || meta.AttrGetter().String("type") != "scheduled_message" || meta.AttrGetter().OptionalString("st") != "" {
				t.Fatalf("unexpected unschedule group <meta>: %s", meta)
			}
			keyNode, ok := meta.GetOptionalChildByTag("key")
			if !ok || keyNode.AttrGetter().String("rkid") != rkid || keyNode.Content != nil {
				t.Fatalf("unexpected unschedule group <key>: %#v", keyNode)
			}

			peerSKDMEnc := findParticipantEnc(t, stanza, h.peerLID)
			if peerSKDMEnc.AttrGetter().String("decrypt-fail") != "hide" {
				t.Fatalf("unschedule group SKDM decrypt-fail = %q, want hide", peerSKDMEnc.AttrGetter().String("decrypt-fail"))
			}
			skMsg, ok := stanza.GetOptionalChildByTag("enc")
			if !ok || skMsg.AttrGetter().String("type") != "skmsg" || skMsg.AttrGetter().String("decrypt-fail") != "hide" {
				t.Fatalf("unexpected unschedule skmsg: %#v", skMsg)
			}

			// Decrypt SKDM + skmsg as peer.
			skdmMsg := decryptPeerEnc(t, h.peer, peerSKDMEnc)
			parsedSKDM, err := protocol.NewSenderKeyDistributionMessageFromBytes(
				skdmMsg.GetSenderKeyDistributionMessage().GetAxolotlSenderKeyDistributionMessage(),
				pbSerializer.SenderKeyDistributionMessage,
			)
			if err != nil {
				t.Fatalf("parse SKDM: %v", err)
			}
			h.peer.device.SetAllStores(newScheduledTestStore())
			groupBuilder := groups.NewGroupSessionBuilder(h.peer.device, pbSerializer)
			skName := protocol.NewSenderKeyName(groupJID.String(), h.ownLID.SignalAddress())
			groupBuilder.Process(context.Background(), skName, parsedSKDM)
			groupCipher := groups.NewGroupCipher(groupBuilder, skName, h.peer.device)

			parsedSKMsg, err := protocol.NewSenderKeyMessageFromBytes(skMsg.Content.([]byte), pbSerializer.SenderKeyMessage)
			if err != nil {
				t.Fatalf("parse skmsg: %v", err)
			}
			padded, err := groupCipher.Decrypt(context.Background(), parsedSKMsg)
			if err != nil {
				t.Fatalf("decrypt skmsg: %v", err)
			}
			unpadded, err := unpadMessage(padded, 2)
			if err != nil {
				t.Fatalf("unpad skmsg: %v", err)
			}
			var decoded waE2E.Message
			if err := proto.Unmarshal(unpadded, &decoded); err != nil {
				t.Fatalf("unmarshal unschedule group msg: %v", err)
			}
			wantParticipant := h.ownPN.ToNonAD().String()
			if mode == types.AddressingModeLID {
				wantParticipant = h.ownLID.ToNonAD().String()
			}
			wantKey := &waCommon.MessageKey{
				RemoteJID:   proto.String(groupJID.String()),
				FromMe:      proto.Bool(true),
				ID:          proto.String("3EB0ORIGGRP"),
				Participant: proto.String(wantParticipant),
			}
			if decoded.GetProtocolMessage().GetType() != waE2E.ProtocolMessage_MESSAGE_UNSCHEDULE || !proto.Equal(decoded.GetProtocolMessage().GetKey(), wantKey) {
				t.Fatalf("decoded = %v, want MESSAGE_UNSCHEDULE with key %v", decoded.GetProtocolMessage(), wantKey)
			}
		})
	}
}

func TestUnscheduleMessageValidationErrors(t *testing.T) {
	var nilCli *Client
	if _, err := nilCli.UnscheduleMessage(context.Background(), types.NewJID("123", types.HiddenUserServer), "ID", "rkid"); !errors.Is(err, ErrClientIsNil) {
		t.Fatalf("nil client err = %v, want ErrClientIsNil", err)
	}

	h := newScheduledTestHarness(t)
	rkid := "550e8400-e29b-41d4-a716-446655440000"
	future := time.Now().Add(time.Hour)

	cases := []struct {
		name  string
		chat  types.JID
		msgID types.MessageID
		rkid  string
		extra []SendRequestExtra
		want  error
	}{
		{"empty msg id", h.peerLID, "", rkid, nil, ErrScheduledMessageUnsupported},
		{"empty rkid", h.peerLID, "ID", "   ", nil, ErrScheduledMessageUnsupported},
		{"newsletter", types.NewJID("123", types.NewsletterServer), "ID", rkid, nil, ErrScheduledMessageUnsupported},
		{"bot", types.MetaAIJID, "ID", rkid, nil, ErrScheduledMessageUnsupported},
		{"status", types.StatusBroadcastJID, "ID", rkid, nil, ErrScheduledMessageUnsupported},
		{"device jid", types.JID{User: "123", Device: 1, Server: types.DefaultUserServer}, "ID", rkid, nil, ErrRecipientADJID},
		{"with ScheduledAt", h.peerLID, "ID", rkid, []SendRequestExtra{{ScheduledAt: future}}, ErrScheduledMessageUnsupported},
		{"with RevealKeyID", h.peerLID, "ID", rkid, []SendRequestExtra{{RevealKeyID: rkid}}, ErrScheduledMessageUnsupported},
		{"with Peer", h.peerLID, "ID", rkid, []SendRequestExtra{{Peer: true}}, ErrScheduledMessageUnsupported},
		{"with InlineBotJID", h.peerLID, "ID", rkid, []SendRequestExtra{{InlineBotJID: types.MetaAIJID}}, ErrScheduledMessageUnsupported},
		{"with MediaHandle", h.peerLID, "ID", rkid, []SendRequestExtra{{MediaHandle: "h"}}, ErrScheduledMessageUnsupported},
		{"same stanza ID", h.peerLID, "ID", rkid, []SendRequestExtra{{ID: "ID"}}, ErrScheduledMessageUnsupported},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := h.cli.UnscheduleMessage(context.Background(), tc.chat, tc.msgID, tc.rkid, tc.extra...)
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}

	if _, err := h.cli.UnscheduleMessage(context.Background(), h.peerLID, "ID", rkid, SendRequestExtra{}, SendRequestExtra{}); err == nil {
		t.Fatal("expected error for multiple extra parameters")
	}
}

func TestSendScheduledMessageTextAndMetaMerge(t *testing.T) {
	const rkid = "550e8400-e29b-41d4-a716-446655440000"
	h := newScheduledTestHarness(t)
	future := time.Now().Add(time.Hour).Truncate(time.Second)

	resp, err := h.cli.SendMessage(context.Background(), h.peerLID, &waE2E.Message{
		Conversation: proto.String("plain scheduled text"),
	}, SendRequestExtra{
		ID:          "3EB0SCHEDTXT",
		ScheduledAt: future,
		RevealKeyID: rkid,
		Meta: &types.MsgMetaInfo{
			ThreadMessageID:        "THREAD1",
			ThreadMessageSenderJID: h.peerLID,
		},
	})
	if err != nil {
		t.Fatalf("SendMessage: %v", err)
	}

	stanza := h.lastSent(t)
	if stanza.AttrGetter().String("type") != "text" {
		t.Fatalf("type = %q, want text", stanza.AttrGetter().String("type"))
	}
	peerEnc := findParticipantEnc(t, stanza, h.peerLID)
	if peerEnc.AttrGetter().OptionalString("mediatype") != "" {
		t.Fatalf("text scheduled enc should have no mediatype, got %q", peerEnc.AttrGetter().OptionalString("mediatype"))
	}
	if peerEnc.AttrGetter().String("decrypt-fail") != "hide" {
		t.Fatalf("text scheduled enc decrypt-fail = %q, want hide", peerEnc.AttrGetter().String("decrypt-fail"))
	}

	metas := stanza.GetChildrenByTag("meta")
	if len(metas) != 1 {
		t.Fatalf("meta child count = %d, want 1", len(metas))
	}
	meta := metas[0]
	if meta.AttrGetter().String("type") != "scheduled_message" ||
		meta.AttrGetter().Int64("st") != future.Unix() ||
		meta.AttrGetter().String("thread_msg_id") != "THREAD1" {
		t.Fatalf("unexpected merged <meta>: %s", meta)
	}
	keyNode, ok := meta.GetOptionalChildByTag("key")
	if !ok || keyNode.AttrGetter().String("rkid") != rkid || resp.RevealKeyID != rkid {
		t.Fatalf("unexpected <key>: %s", keyNode)
	}
}
