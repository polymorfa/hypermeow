// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

func TestAbsentSecretType(t *testing.T) {
	evt := &events.Message{Message: &waE2E.Message{SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{}}}
	if msg, err := (&Client{}).DecryptSecretEncryptedMessage(t.Context(), evt); msg != nil || err == nil {
		t.Errorf("got %v, %v", msg, err)
	}
}

func TestSecretSenderParseError(t *testing.T) {
	key := &waCommon.MessageKey{Participant: new("user:invalid@g.us")}
	_, err := getOrigSenderFromKey(&events.Message{}, key)
	if !errors.Is(err, strconv.ErrSyntax) {
		t.Errorf("lost parse error: %v", err)
	}
}

func TestPollVoteFailure(t *testing.T) {
	msg, err := (&Client{}).BuildPollVote(t.Context(), &types.MessageInfo{}, nil)
	if !errors.Is(err, ErrNotLoggedIn) || msg != nil {
		t.Errorf("got %v, %v", msg, err)
	}
}

func TestEncryptReactionPreservesKey(t *testing.T) {
	key := &waCommon.MessageKey{ID: new("original")}
	reaction := &waE2E.ReactionMessage{Key: key, Text: new("a")}
	if _, err := (&Client{}).EncryptReaction(t.Context(), &types.MessageInfo{}, reaction); !errors.Is(err, ErrNotLoggedIn) {
		t.Fatal(err)
	}
	if reaction.Key != key {
		t.Error("caller lost reaction key")
	}
}

func BenchmarkEncryptKeylessReaction(b *testing.B) {
	cli := &Client{}
	reaction := &waE2E.ReactionMessage{Text: new("a")}
	info := &types.MessageInfo{}
	for b.Loop() {
		_, _ = cli.EncryptReaction(b.Context(), info, reaction)
	}
}

type reactionSecretStore struct{ store.NoopStore }

func (*reactionSecretStore) GetMessageSecret(_ context.Context, _, sender types.JID, _ types.MessageID) ([]byte, types.JID, error) {
	return make([]byte, 32), sender, nil
}

func TestEncryptReactionTarget(t *testing.T) {
	own := types.NewJID("1", types.HiddenUserServer)
	cli := &Client{Store: &store.Device{LID: own, MsgSecrets: &reactionSecretStore{}}}
	info := types.MessageInfo{ID: "original", MessageSource: types.MessageSource{Sender: own}}
	key := &waCommon.MessageKey{ID: &info.ID, FromMe: new(true)}
	input := &waE2E.ReactionMessage{Key: key, Text: new("a")}
	enc, err := cli.EncryptReaction(t.Context(), &info, input)
	if err != nil {
		t.Fatal(err)
	}
	if input.Key != key || enc.TargetMessageKey != key {
		t.Fatal("reaction target changed")
	}
	event := &events.Message{Message: &waE2E.Message{EncReactionMessage: enc}}
	event.Info.Sender = own
	decoded, err := cli.DecryptReaction(t.Context(), event)
	if err != nil || decoded.GetKey() != nil || decoded.GetText() != input.GetText() {
		t.Fatalf("decoded body %v, err %v", decoded, err)
	}
}
