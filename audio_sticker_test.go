// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"testing"

	"google.golang.org/protobuf/proto"

	waE2E "github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types/events"
)

func soundSticker(sticker *waE2E.StickerMessage) *waE2E.Message {
	return &waE2E.Message{
		AudioStickerMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{StickerMessage: sticker}},
		MessageContextInfo:  &waE2E.MessageContextInfo{MessageSecret: []byte("secret")},
	}
}

func TestUnwrapRawAudioStickerMessage(t *testing.T) {
	sticker := &waE2E.StickerMessage{
		Mimetype: proto.String("image/webp"),
		Audio: &waE2E.StickerMessage_AudioMessage{AudioMessage: &waE2E.AudioMessage{
			Mimetype: proto.String("audio/ogg; codecs=opus"),
			Seconds:  proto.Uint32(5),
		}},
	}
	evt := (&events.Message{RawMessage: soundSticker(sticker)}).UnwrapRaw()
	if !evt.IsAudioSticker {
		t.Fatal("IsAudioSticker = false, want true")
	}
	if !proto.Equal(evt.Message.GetStickerMessage(), sticker) {
		t.Fatalf("unwrapped message = %v, want the inner sticker", evt.Message)
	}
	if string(evt.Message.GetMessageContextInfo().GetMessageSecret()) != "secret" {
		t.Fatal("unwrapped sound sticker lost the outer MessageContextInfo")
	}
}

func TestAudioStickerMessageStanzaAttributes(t *testing.T) {
	msg := soundSticker(&waE2E.StickerMessage{Audio: &waE2E.StickerMessage_AudioMessage{AudioMessage: &waE2E.AudioMessage{}}})
	if got := getTypeFromMessage(msg); got != "media" {
		t.Errorf("getTypeFromMessage() = %q, want %q", got, "media")
	}
	if got := getMediaTypeFromMessage(msg); got != "sticker" {
		t.Errorf("getMediaTypeFromMessage() = %q, want %q", got, "sticker")
	}
}
