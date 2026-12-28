// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
)

func TestAlbumMessageStanzaAttributesAndBuilders(t *testing.T) {
	parent, err := BuildAlbumMessage(2, 1, &waE2E.ContextInfo{StanzaID: proto.String("QUOTED-1")})
	if err != nil {
		t.Fatalf("BuildAlbumMessage: %v", err)
	}
	if parent.GetAlbumMessage().GetExpectedImageCount() != 2 || parent.GetAlbumMessage().GetExpectedVideoCount() != 1 {
		t.Fatalf("unexpected album counts: %+v", parent.GetAlbumMessage())
	}
	if parent.GetAlbumMessage().GetContextInfo().GetStanzaID() != "QUOTED-1" {
		t.Fatalf("album lost contextInfo")
	}
	if got := getTypeFromMessage(parent); got != "media" {
		t.Fatalf("getTypeFromMessage(album) = %q, want media", got)
	}
	if got := getMediaTypeFromMessage(parent); got != "collection" {
		t.Fatalf("getMediaTypeFromMessage(album) = %q, want collection", got)
	}
	ephemeralParent := &waE2E.Message{EphemeralMessage: &waE2E.FutureProofMessage{Message: parent}}
	if got := getTypeFromMessage(ephemeralParent); got != "media" {
		t.Fatalf("getTypeFromMessage(ephemeral album) = %q, want media", got)
	}
	if got := getMediaTypeFromMessage(ephemeralParent); got != "collection" {
		t.Fatalf("getMediaTypeFromMessage(ephemeral album) = %q, want collection", got)
	}

	if _, err := BuildAlbumMessage(1, 0, nil); err == nil {
		t.Fatal("expected error for album with fewer than 2 items")
	}
	if _, err := BuildAlbumMessage(0, 0, nil); err == nil {
		t.Fatal("expected error for empty album")
	}

	parentKey := &waCommon.MessageKey{
		RemoteJID: proto.String("12345@s.whatsapp.net"),
		FromMe:    proto.Bool(true),
		ID:        proto.String("ALBUM-PARENT-1"),
	}

	rawImg := &waE2E.Message{ImageMessage: &waE2E.ImageMessage{Caption: proto.String("first")}}
	imgChild, err := BuildAlbumChildMessage(parentKey, rawImg)
	if err != nil {
		t.Fatalf("BuildAlbumChildMessage(image): %v", err)
	}
	if rawImg.MessageContextInfo != nil {
		t.Fatal("BuildAlbumChildMessage mutated caller's image message")
	}
	if imgChild.GetAssociatedChildMessage() != nil {
		t.Fatal("MEDIA_ALBUM child must not be wrapped in associatedChildMessage")
	}
	assoc := imgChild.GetMessageContextInfo().GetMessageAssociation()
	if assoc.GetAssociationType() != waE2E.MessageAssociation_MEDIA_ALBUM || assoc.GetParentMessageKey().GetID() != "ALBUM-PARENT-1" {
		t.Fatalf("unexpected child association: %+v", assoc)
	}
	if got := getTypeFromMessage(imgChild); got != "media" {
		t.Fatalf("getTypeFromMessage(imgChild) = %q, want media", got)
	}
	if got := getMediaTypeFromMessage(imgChild); got != "image" {
		t.Fatalf("getMediaTypeFromMessage(imgChild) = %q, want image", got)
	}

	rawVid := &waE2E.Message{VideoMessage: &waE2E.VideoMessage{Caption: proto.String("clip")}}
	vidChild, err := BuildAlbumChildMessage(parentKey, rawVid)
	if err != nil {
		t.Fatalf("BuildAlbumChildMessage(video): %v", err)
	}
	if got := getMediaTypeFromMessage(vidChild); got != "video" {
		t.Fatalf("getMediaTypeFromMessage(vidChild) = %q, want video", got)
	}

	// Reject GIF videos, non-media, and invalid parent keys.
	gifVid := &waE2E.Message{VideoMessage: &waE2E.VideoMessage{GifPlayback: proto.Bool(true)}}
	if _, err := BuildAlbumChildMessage(parentKey, gifVid); err == nil {
		t.Fatal("expected error for GIF video album child")
	}
	if _, err := BuildAlbumChildMessage(parentKey, &waE2E.Message{Conversation: proto.String("text")}); err == nil {
		t.Fatal("expected error for text album child")
	}
	if _, err := BuildAlbumChildMessage(nil, rawImg); err == nil {
		t.Fatal("expected error for nil parent key")
	}
	if _, err := BuildAlbumChildMessage(&waCommon.MessageKey{}, rawImg); err == nil {
		t.Fatal("expected error for empty parent key ID")
	}
}
