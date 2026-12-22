// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"errors"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
)

// BuildAlbumMessage builds the parent albumMessage for a media album
// (WAWebAlbumsGenerateAlbumMessageProto.js:4-8, WAWebAlbumsSendEligibility.js:7,15).
// Send this parent message first with Client.SendMessage, then send each child
// built with BuildAlbumChildMessage referencing the parent message key.
func BuildAlbumMessage(expectedImageCount, expectedVideoCount uint32, contextInfo *waE2E.ContextInfo) (*waE2E.Message, error) {
	if uint64(expectedImageCount)+uint64(expectedVideoCount) < 2 {
		return nil, errors.New("album requires at least 2 media items")
	}
	return &waE2E.Message{
		AlbumMessage: &waE2E.AlbumMessage{
			ExpectedImageCount: proto.Uint32(expectedImageCount),
			ExpectedVideoCount: proto.Uint32(expectedVideoCount),
			ContextInfo:        contextInfo,
		},
	}, nil
}

// BuildAlbumChildMessage clones child and attaches a MEDIA_ALBUM MessageAssociation
// referencing parentKey without wrapping in AssociatedChildMessage
// (WAWebAssociationProtoUtils.js:57, WAWebAlbumsSendEligibility.js:18).
// Only ImageMessage and non-GIF VideoMessage are valid album items.
func BuildAlbumChildMessage(parentKey *waCommon.MessageKey, child *waE2E.Message) (*waE2E.Message, error) {
	if parentKey == nil || parentKey.GetID() == "" {
		return nil, errors.New("album parent message key requires a non-empty ID")
	}
	if child == nil {
		return nil, errors.New("album child message is nil")
	}
	isImage := child.GetImageMessage() != nil
	isVideo := child.GetVideoMessage() != nil && !child.GetVideoMessage().GetGifPlayback()
	if !isImage && !isVideo {
		return nil, errors.New("album child must be an imageMessage or non-GIF videoMessage")
	}
	cloned := proto.Clone(child).(*waE2E.Message)
	if cloned.MessageContextInfo == nil {
		cloned.MessageContextInfo = &waE2E.MessageContextInfo{}
	}
	cloned.MessageContextInfo.MessageAssociation = &waE2E.MessageAssociation{
		AssociationType:  waE2E.MessageAssociation_MEDIA_ALBUM.Enum(),
		ParentMessageKey: proto.Clone(parentKey).(*waCommon.MessageKey),
	}
	return cloned, nil
}
