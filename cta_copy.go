// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
)

// CTACopyMode controls the encoding of interactive copy-code buttons in direct chats.
// Groups and carousels always keep their original interactive message.
type CTACopyMode string

const (
	// CTACopyModeAuto wraps interactive copy-code messages in documentWithCaptionMessage
	// for primary phones (device 0) and keeps the unwrapped interactiveMessage for
	// linked devices (device > 0). "auto" is equivalent.
	CTACopyModeAuto CTACopyMode = ""
	// CTACopyModeWrapped uses a document-with-caption wrapper on every device.
	CTACopyModeWrapped CTACopyMode = "wrapped"
	// CTACopyModeInteractive keeps the original interactive message on every device.
	CTACopyModeInteractive CTACopyMode = "interactive"
)

func hasCopyCode(msg *waE2E.Message) bool {
	for _, button := range msg.GetInteractiveMessage().GetNativeFlowMessage().GetButtons() {
		if button.GetName() == "cta_copy" {
			return true
		}
	}
	return false
}

// copyCodeMessages selects the two wire forms once per send. Both recipient and
// sender devices use the same selection before adding the device-sent envelope.
// Copy-code buttons always stay genuine interactiveMessage (never buttonsMessage,
// because Consumer Android's tap handler requires FMessageInteractive).
func copyCodeMessages(to types.JID, msg *waE2E.Message, mode CTACopyMode) (primary, linked *waE2E.Message) {
	if mode == CTACopyModeInteractive || !hasCopyCode(msg) || to.IsBot() ||
		(to.Server != types.DefaultUserServer && to.Server != types.HiddenUserServer) {
		return msg, msg
	}

	primary = proto.Clone(msg).(*waE2E.Message)
	interactive := primary.InteractiveMessage
	primary.InteractiveMessage = nil
	primary.DocumentWithCaptionMessage = &waE2E.FutureProofMessage{
		Message: &waE2E.Message{InteractiveMessage: interactive},
	}
	if mode == CTACopyModeWrapped {
		return primary, primary
	}
	return primary, msg
}
