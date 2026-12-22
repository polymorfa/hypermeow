// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

// CTACopyMode controls the encoding of interactive copy-code buttons in direct chats.
// Groups and carousels always keep their original interactive message.
type CTACopyMode string

const (
	// CTACopyModeAuto uses a phone-compatible message on primary devices and
	// the original interactive message on linked devices. "auto" is equivalent.
	CTACopyModeAuto CTACopyMode = ""
	// CTACopyModeButtons uses a native-flow button on every device for a single
	// text-only copy code. Rich content uses the wrapper to avoid losing fields.
	CTACopyModeButtons CTACopyMode = "buttons"
	// CTACopyModeWrapped uses a document-with-caption wrapper on every device.
	CTACopyModeWrapped CTACopyMode = "wrapped"
	// CTACopyModeInteractive keeps the original interactive message on every device.
	CTACopyModeInteractive CTACopyMode = "interactive"
)

func isCopyButtons(msg *waE2E.ButtonsMessage) bool {
	buttons := msg.GetButtons()
	return len(buttons) == 1 && buttons[0].GetType() == waE2E.ButtonsMessage_Button_NATIVE_FLOW &&
		buttons[0].GetNativeFlowInfo().GetName() == "cta_copy"
}

// Only uniform ButtonsMessage sends advertise cta_copy. Hybrid sends advertise
// mixed even when retrying just the primary device.
func nativeFlowName(device *store.Device, msg *waE2E.Message) string {
	if isCopyButtons(unwrapBusinessMessage(msg).GetButtonsMessage()) &&
		(device == nil || (device.BusinessName == "" && !strings.HasPrefix(device.Platform, "smb"))) {
		return "cta_copy"
	}
	return "mixed"
}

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
func copyCodeMessages(to types.JID, msg *waE2E.Message, mode CTACopyMode) (primary, linked *waE2E.Message) {
	if mode == CTACopyModeInteractive || !hasCopyCode(msg) || to.IsBot() ||
		(to.Server != types.DefaultUserServer && to.Server != types.HiddenUserServer) {
		return msg, msg
	}

	primary = proto.Clone(msg).(*waE2E.Message)
	interactive := primary.InteractiveMessage
	primary.InteractiveMessage = nil
	if mode != CTACopyModeWrapped {
		primary.ButtonsMessage = textCopyButton(interactive)
	}
	if primary.ButtonsMessage == nil {
		primary.DocumentWithCaptionMessage = &waE2E.FutureProofMessage{
			Message: &waE2E.Message{InteractiveMessage: interactive},
		}
	}
	if mode == CTACopyModeButtons || mode == CTACopyModeWrapped {
		return primary, primary
	}
	return primary, msg
}

// A native-flow ButtonsMessage has no place for media or flow-level parameters.
func textCopyButton(interactive *waE2E.InteractiveMessage) *waE2E.ButtonsMessage {
	header, footer, flow := interactive.GetHeader(), interactive.GetFooter(), interactive.GetNativeFlowMessage()
	if len(flow.GetButtons()) != 1 || flow.GetMessageParamsJSON() != "" ||
		header.GetMedia() != nil || header.GetHasMediaAttachment() || header.GetSubtitle() != "" ||
		footer.GetMedia() != nil || footer.GetHasMediaAttachment() || header.GetBloksWidget() != nil ||
		interactive.GetBloksWidget() != nil || interactive.GetUrlTrackingMap() != nil {
		return nil
	}
	body := interactive.GetBody().GetText()
	if title := header.GetTitle(); title != "" {
		body = title + "\n\n" + body
	}
	button := flow.Buttons[0]
	result := &waE2E.ButtonsMessage{
		HeaderType:  waE2E.ButtonsMessage_EMPTY.Enum(),
		ContentText: new(body),
		ContextInfo: interactive.ContextInfo,
		Buttons: []*waE2E.ButtonsMessage_Button{{
			Type: waE2E.ButtonsMessage_Button_NATIVE_FLOW.Enum(),
			NativeFlowInfo: &waE2E.ButtonsMessage_Button_NativeFlowInfo{
				Name: button.Name, ParamsJSON: button.ButtonParamsJSON,
			},
		}},
	}
	if footer != nil {
		result.FooterText = footer.Text
	}
	return result
}
