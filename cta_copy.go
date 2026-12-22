// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"encoding/json"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
)

// CTACopyMode controls copy buttons and limited-time offers in direct chats.
// Groups, bots and carousels always keep their original interactive message.
type CTACopyMode string

const (
	// CTACopyModeAuto uses offers for text-only copies on primary devices and
	// wraps other copies. Linked devices get an unwrapped message with a button
	// for actionable offers. "auto" is equivalent.
	CTACopyModeAuto CTACopyMode = ""
	// CTACopyModeOffer converts text-only copies to offers on every device,
	// wrapping copies that cannot be converted.
	CTACopyModeOffer CTACopyMode = "offer"
	// CTACopyModeWrapped uses a document-with-caption wrapper on every device.
	CTACopyModeWrapped CTACopyMode = "wrapped"
	// CTACopyModeInteractive keeps the original interactive message on every device.
	CTACopyModeInteractive CTACopyMode = "interactive"
)

func copyCodeContent(flow *waE2E.InteractiveMessage_NativeFlowMessage) (int, map[string]json.RawMessage) {
	index := slices.IndexFunc(flow.GetButtons(), func(button *waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton) bool {
		return button.GetName() == "cta_copy"
	})
	raw := flow.GetMessageParamsJSON()
	if raw == "" && index < 0 {
		return -1, nil
	}
	params := make(map[string]json.RawMessage)
	if raw != "" && json.Unmarshal([]byte(raw), &params) != nil {
		// Never replace malformed caller parameters with a synthesized offer.
		return index, nil
	}
	return index, params
}

// copyCodeMessages selects both wire forms before adding device-sent envelopes.
// Only a top-level native flow is eligible, never a nested carousel card.
func copyCodeMessages(to types.JID, msg *waE2E.Message, mode CTACopyMode) (primary, linked *waE2E.Message) {
	flow := msg.GetInteractiveMessage().GetNativeFlowMessage()
	if flow == nil || mode == CTACopyModeInteractive || to.IsBot() ||
		(to.Server != types.DefaultUserServer && to.Server != types.HiddenUserServer) {
		return msg, msg
	}

	index, params := copyCodeContent(flow)
	offer := params["limited_time_offer"]
	if index < 0 && offer == nil {
		return msg, msg
	}
	if mode == CTACopyModeWrapped {
		wrapped := wrapCopyMessage(msg)
		return wrapped, wrapped
	}
	if index < 0 {
		if mode == CTACopyModeOffer {
			return msg, msg
		}
		return msg, withOfferButton(msg, offer)
	}

	header := msg.InteractiveMessage.GetHeader()
	if header.GetMedia() == nil && !header.GetHasMediaAttachment() && params != nil && offer == nil {
		primary = copyButtonToOffer(msg, index, params)
	}
	if primary == nil {
		primary = wrapCopyMessage(msg)
	}
	if mode == CTACopyModeOffer {
		return primary, primary
	}
	return primary, msg
}

func wrapCopyMessage(msg *waE2E.Message) *waE2E.Message {
	wrapped := proto.CloneOf(msg)
	wrapped.DocumentWithCaptionMessage = &waE2E.FutureProofMessage{
		Message: &waE2E.Message{InteractiveMessage: wrapped.InteractiveMessage},
	}
	wrapped.InteractiveMessage = nil
	return wrapped
}

type offerButtonParams struct {
	DisplayText string `json:"display_text"`
	CopyCode    string `json:"copy_code,omitempty"`
	URL         string `json:"url,omitempty"`
}

func copyButtonToOffer(msg *waE2E.Message, index int, params map[string]json.RawMessage) *waE2E.Message {
	button := msg.InteractiveMessage.GetNativeFlowMessage().Buttons[index]
	var action offerButtonParams
	if json.Unmarshal([]byte(button.GetButtonParamsJSON()), &action) != nil || strings.TrimSpace(action.CopyCode) == "" {
		return nil
	}
	if strings.TrimSpace(action.DisplayText) == "" {
		action.DisplayText = action.CopyCode
	}
	offer, err := json.Marshal(BusinessLimitedTimeOffer{Text: action.DisplayText, CopyCode: action.CopyCode})
	if err != nil {
		return nil
	}
	params["limited_time_offer"] = offer
	data, err := json.Marshal(params)
	if err != nil {
		return nil
	}
	result := proto.CloneOf(msg)
	flow := result.InteractiveMessage.GetNativeFlowMessage()
	flow.MessageParamsJSON = new(string(data))
	flow.Buttons = slices.Delete(flow.Buttons, index, index+1)
	return result
}

func withOfferButton(msg *waE2E.Message, raw json.RawMessage) *waE2E.Message {
	var offer BusinessLimitedTimeOffer
	if json.Unmarshal(raw, &offer) != nil {
		return msg
	}
	action := offerButtonParams{DisplayText: offer.Text}
	var name string
	switch {
	case strings.TrimSpace(offer.CopyCode) != "":
		name, action.CopyCode = "cta_copy", offer.CopyCode
		if strings.TrimSpace(action.DisplayText) == "" {
			action.DisplayText = offer.CopyCode
		}
	case strings.TrimSpace(offer.URL) != "":
		name, action.URL = "cta_url", offer.URL
		if strings.TrimSpace(action.DisplayText) == "" {
			action.DisplayText = offer.URL
		}
	default:
		return msg
	}
	data, err := json.Marshal(action)
	if err != nil {
		return msg
	}
	result := proto.CloneOf(msg)
	flow := result.InteractiveMessage.GetNativeFlowMessage()
	flow.Buttons = append(flow.Buttons, &waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{
		Name: &name, ButtonParamsJSON: new(string(data)),
	})
	return result
}
