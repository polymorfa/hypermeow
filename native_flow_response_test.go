// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waE2E"
)

func TestGetNativeFlowResponseNameFromMessage(t *testing.T) {
	resp := &waE2E.Message{
		InteractiveResponseMessage: &waE2E.InteractiveResponseMessage{
			InteractiveResponseMessage: &waE2E.InteractiveResponseMessage_NativeFlowResponseMessage_{
				NativeFlowResponseMessage: &waE2E.InteractiveResponseMessage_NativeFlowResponseMessage{
					Name:       proto.String("menu_options"),
					ParamsJSON: proto.String(`{"id":"opt-1"}`),
					Version:    proto.Int32(1),
				},
			},
		},
	}
	if got := getNativeFlowResponseName(resp); got != "menu_options" {
		t.Fatalf("getNativeFlowResponseName(resp) = %q, want menu_options", got)
	}
	if got := getMediaTypeFromMessage(resp); got != "native_flow_response" {
		t.Fatalf("getMediaTypeFromMessage(resp) = %q, want native_flow_response", got)
	}
	if got := getButtonTypeFromMessage(resp); got != "" {
		t.Fatalf("getButtonTypeFromMessage(resp) = %q, want empty", got)
	}

	ephemeralResp := &waE2E.Message{
		EphemeralMessage: &waE2E.FutureProofMessage{Message: resp},
	}
	if got := getNativeFlowResponseName(ephemeralResp); got != "menu_options" {
		t.Fatalf("getNativeFlowResponseName(ephemeral) = %q, want menu_options", got)
	}

	if got := getNativeFlowResponseName(&waE2E.Message{Conversation: proto.String("hi")}); got != "" {
		t.Fatalf("plain text returned native_flow_name %q, want empty", got)
	}
	if got := getNativeFlowResponseName(nil); got != "" {
		t.Fatalf("nil message returned native_flow_name %q, want empty", got)
	}
}
